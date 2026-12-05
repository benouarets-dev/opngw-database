//! SQLite databases of a database node (M19, ADR-0064): one writer per database (WAL), an
//! HTTP/JSON query API with bound parameters and transactional batches, and strict limits; FTS5
//! full-text search as in Cloudflare D1.

pub mod backup;
pub mod engine;
pub mod log;
pub mod replica;
pub mod s3;
pub mod wal;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock};

use axum::Router;
use axum::extract::{DefaultBodyLimit, Path as UrlPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use bytes::Bytes;
use http_body_util::Full;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use engine::{Answer, Database, Limits, Outcome, Param, QueryError, Statement};
pub use log::Bookmark;
pub use replica::{Replica, ReplicaStatus, Session};

/// Largest request body.
const MAX_BODY: usize = 4 * 1024 * 1024;

/// A database as the control plane hands it over.
#[derive(Clone, PartialEq, Eq)]
pub struct DatabaseSpec {
    pub id: Uuid,
    pub tenant: Uuid,
    /// SHA-256 of the tokens that may query it (the tokens never reach the node).
    pub token_hashes: Vec<[u8; 32]>,
    /// Largest database file.
    pub max_bytes: u64,
    /// A requested restore: its id and the point in time (Unix ms). Applied once per id.
    pub restore: Option<(String, u64)>,
    /// Whether this node keeps the database itself or a read replica of it (ADR-0125).
    pub role: Role,
    /// SHA-256 of the token replicas pull with; on the primary.
    pub replication_token_hash: Option<[u8; 32]>,
}

/// What a node keeps of a database.
#[derive(Clone, Default, PartialEq, Eq)]
pub enum Role {
    /// The database itself: the only writer, backed up.
    #[default]
    Primary,
    /// A read replica that pulls from the primary's node at `primary_url` (`http(s)://host:port`)
    /// with the replication token, and forwards what it cannot answer there.
    Replica { primary_url: String, token: String },
}

impl std::fmt::Debug for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Primary => f.write_str("Primary"),
            Self::Replica { primary_url, .. } => f
                .debug_struct("Replica")
                .field("primary_url", primary_url)
                .finish_non_exhaustive(),
        }
    }
}

impl std::fmt::Debug for DatabaseSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseSpec")
            .field("id", &self.id)
            .field("tenant", &self.tenant)
            .field("tokens", &self.token_hashes.len())
            .field("max_bytes", &self.max_bytes)
            .field("restore", &self.restore)
            .field("role", &self.role)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
struct Entry {
    spec: DatabaseSpec,
    instance: Instance,
    /// Whether commits are shipped to the backup store.
    backed_up: bool,
}

#[derive(Debug, Clone)]
enum Instance {
    Primary(Database),
    Replica(Replica),
}

impl Instance {
    async fn close(&self) {
        match self {
            Self::Primary(database) => database.close().await,
            Self::Replica(replica) => replica.close().await,
        }
    }
}

/// The databases of a node.
pub struct Databases {
    dir: PathBuf,
    limits: Limits,
    open: RwLock<HashMap<Uuid, Entry>>,
    backup: RwLock<Option<Arc<dyn backup::ObjectStore>>>,
    /// Forwards queries from replicas to primaries.
    client: hyper_util::client::legacy::Client<
        hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
        Full<Bytes>,
    >,
}

impl std::fmt::Debug for Databases {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Databases")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

/// SHA-256 of a token.
#[must_use]
pub fn token_hash(token: &str) -> [u8; 32] {
    let digest = ring::digest::digest(&ring::digest::SHA256, token.as_bytes());
    let mut hash = [0u8; 32];
    hash.copy_from_slice(digest.as_ref());
    hash
}

impl Databases {
    /// Databases in `dir` (`<id>.db`), with these limits apart from the size.
    ///
    /// # Errors
    ///
    /// The directory cannot be created.
    pub async fn open(dir: &Path, limits: Limits) -> std::io::Result<Arc<Self>> {
        tokio::fs::create_dir_all(dir).await?;
        Ok(Arc::new(Self {
            dir: dir.to_path_buf(),
            limits,
            open: RwLock::new(HashMap::new()),
            backup: RwLock::new(None),
            client: replica::client(),
        }))
    }

    fn path(&self, id: Uuid) -> PathBuf {
        self.dir.join(format!("{}.db", id.simple()))
    }

    /// A read replica's copy (ADR-0125).
    fn replica_path(&self, id: Uuid) -> PathBuf {
        self.dir.join(format!("{}.replica", id.simple()))
    }

    /// Deletes a database's local files (its own and a replica's), never its backups.
    async fn remove_files(&self, id: Uuid) {
        let _ = tokio::fs::remove_file(self.restored_marker(id)).await;
        for file in engine::files(&self.path(id))
            .into_iter()
            .chain(replica::files(&self.replica_path(id)))
        {
            match tokio::fs::remove_file(&file).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => tracing::warn!(file = %file.display(), error = %e, "cannot remove"),
            }
        }
    }

    /// The position of a database this node keeps (the primary's or the replica's).
    #[must_use]
    pub fn position(&self, id: Uuid) -> Option<Bookmark> {
        let open = self.open.read().unwrap_or_else(PoisonError::into_inner);
        match &open.get(&id)?.instance {
            Instance::Primary(database) => Some(database.position()),
            Instance::Replica(replica) => replica.position(),
        }
    }

    /// The lag of a replica this node keeps.
    #[must_use]
    pub fn replica_status(&self, id: Uuid) -> Option<ReplicaStatus> {
        let open = self.open.read().unwrap_or_else(PoisonError::into_inner);
        match &open.get(&id)?.instance {
            Instance::Primary(_) => None,
            Instance::Replica(replica) => Some(replica.status()),
        }
    }

    /// File that records the last restore applied to a database.
    fn restored_marker(&self, id: Uuid) -> PathBuf {
        self.dir.join(format!("{}.restored", id.simple()))
    }

    /// Applies a requested restore that has not been applied yet: closes the database, writes
    /// the backup as of the requested time and opens it again (a new backup generation).
    async fn apply_restore(
        &self,
        spec: &DatabaseSpec,
        entry: Option<Entry>,
        store: &Arc<dyn backup::ObjectStore>,
    ) -> Result<Option<Entry>, String> {
        let Some((restore, at)) = &spec.restore else {
            return Ok(entry);
        };
        let marker = self.restored_marker(spec.id);
        let applied = tokio::fs::read_to_string(&marker).await.unwrap_or_default();
        if applied.trim() == restore {
            return Ok(entry);
        }
        if let Some(entry) = &entry {
            entry.instance.close().await;
        }
        let path = self.path(spec.id);
        if !backup::restore(store.as_ref(), spec.id, &path, Some(*at)).await? {
            return Err("no backup before the requested time".into());
        }
        tokio::fs::write(&marker, restore)
            .await
            .map_err(|e| e.to_string())?;
        tracing::info!(database = %spec.id, at, "restored to a point in time");
        // Opened again below.
        Ok(None)
    }

    /// Ships every commit to `store` from the next [`Databases::sync`] on (ADR-0067).
    pub fn set_backup(&self, store: Option<Arc<dyn backup::ObjectStore>>) {
        *self.backup.write().unwrap_or_else(PoisonError::into_inner) = store;
    }

    /// Makes the databases these: new ones are opened (restored from the backup when the file is
    /// missing, else created), removed ones closed and their files and backups deleted. Returns
    /// the ids that could not be opened.
    pub async fn sync(&self, specs: Vec<DatabaseSpec>) -> Vec<Uuid> {
        self.sync_hosted(specs, &[]).await
    }

    /// Like [`Databases::sync`]; the databases in `elsewhere` are kept by other nodes: their
    /// local files are deleted, their backups stay (ADR-0125).
    pub async fn sync_hosted(&self, specs: Vec<DatabaseSpec>, elsewhere: &[Uuid]) -> Vec<Uuid> {
        let store = self
            .backup
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut failed = Vec::new();
        let mut next = HashMap::new();
        // Queries keep using the current set until the new one replaces it.
        let mut current = self
            .open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        for spec in specs {
            let id = spec.id;
            let mut entry = current.remove(&id);
            // A changed role: the old copy goes first.
            if let Some(old) = entry.take_if(|e| e.spec.role != spec.role) {
                old.instance.close().await;
                if matches!(old.instance, Instance::Primary(_)) {
                    for file in engine::files(&self.path(id)) {
                        let _ = tokio::fs::remove_file(file).await;
                    }
                }
            }
            let instance = match &spec.role {
                Role::Primary => {
                    let Some(database) = self.primary(&spec, entry, store.as_ref()).await else {
                        failed.push(id);
                        continue;
                    };
                    Instance::Primary(database)
                }
                Role::Replica { primary_url, token } => {
                    if let Some(entry) = entry {
                        entry.instance
                    } else {
                        let source = Arc::new(replica::HttpSource::new(primary_url, id, token));
                        match Replica::open(&self.replica_path(id), self.limits, source) {
                            Ok(replica) => {
                                tracing::info!(database = %id, primary = primary_url, "read replica opened");
                                Instance::Replica(replica)
                            }
                            Err(error) => {
                                tracing::error!(database = %id, error, "cannot open the replica");
                                failed.push(id);
                                continue;
                            }
                        }
                    }
                }
            };
            next.insert(
                id,
                Entry {
                    spec,
                    instance,
                    backed_up: store.is_some(),
                },
            );
        }
        *self.open.write().unwrap_or_else(PoisonError::into_inner) = next;
        // What is left was removed in the control plane or moved to another node. Its worker
        // ends with the last handle.
        for (id, entry) in current {
            entry.instance.close().await;
            self.remove_files(id).await;
            if elsewhere.contains(&id) {
                tracing::info!(database = %id, "database kept by another node");
                continue;
            }
            // Only the primary's node removes the backups.
            if matches!(entry.instance, Instance::Primary(_))
                && let Some(store) = &store
                && let Err(error) = backup::remove_all(store.as_ref(), id).await
            {
                tracing::warn!(database = %id, error, "cannot remove the backups");
            }
            tracing::info!(database = %id, "database removed");
        }
        // Files of databases this node never opened in this process.
        for id in elsewhere {
            if !self
                .open
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .contains_key(id)
            {
                self.remove_files(*id).await;
            }
        }
        failed
    }

    /// The primary of `spec`: the open one if it fits, else opened (restored from the backup
    /// when its file is missing, else made from a replica's copy, else created).
    async fn primary(
        &self,
        spec: &DatabaseSpec,
        mut entry: Option<Entry>,
        store: Option<&Arc<dyn backup::ObjectStore>>,
    ) -> Option<Database> {
        let id = spec.id;
        if let Some(store) = store {
            match self.apply_restore(spec, entry.clone(), store).await {
                Ok(kept) => entry = kept,
                Err(error) => {
                    // The database was closed for the restore: open it again as it is.
                    tracing::error!(database = %id, error, "cannot restore the database");
                    entry = None;
                }
            }
        }
        if let Some(entry) = entry {
            if entry.spec.max_bytes == spec.max_bytes
                && entry.backed_up == store.is_some()
                && let Instance::Primary(database) = entry.instance
            {
                return Some(database);
            }
            // Reopened with other settings: one writer at a time.
            entry.instance.close().await;
        }
        let limits = Limits {
            max_bytes: spec.max_bytes,
            ..self.limits
        };
        let path = self.path(id);
        let missing = !tokio::fs::try_exists(&path).await.unwrap_or(true);
        if missing && let Some(store) = store {
            match backup::restore(store.as_ref(), id, &path, None).await {
                Ok(true) => {}
                Ok(false) => self.promote_replica(id).await,
                Err(error) => {
                    // Without the backup the database would start empty and replace it.
                    tracing::error!(database = %id, error, "cannot restore the database");
                    return None;
                }
            }
        } else if missing {
            self.promote_replica(id).await;
        }
        let shipping = store.cloned().map(|s| (id, s));
        match Database::open(&path, limits, shipping) {
            Ok(database) => {
                for file in replica::files(&self.replica_path(id)) {
                    let _ = tokio::fs::remove_file(file).await;
                }
                Some(database)
            }
            Err(error) => {
                tracing::error!(database = %id, error, "cannot open the database");
                None
            }
        }
    }

    /// Makes a replica's copy the database file (this node became the primary and has no
    /// backup of it): better the last state it received than an empty database.
    async fn promote_replica(&self, id: Uuid) {
        let copy = self.replica_path(id);
        if tokio::fs::try_exists(&copy).await.unwrap_or(false)
            && tokio::fs::rename(&copy, self.path(id)).await.is_ok()
        {
            tracing::warn!(database = %id, "the replica's copy becomes the database");
        }
    }

    /// Runs statements on a database as the query API does (one transaction); a replica runs
    /// read-only batches itself.
    ///
    /// # Errors
    ///
    /// The database is unknown, the token not allowed, or the query failed.
    pub async fn query(
        &self,
        id: Uuid,
        token: &str,
        statements: Vec<Statement>,
    ) -> Result<Vec<Outcome>, String> {
        let entry = self.authorized(id, token).map_err(|e| format!("{e:?}"))?;
        let answer = match entry.instance {
            Instance::Primary(database) => database.execute(statements).await,
            Instance::Replica(replica) => replica.query(statements).await,
        };
        answer.map(|a| a.outcomes).map_err(|e| e.to_string())
    }

    /// The database `id` if `token` may query it.
    fn authorized(&self, id: Uuid, token: &str) -> Result<Entry, ApiError> {
        let open = self.open.read().unwrap_or_else(PoisonError::into_inner);
        let entry = open.get(&id).ok_or(ApiError::NotFound)?;
        let hash = token_hash(token);
        // Comparing hashes: a timing difference reveals at most a prefix of a hash.
        if entry.spec.token_hashes.contains(&hash) {
            Ok(entry.clone())
        } else {
            Err(ApiError::Forbidden)
        }
    }

    /// The primary `id` if `token` is its replication token.
    fn replication_source(&self, id: Uuid, token: &str) -> Result<Database, ApiError> {
        let open = self.open.read().unwrap_or_else(PoisonError::into_inner);
        let entry = open.get(&id).ok_or(ApiError::NotFound)?;
        match (&entry.instance, entry.spec.replication_token_hash) {
            (Instance::Primary(database), Some(hash)) if hash == token_hash(token) => {
                Ok(database.clone())
            }
            (Instance::Primary(_), _) => Err(ApiError::Forbidden),
            (Instance::Replica(_), _) => Err(ApiError::NotFound),
        }
    }
}

/// The query API of a database node, with the replication API of its primaries (ADR-0125).
pub fn router(databases: Arc<Databases>) -> Router {
    Router::new()
        .route("/v1/databases/{id}/query", post(query))
        .route("/v1/databases/{id}/replication", get(replication_status))
        .route("/v1/databases/{id}/replication/snapshot", get(snapshot))
        .route("/v1/databases/{id}/replication/frames", get(frames))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(databases)
}

/// A query: one statement, or a batch that runs as one transaction.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Request {
    Batch { batch: Vec<Statement> },
    One(Statement),
}

#[derive(Debug, Serialize)]
struct Results {
    results: Vec<Outcome>,
    /// The state the batch saw (ADR-0125).
    bookmark: String,
}

#[derive(Debug)]
enum ApiError {
    Unauthenticated,
    Forbidden,
    NotFound,
    BadRequest(String),
    Query(QueryError),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::Unauthenticated => (
                StatusCode::UNAUTHORIZED,
                "unauthenticated",
                "a bearer token is required".to_owned(),
            ),
            // The same answer for a wrong token and an unknown database would hide which
            // databases exist, but ids are random; a clear answer helps more.
            Self::Forbidden => (
                StatusCode::FORBIDDEN,
                "forbidden",
                "the token may not query this database".to_owned(),
            ),
            Self::NotFound => (
                StatusCode::NOT_FOUND,
                "not_found",
                "no such database".to_owned(),
            ),
            Self::BadRequest(message) => (StatusCode::BAD_REQUEST, "invalid", message),
            Self::Query(error) => {
                let (status, code) = match &error {
                    QueryError::Invalid(_) => (StatusCode::BAD_REQUEST, "invalid"),
                    QueryError::Sql { .. } => (StatusCode::BAD_REQUEST, "sql"),
                    QueryError::Denied { .. } => (StatusCode::FORBIDDEN, "denied"),
                    QueryError::Timeout(_) => (StatusCode::REQUEST_TIMEOUT, "timeout"),
                    QueryError::TooLarge => (StatusCode::PAYLOAD_TOO_LARGE, "too_large"),
                    QueryError::Full => (StatusCode::INSUFFICIENT_STORAGE, "full"),
                    QueryError::Unavailable | QueryError::ReadOnly => {
                        (StatusCode::SERVICE_UNAVAILABLE, "unavailable")
                    }
                };
                (status, code, error.to_string())
            }
        };
        (
            status,
            axum::Json(serde_json::json!({ "error": { "code": code, "message": message } })),
        )
            .into_response()
    }
}

fn bearer(headers: &HeaderMap) -> Result<&str, ApiError> {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(ApiError::Unauthenticated)
}

fn database_id(id: &str) -> Result<Uuid, ApiError> {
    Uuid::parse_str(id).map_err(|_| ApiError::NotFound)
}

async fn query(
    State(databases): State<Arc<Databases>>,
    UrlPath(id): UrlPath<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<Response, ApiError> {
    let token = bearer(&headers)?;
    let id = database_id(&id)?;
    let entry = databases.authorized(id, token)?;
    let session_header = headers
        .get(replica::SESSION_HEADER)
        .map(|v| {
            v.to_str()
                .map_err(|_| ApiError::BadRequest("invalid session".into()))
        })
        .transpose()?;
    let session = Session::parse(session_header).map_err(ApiError::BadRequest)?;
    let request: Request =
        serde_json::from_slice(&body).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let statements = match request {
        Request::Batch { batch } => batch,
        Request::One(statement) => vec![statement],
    };
    let replica = match entry.instance {
        Instance::Primary(database) => {
            let answer = database
                .execute(statements)
                .await
                .map_err(ApiError::Query)?;
            return Ok(results(answer));
        }
        Instance::Replica(replica) => replica,
    };
    if replica.serves(session).await {
        match replica.query(statements).await {
            Ok(answer) => return Ok(results(answer)),
            Err(QueryError::ReadOnly) => {}
            Err(error) => return Err(ApiError::Query(error)),
        }
    }
    // Writes, sessions the replica cannot serve: the primary answers.
    let Role::Replica { primary_url, .. } = &entry.spec.role else {
        return Err(ApiError::Query(QueryError::Unavailable));
    };
    match replica::forward(
        &databases.client,
        primary_url,
        id,
        token,
        session_header,
        body,
    )
    .await
    {
        Ok((status, bytes)) => Ok((
            status,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            bytes,
        )
            .into_response()),
        Err(error) => {
            tracing::warn!(database = %id, error, "cannot forward to the primary");
            Err(ApiError::Query(QueryError::Unavailable))
        }
    }
}

fn results(answer: Answer) -> Response {
    axum::Json(Results {
        results: answer.outcomes,
        bookmark: answer.bookmark.to_string(),
    })
    .into_response()
}

/// `GET /v1/databases/{id}/replication` (a query token): the role and, on a replica, its lag.
async fn replication_status(
    State(databases): State<Arc<Databases>>,
    UrlPath(id): UrlPath<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let id = database_id(&id)?;
    let entry = databases.authorized(id, bearer(&headers)?)?;
    Ok(match entry.instance {
        Instance::Primary(database) => axum::Json(serde_json::json!({
            "role": "primary",
            "bookmark": database.position().to_string(),
        }))
        .into_response(),
        Instance::Replica(replica) => {
            let mut status = serde_json::to_value(replica.status()).unwrap_or_default();
            status["role"] = "replica".into();
            axum::Json(status).into_response()
        }
    })
}

/// `GET /v1/databases/{id}/replication/snapshot` (the replication token): the current
/// generation's database file.
async fn snapshot(
    State(databases): State<Arc<Databases>>,
    UrlPath(id): UrlPath<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let id = database_id(&id)?;
    let database = databases.replication_source(id, bearer(&headers)?)?;
    let staged = databases.dir.join(format!(
        "{}.snapshot-{}",
        id.simple(),
        Uuid::new_v4().simple()
    ));
    let copied = database.snapshot_to(&staged).await;
    // Open, then unlink: the copy disappears when the answer is sent or dropped.
    let file = match &copied {
        Ok(_) => tokio::fs::File::open(&staged).await.ok(),
        Err(_) => None,
    };
    let _ = tokio::fs::remove_file(&staged).await;
    let ((bookmark, page_size), Some(file)) = (
        copied.map_err(|e| {
            tracing::warn!(database = %id, error = e, "cannot copy a snapshot");
            ApiError::Query(QueryError::Unavailable)
        })?,
        file,
    ) else {
        return Err(ApiError::Query(QueryError::Unavailable));
    };
    Ok((
        [
            (replica::BOOKMARK_HEADER, bookmark.to_string()),
            (replica::PAGE_SIZE_HEADER, page_size.to_string()),
            (
                axum::http::header::CONTENT_TYPE.as_str(),
                "application/octet-stream".to_owned(),
            ),
        ],
        axum::body::Body::new(FileBody::new(file)),
    )
        .into_response())
}

#[derive(Debug, Deserialize)]
struct FramesQuery {
    after: String,
    #[serde(default)]
    wait_ms: u64,
}

/// `GET /v1/databases/{id}/replication/frames?after=&wait_ms=` (the replication token).
async fn frames(
    State(databases): State<Arc<Databases>>,
    UrlPath(id): UrlPath<String>,
    axum::extract::Query(query): axum::extract::Query<FramesQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let id = database_id(&id)?;
    let database = databases.replication_source(id, bearer(&headers)?)?;
    let after: Bookmark = query
        .after
        .parse()
        .map_err(|_| ApiError::BadRequest("after is a bookmark".into()))?;
    let pulled = database
        .frames(after, std::time::Duration::from_millis(query.wait_ms))
        .await
        .map_err(|error| {
            tracing::warn!(database = %id, error, "cannot read the WAL");
            ApiError::Query(QueryError::Unavailable)
        })?;
    Ok(match pulled {
        replica::Pulled::Frames {
            bytes,
            end,
            page_size,
        } => (
            [
                (replica::BOOKMARK_HEADER, end.to_string()),
                (replica::PAGE_SIZE_HEADER, page_size.to_string()),
                (
                    axum::http::header::CONTENT_TYPE.as_str(),
                    "application/octet-stream".to_owned(),
                ),
            ],
            bytes,
        )
            .into_response(),
        replica::Pulled::Current(position) => (
            StatusCode::NO_CONTENT,
            [(replica::BOOKMARK_HEADER, position.to_string())],
        )
            .into_response(),
        replica::Pulled::SnapshotRequired => (
            StatusCode::CONFLICT,
            axum::Json(serde_json::json!({ "error": {
                "code": "snapshot_required",
                "message": "the bookmark is not in the current generation",
            }})),
        )
            .into_response(),
    })
}

/// A response body read from an open file.
struct FileBody {
    file: tokio::fs::File,
    buffer: Box<[u8]>,
}

impl FileBody {
    fn new(file: tokio::fs::File) -> Self {
        Self {
            file,
            buffer: vec![0; 256 * 1024].into_boxed_slice(),
        }
    }
}

impl hyper::body::Body for FileBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        let mut read = tokio::io::ReadBuf::new(&mut this.buffer);
        match tokio::io::AsyncRead::poll_read(std::pin::Pin::new(&mut this.file), cx, &mut read) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(Err(e)) => std::task::Poll::Ready(Some(Err(e))),
            std::task::Poll::Ready(Ok(())) if read.filled().is_empty() => {
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Ready(Ok(())) => std::task::Poll::Ready(Some(Ok(
                hyper::body::Frame::data(Bytes::copy_from_slice(read.filled())),
            ))),
        }
    }
}
