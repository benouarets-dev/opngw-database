//! SQLite databases of a database node (M19, ADR-0064): one writer per database (WAL), an
//! HTTP/JSON query API with bound parameters and transactional batches, and strict limits; FTS5
//! full-text search as in Cloudflare D1.

pub mod backup;
pub mod engine;
pub mod s3;
pub mod wal;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock};

use axum::Router;
use axum::extract::{DefaultBodyLimit, Path as UrlPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use engine::{Database, Limits, Outcome, Param, QueryError, Statement};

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
}

impl std::fmt::Debug for DatabaseSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseSpec")
            .field("id", &self.id)
            .field("tenant", &self.tenant)
            .field("tokens", &self.token_hashes.len())
            .field("max_bytes", &self.max_bytes)
            .field("restore", &self.restore)
            .finish()
    }
}

#[derive(Clone)]
struct Entry {
    spec: DatabaseSpec,
    database: Database,
    /// Whether commits are shipped to the backup store.
    backed_up: bool,
}

/// The databases of a node.
pub struct Databases {
    dir: PathBuf,
    limits: Limits,
    open: RwLock<HashMap<Uuid, Entry>>,
    backup: RwLock<Option<Arc<dyn backup::ObjectStore>>>,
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
        }))
    }

    fn path(&self, id: Uuid) -> PathBuf {
        self.dir.join(format!("{}.db", id.simple()))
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
            entry.database.close().await;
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
            if let Some(store) = &store {
                match self.apply_restore(&spec, entry.clone(), store).await {
                    Ok(kept) => entry = kept,
                    Err(error) => {
                        // The database was closed for the restore: open it again as it is.
                        tracing::error!(database = %id, error, "cannot restore the database");
                        entry = None;
                    }
                }
            }
            let database = match entry {
                Some(entry)
                    if entry.spec.max_bytes == spec.max_bytes
                        && entry.backed_up == store.is_some() =>
                {
                    entry.database
                }
                _ => {
                    let limits = Limits {
                        max_bytes: spec.max_bytes,
                        ..self.limits
                    };
                    let path = self.path(id);
                    if let Some(store) = &store
                        && !tokio::fs::try_exists(&path).await.unwrap_or(true)
                        && let Err(error) = backup::restore(store.as_ref(), id, &path, None).await
                    {
                        // Without the backup the database would start empty and replace it.
                        tracing::error!(database = %id, error, "cannot restore the database");
                        failed.push(id);
                        continue;
                    }
                    let shipping = store.clone().map(|s| (id, s));
                    match Database::open(&path, limits, shipping) {
                        Ok(database) => database,
                        Err(error) => {
                            tracing::error!(database = %id, error, "cannot open the database");
                            failed.push(id);
                            continue;
                        }
                    }
                }
            };
            next.insert(
                id,
                Entry {
                    spec,
                    database,
                    backed_up: store.is_some(),
                },
            );
        }
        *self.open.write().unwrap_or_else(PoisonError::into_inner) = next;
        // What is left was removed in the control plane. Its worker ends with the last handle.
        for id in current.into_keys() {
            let _ = tokio::fs::remove_file(self.restored_marker(id)).await;
            for file in engine::files(&self.path(id)) {
                match tokio::fs::remove_file(&file).await {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => tracing::warn!(file = %file.display(), error = %e, "cannot remove"),
                }
            }
            if let Some(store) = &store
                && let Err(error) = backup::remove_all(store.as_ref(), id).await
            {
                tracing::warn!(database = %id, error, "cannot remove the backups");
            }
            tracing::info!(database = %id, "database removed");
        }
        failed
    }

    /// Runs statements on a database as the query API does (one transaction).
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
        let database = self.authorized(id, token).map_err(|e| format!("{e:?}"))?;
        database.query(statements).await.map_err(|e| e.to_string())
    }

    /// The database `id` if `token` may query it.
    fn authorized(&self, id: Uuid, token: &str) -> Result<Database, ApiError> {
        let open = self.open.read().unwrap_or_else(PoisonError::into_inner);
        let entry = open.get(&id).ok_or(ApiError::NotFound)?;
        let hash = token_hash(token);
        // Comparing hashes: a timing difference reveals at most a prefix of a hash.
        if entry.spec.token_hashes.contains(&hash) {
            Ok(entry.database.clone())
        } else {
            Err(ApiError::Forbidden)
        }
    }
}

/// The query API of a database node.
pub fn router(databases: Arc<Databases>) -> Router {
    Router::new()
        .route("/v1/databases/{id}/query", post(query))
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
                    QueryError::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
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

async fn query(
    State(databases): State<Arc<Databases>>,
    UrlPath(id): UrlPath<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<axum::Json<Results>, ApiError> {
    let token = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(ApiError::Unauthenticated)?;
    let id = Uuid::parse_str(&id).map_err(|_| ApiError::NotFound)?;
    let database = databases.authorized(id, token)?;
    let request: Request =
        serde_json::from_slice(&body).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let statements = match request {
        Request::Batch { batch } => batch,
        Request::One(statement) => vec![statement],
    };
    let results = database.query(statements).await.map_err(ApiError::Query)?;
    Ok(axum::Json(Results { results }))
}
