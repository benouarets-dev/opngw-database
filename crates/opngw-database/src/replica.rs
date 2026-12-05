//! Read replicas and sessions (opngw ADR-0125). A primary serves its generation's snapshot (the
//! database file, unchanged between checkpoints) and the WAL frames of its commits; a replica keeps
//! a copy in the rollback journal mode, pulls the frames and writes their page images into the
//! file between requests, and answers read-only batches of sessions that allow it.

use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt as _, Empty, Full};
use hyper::{Request, StatusCode};
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use rusqlite::Connection;
use serde::Serialize;
use tokio::sync::{mpsc, oneshot, watch};
use uuid::Uuid;

use crate::engine::{self, Answer, Database, Guard, Limits, Mode, QueryError, Statement};
use crate::log::Bookmark;

/// Most WAL bytes in one answer of the frames API (whole commits; a larger commit alone).
pub const MAX_FRAMES: usize = 16 * 1024 * 1024;
/// Longest wait of the frames API for a new commit.
pub const MAX_WAIT: Duration = Duration::from_secs(25);
/// How long a replica behind a session's bookmark waits before the primary answers instead.
pub const CATCH_UP: Duration = Duration::from_millis(500);
/// Lag after which a replica logs a warning.
const LAG_WARNING: Duration = Duration::from_secs(30);
/// Size of a WAL frame header.
const FRAME_HEADER: usize = 24;

/// The header that carries a session's constraint or bookmark.
pub const SESSION_HEADER: &str = "x-opngw-session";
/// The header with a bookmark in the replication API.
pub const BOOKMARK_HEADER: &str = "x-opngw-bookmark";
/// The header with the page size in the replication API.
pub const PAGE_SIZE_HEADER: &str = "x-opngw-page-size";

/// What a request's session allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Session {
    /// No session or `first-primary`: the primary answers.
    Primary,
    /// `first-unconstrained`: any copy.
    Unconstrained,
    /// A copy at least at this bookmark.
    After(Bookmark),
}

impl Session {
    /// The session of a request's `x-opngw-session` header.
    ///
    /// # Errors
    ///
    /// The value is neither a constraint nor a bookmark.
    pub fn parse(header: Option<&str>) -> Result<Self, String> {
        match header.map(str::trim) {
            None | Some("first-primary") => Ok(Self::Primary),
            Some("first-unconstrained") => Ok(Self::Unconstrained),
            Some(value) => value.parse().map(Self::After).map_err(|_| {
                format!(
                    "{SESSION_HEADER} is first-primary, first-unconstrained or a bookmark \
                     (<16 hex digits>-<16 hex digits>)"
                )
            }),
        }
    }
}

/// An answer of the frames API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pulled {
    /// WAL frames of whole commits, ending at `end`.
    Frames {
        bytes: Vec<u8>,
        end: Bookmark,
        page_size: usize,
    },
    /// Nothing after the bookmark; the primary is here.
    Current(Bookmark),
    /// The bookmark is not in the primary's generation: take a snapshot.
    SnapshotRequired,
}

impl Database {
    /// The position of the last commit.
    #[must_use]
    pub fn position(&self) -> Bookmark {
        self.log.position()
    }

    /// Copies the current generation's snapshot (the database file) to `to`, with its bookmark
    /// (sequence 0) and page size.
    ///
    /// # Errors
    ///
    /// No generation has started yet, or the file cannot be copied.
    pub async fn snapshot_to(&self, to: &Path) -> Result<(Bookmark, usize), String> {
        let _files = self.log.files.read().await;
        let (generation, page_size) = {
            let state = self.log.lock();
            (state.generation, state.page_size)
        };
        if generation == 0 {
            return Err("the database has no generation yet".into());
        }
        let _ = tokio::fs::remove_file(to).await;
        tokio::fs::copy(&self.path, to)
            .await
            .map_err(|e| e.to_string())?;
        Ok((
            Bookmark {
                generation,
                sequence: 0,
            },
            page_size,
        ))
    }

    /// The WAL frames of the commits after `after`, waiting up to `wait` for one.
    ///
    /// # Errors
    ///
    /// The WAL cannot be read.
    pub async fn frames(&self, after: Bookmark, wait: Duration) -> Result<Pulled, String> {
        let deadline = tokio::time::Instant::now() + wait.min(MAX_WAIT);
        let mut changed = self.log.changed.subscribe();
        loop {
            {
                let _files = self.log.files.read().await;
                let (range, end, page_size) = {
                    let state = self.log.lock();
                    let after = if state.previous == Some(after) {
                        Bookmark {
                            generation: state.generation,
                            sequence: 0,
                        }
                    } else {
                        after
                    };
                    // A little behind at the last checkpoint: the rest of the old generation.
                    if let (Some(previous), Some(tail)) = (state.previous, &state.previous_tail)
                        && after.generation == previous.generation
                        && after.sequence < previous.sequence
                        && after.sequence >= tail.first
                    {
                        let index = usize::try_from(after.sequence - tail.first).unwrap_or(0);
                        let begin = if index == 0 { 0 } else { tail.ends[index - 1] };
                        return Ok(Pulled::Frames {
                            bytes: tail.bytes[begin..].to_vec(),
                            end: previous,
                            page_size: state.page_size,
                        });
                    }
                    let known = usize::try_from(after.sequence).unwrap_or(usize::MAX);
                    if state.generation == 0
                        || after.generation != state.generation
                        || known > state.ends.len()
                    {
                        return Ok(Pulled::SnapshotRequired);
                    }
                    if known == state.ends.len() {
                        (None, state.position(), state.page_size)
                    } else {
                        let begin = if known == 0 {
                            crate::wal::HEADER as u64
                        } else {
                            state.ends[known - 1]
                        };
                        // Whole commits up to the size limit, at least one.
                        let mut last = known;
                        while last + 1 < state.ends.len()
                            && state.ends[last + 1] - begin <= MAX_FRAMES as u64
                        {
                            last += 1;
                        }
                        let end = Bookmark {
                            generation: state.generation,
                            sequence: last as u64 + 1,
                        };
                        (Some((begin, state.ends[last])), end, state.page_size)
                    }
                };
                if let Some((begin, stop)) = range {
                    let wal = engine::files(&self.path)[1].clone();
                    let bytes = tokio::task::spawn_blocking(move || read_range(&wal, begin, stop))
                        .await
                        .map_err(|e| e.to_string())?
                        .map_err(|e| e.to_string())?;
                    return Ok(Pulled::Frames {
                        bytes,
                        end,
                        page_size,
                    });
                }
                if tokio::time::Instant::now() >= deadline {
                    return Ok(Pulled::Current(end));
                }
            }
            // A commit or the deadline; the next look answers either way.
            let _ = tokio::time::timeout_at(deadline, changed.changed()).await;
        }
    }
}

pub(crate) fn read_range(path: &Path, begin: u64, end: u64) -> std::io::Result<Vec<u8>> {
    let mut file = std::fs::File::open(path)?;
    file.seek(SeekFrom::Start(begin))?;
    let mut bytes = vec![0; usize::try_from(end - begin).unwrap_or(0)];
    file.read_exact(&mut bytes)?;
    Ok(bytes)
}

/// Where a replica pulls from: the primary's replication API, or the primary itself in tests.
#[async_trait::async_trait]
pub trait Source: Send + Sync + std::fmt::Debug + 'static {
    /// Writes the primary's snapshot to `to`; its bookmark and page size.
    async fn snapshot(&self, to: &Path) -> Result<(Bookmark, usize), String>;
    /// The frames after `after`, waiting up to `wait`.
    async fn frames(&self, after: Bookmark, wait: Duration) -> Result<Pulled, String>;
}

#[async_trait::async_trait]
impl Source for Database {
    async fn snapshot(&self, to: &Path) -> Result<(Bookmark, usize), String> {
        self.snapshot_to(to).await
    }

    async fn frames(&self, after: Bookmark, wait: Duration) -> Result<Pulled, String> {
        Database::frames(self, after, wait).await
    }
}

type HttpClient<B> = Client<HttpsConnector<HttpConnector>, B>;

/// An HTTP client for other database nodes (replication and forwarded queries).
pub(crate) fn client<B>() -> HttpClient<B>
where
    B: hyper::body::Body + Send + Unpin + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_webpki_roots()
        .https_or_http()
        .enable_http1()
        .build();
    Client::builder(TokioExecutor::new()).build(connector)
}

/// The replication API of a primary on another database node.
pub struct HttpSource {
    base: String,
    id: Uuid,
    token: String,
    client: HttpClient<Empty<Bytes>>,
}

impl std::fmt::Debug for HttpSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpSource")
            .field("base", &self.base)
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl HttpSource {
    /// The primary at `base` (`http(s)://host:port`), with the database's replication token.
    #[must_use]
    pub fn new(base: &str, id: Uuid, token: &str) -> Self {
        Self {
            base: base.trim_end_matches('/').to_owned(),
            id,
            token: token.to_owned(),
            client: client(),
        }
    }

    async fn get(&self, path: &str) -> Result<hyper::Response<hyper::body::Incoming>, String> {
        let request = Request::get(format!(
            "{}/v1/databases/{}/replication/{path}",
            self.base, self.id
        ))
        .header("authorization", format!("Bearer {}", self.token))
        .body(Empty::new())
        .map_err(|e| e.to_string())?;
        self.client
            .request(request)
            .await
            .map_err(|e| format!("{}: {e}", self.base))
    }
}

fn header<T: std::str::FromStr>(
    response: &hyper::Response<hyper::body::Incoming>,
    name: &str,
) -> Result<T, String> {
    response
        .headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| format!("the primary sent no valid {name}"))
}

#[async_trait::async_trait]
impl Source for HttpSource {
    async fn snapshot(&self, to: &Path) -> Result<(Bookmark, usize), String> {
        let response = self.get("snapshot").await?;
        if response.status() != StatusCode::OK {
            return Err(format!("the primary answered {}", response.status()));
        }
        let bookmark = header(&response, BOOKMARK_HEADER)?;
        let page_size = header(&response, PAGE_SIZE_HEADER)?;
        let mut file = crate::backup::private_file(to)
            .await
            .map_err(|e| e.to_string())?;
        let mut body = response.into_body();
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|e| e.to_string())?;
            if let Some(data) = frame.data_ref() {
                tokio::io::AsyncWriteExt::write_all(&mut file, data)
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
        file.sync_all().await.map_err(|e| e.to_string())?;
        Ok((bookmark, page_size))
    }

    async fn frames(&self, after: Bookmark, wait: Duration) -> Result<Pulled, String> {
        let response = self
            .get(&format!(
                "frames?after={after}&wait_ms={}",
                wait.as_millis()
            ))
            .await?;
        match response.status() {
            StatusCode::OK => {
                let end = header(&response, BOOKMARK_HEADER)?;
                let page_size = header(&response, PAGE_SIZE_HEADER)?;
                let bytes = http_body_util::Limited::new(response.into_body(), MAX_FRAMES * 2)
                    .collect()
                    .await
                    .map_err(|e| e.to_string())?
                    .to_bytes()
                    .to_vec();
                Ok(Pulled::Frames {
                    bytes,
                    end,
                    page_size,
                })
            }
            StatusCode::NO_CONTENT => Ok(Pulled::Current(header(&response, BOOKMARK_HEADER)?)),
            StatusCode::CONFLICT => Ok(Pulled::SnapshotRequired),
            status => Err(format!("the primary answered {status}")),
        }
    }
}

/// Forwards a query to the primary's query API with the caller's token and session; the status
/// and body come back unchanged.
pub(crate) async fn forward(
    client: &HttpClient<Full<Bytes>>,
    base: &str,
    id: Uuid,
    token: &str,
    session: Option<&str>,
    body: Bytes,
) -> Result<(StatusCode, Bytes), String> {
    let mut request = Request::post(format!(
        "{}/v1/databases/{id}/query",
        base.trim_end_matches('/')
    ))
    .header("authorization", format!("Bearer {token}"))
    .header("content-type", "application/json");
    if let Some(session) = session {
        request = request.header(SESSION_HEADER, session);
    }
    let request = request.body(Full::new(body)).map_err(|e| e.to_string())?;
    let response = tokio::time::timeout(Duration::from_secs(60), client.request(request))
        .await
        .map_err(|_| "the primary did not answer in time".to_owned())?
        .map_err(|e| format!("{base}: {e}"))?;
    let status = response.status();
    let bytes = http_body_util::Limited::new(response.into_body(), 64 * 1024 * 1024)
        .collect()
        .await
        .map_err(|e| e.to_string())?
        .to_bytes();
    Ok((status, bytes))
}

/// Lag and progress of a replica.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ReplicaStatus {
    /// The state the replica serves; `None` until its first snapshot.
    pub bookmark: Option<String>,
    /// The primary's position as last seen.
    pub primary_bookmark: Option<String>,
    /// Commits of the primary's generation not applied yet.
    pub lag_commits: u64,
    /// Time since the replica was last in sync with the primary (0 while it is).
    pub lag_ms: u64,
    /// Snapshots taken since the replica opened.
    pub snapshots: u64,
    /// Why the replica took its last snapshot (`start`, `new generation`, a failed apply).
    pub snapshot_reason: Option<String>,
    /// Unix milliseconds of the last answer of the primary.
    pub last_pull_at: Option<u64>,
    /// The last failure to pull, while it lasts.
    pub error: Option<String>,
}

#[derive(Debug, Default)]
struct Progress {
    applied: Option<Bookmark>,
    primary: Option<Bookmark>,
    /// Since when the replica knows it is behind or cannot reach the primary.
    behind_since: Option<Instant>,
    snapshots: u64,
    /// Why the next (or last) snapshot is taken.
    reason: Option<String>,
    last_pull: Option<u64>,
    error: Option<String>,
}

impl Progress {
    fn status(&self) -> ReplicaStatus {
        let lag_commits = match (self.applied, self.primary) {
            (Some(a), Some(p)) if a.generation == p.generation => {
                p.sequence.saturating_sub(a.sequence)
            }
            (_, Some(p)) => p.sequence.max(1),
            _ => 0,
        };
        ReplicaStatus {
            bookmark: self.applied.map(|b| b.to_string()),
            primary_bookmark: self.primary.map(|b| b.to_string()),
            lag_commits,
            lag_ms: self.behind_since.map_or(0, |t| {
                u64::try_from(t.elapsed().as_millis()).unwrap_or(u64::MAX)
            }),
            snapshots: self.snapshots,
            snapshot_reason: self.reason.clone(),
            last_pull_at: self.last_pull,
            error: self.error.clone(),
        }
    }

    fn seen(&mut self, primary: Bookmark) {
        self.primary = Some(primary);
        self.last_pull = Some(now_ms());
        self.error = None;
        if self.applied.is_some_and(|a| a >= primary) {
            self.behind_since = None;
        } else if self.behind_since.is_none() {
            self.behind_since = Some(Instant::now());
        }
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

enum Job {
    Query(Vec<Statement>, oneshot::Sender<Result<Answer, QueryError>>),
    /// A new copy at `bookmark` (a snapshot written to the staged file).
    Install(Bookmark, oneshot::Sender<Result<(), String>>),
    Apply(
        Vec<u8>,
        usize,
        Bookmark,
        oneshot::Sender<Result<(), String>>,
    ),
    Close(oneshot::Sender<()>),
}

/// Handle of a read replica; dropping the last one stops its pulls and closes it.
#[derive(Debug, Clone)]
pub struct Replica {
    jobs: mpsc::Sender<Job>,
    progress: Arc<Mutex<Progress>>,
    applied: watch::Receiver<Option<Bookmark>>,
    pull: Arc<AbortOnDrop>,
}

#[derive(Debug)]
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The files of a replica at `path` (the copy, a staged snapshot, a stale rollback journal).
#[must_use]
pub fn files(path: &Path) -> [PathBuf; 3] {
    let with = |suffix: &str| {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        PathBuf::from(name)
    };
    [path.to_path_buf(), with("-staged"), with("-journal")]
}

impl Replica {
    /// Opens a replica at `path` (deleting what is there: a replica starts from a snapshot) and
    /// starts pulling from `source`. Needs a Tokio runtime.
    ///
    /// # Errors
    ///
    /// The worker thread cannot be started.
    pub fn open(path: &Path, limits: Limits, source: Arc<dyn Source>) -> Result<Self, String> {
        for file in files(path) {
            let _ = std::fs::remove_file(file);
        }
        let (jobs, queue) = mpsc::channel::<Job>(64);
        let worker_path = path.to_path_buf();
        std::thread::Builder::new()
            .name("opngw-replica".into())
            .spawn(move || worker(&worker_path, limits, queue))
            .map_err(|e| e.to_string())?;
        let progress = Arc::new(Mutex::new(Progress::default()));
        let (applied_tx, applied) = watch::channel(None);
        let pull = tokio::spawn(pull(
            path.to_path_buf(),
            source,
            jobs.clone(),
            Arc::clone(&progress),
            applied_tx,
        ));
        Ok(Self {
            jobs,
            progress,
            applied,
            pull: Arc::new(AbortOnDrop(pull.abort_handle())),
        })
    }

    /// The state the replica serves; `None` before its first snapshot.
    #[must_use]
    pub fn position(&self) -> Option<Bookmark> {
        *self.applied.borrow()
    }

    /// Lag and progress.
    #[must_use]
    pub fn status(&self) -> ReplicaStatus {
        self.progress
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .status()
    }

    /// Whether the replica may answer the session now, after waiting up to [`CATCH_UP`] for a
    /// bookmark ahead of it.
    pub async fn serves(&self, session: Session) -> bool {
        match session {
            Session::Primary => false,
            Session::Unconstrained => self.position().is_some(),
            Session::After(wanted) => {
                let mut applied = self.applied.clone();
                tokio::time::timeout(
                    CATCH_UP,
                    applied.wait_for(|a| a.is_some_and(|a| a >= wanted)),
                )
                .await
                .is_ok_and(|r| r.is_ok())
            }
        }
    }

    /// Runs read-only statements on the copy; [`QueryError::ReadOnly`] when the primary has to.
    ///
    /// # Errors
    ///
    /// See [`QueryError`].
    pub async fn query(&self, statements: Vec<Statement>) -> Result<Answer, QueryError> {
        engine::check_request(&statements)?;
        let (reply, answer) = oneshot::channel();
        self.jobs
            .send(Job::Query(statements, reply))
            .await
            .map_err(|_| QueryError::Unavailable)?;
        answer.await.map_err(|_| QueryError::Unavailable)?
    }

    /// Stops the replica and waits until its file is closed.
    pub async fn close(&self) {
        self.pull.0.abort();
        let (reply, done) = oneshot::channel();
        if self.jobs.send(Job::Close(reply)).await.is_ok() {
            let _ = done.await;
        }
    }
}

/// Pulls until stopped: a snapshot first (and whenever the primary asks for one), then the frames
/// of every commit, long polling.
async fn pull(
    path: PathBuf,
    source: Arc<dyn Source>,
    jobs: mpsc::Sender<Job>,
    progress: Arc<Mutex<Progress>>,
    applied: watch::Sender<Option<Bookmark>>,
) {
    let staged = files(&path)[1].clone();
    let mut backoff = Duration::from_millis(200);
    let mut warned = false;
    let lock = || progress.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        let current = *applied.borrow();
        let step = async {
            match current {
                None => {
                    let (bookmark, _) = source.snapshot(&staged).await?;
                    let (reply, done) = oneshot::channel();
                    jobs.send(Job::Install(bookmark, reply))
                        .await
                        .map_err(|_| "closed".to_owned())?;
                    done.await.map_err(|_| "closed".to_owned())??;
                    let mut p = lock();
                    if p.snapshots == 0 {
                        p.reason = Some("start".into());
                    }
                    p.snapshots += 1;
                    p.applied = Some(bookmark);
                    let primary = bookmark.max(p.primary.unwrap_or_default());
                    p.seen(primary);
                    drop(p);
                    applied.send_replace(Some(bookmark));
                    Ok::<(), String>(())
                }
                Some(at) => match source.frames(at, MAX_WAIT).await? {
                    Pulled::Frames {
                        bytes,
                        end,
                        page_size,
                    } => {
                        lock().seen(end);
                        let (reply, done) = oneshot::channel();
                        jobs.send(Job::Apply(bytes, page_size, end, reply))
                            .await
                            .map_err(|_| "closed".to_owned())?;
                        if let Err(error) = done.await.map_err(|_| "closed".to_owned())? {
                            // The worker dropped the copy; the next step takes a snapshot.
                            applied.send_replace(None);
                            lock().reason = Some(format!("cannot apply the frames: {error}"));
                            return Err(format!("cannot apply the frames: {error}"));
                        }
                        let mut p = lock();
                        p.applied = Some(end);
                        p.seen(end);
                        drop(p);
                        applied.send_replace(Some(end));
                        Ok(())
                    }
                    Pulled::Current(primary) => {
                        lock().seen(primary);
                        Ok(())
                    }
                    Pulled::SnapshotRequired => {
                        tracing::info!(replica = %path.display(), "the primary started a new generation; taking a snapshot");
                        lock().reason = Some(format!("new generation (at {at})"));
                        // Until the new copy is installed the primary answers every query.
                        applied.send_replace(None);
                        Ok(())
                    }
                },
            }
        };
        match step.await {
            Ok(()) => backoff = Duration::from_millis(200),
            Err(error) => {
                {
                    let mut p = lock();
                    if p.behind_since.is_none() {
                        p.behind_since = Some(Instant::now());
                    }
                    p.error = Some(error.clone());
                }
                tracing::warn!(replica = %path.display(), error, "cannot pull from the primary; retrying");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(10));
            }
        }
        let lag = lock().behind_since.map(|t| t.elapsed());
        if lag.is_some_and(|l| l > LAG_WARNING) {
            if !warned {
                tracing::warn!(replica = %path.display(), lag_s = lag.map_or(0, |l| l.as_secs()), "the replica is behind the primary");
                warned = true;
            }
        } else {
            warned = false;
        }
    }
}

/// The replica's thread: owns the read-only connection, answers queries and applies what the
/// pull task hands over between them.
fn worker(path: &Path, limits: Limits, mut queue: mpsc::Receiver<Job>) {
    let guard = Arc::new(Guard::default());
    let start = Instant::now();
    let mut connection: Option<Connection> = None;
    let mut position: Option<Bookmark> = None;
    let staged = files(path)[1].clone();
    let mut closed = None;
    while let Some(job) = queue.blocking_recv() {
        match job {
            Job::Query(statements, reply) => {
                let result = match (&connection, position) {
                    (Some(c), Some(bookmark)) => {
                        engine::run(c, &guard, start, limits, &statements, Mode::Replica)
                            .map(|outcomes| Answer { outcomes, bookmark })
                    }
                    _ => Err(QueryError::ReadOnly),
                };
                let _ = reply.send(result);
            }
            Job::Install(bookmark, reply) => {
                connection = None;
                let result = (|| {
                    let file = std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(&staged)
                        .map_err(|e| e.to_string())?;
                    let pages = file.metadata().map_err(|e| e.to_string())?.len();
                    let page_size = page_size_of(&file)?;
                    let pages =
                        u32::try_from(pages / page_size as u64).map_err(|e| e.to_string())?;
                    rollback_header(&file, pages)?;
                    drop(file);
                    let _ = std::fs::remove_file(&files(path)[2]);
                    std::fs::rename(&staged, path).map_err(|e| e.to_string())?;
                    engine::connect(path, limits, &guard, true).map_err(|e| e.to_string())
                })();
                let result = result.map(|c| {
                    connection = Some(c);
                    position = Some(bookmark);
                });
                let _ = reply.send(result);
            }
            Job::Apply(bytes, page_size, end, reply) => {
                let result = apply(path, page_size, &bytes);
                if result.is_ok() {
                    position = Some(end);
                } else {
                    // A half-applied copy must not serve: the next snapshot replaces it.
                    connection = None;
                    position = None;
                }
                let _ = reply.send(result);
            }
            Job::Close(reply) => {
                closed = Some(reply);
                break;
            }
        }
    }
    drop(connection);
    if let Some(reply) = closed {
        let _ = reply.send(());
    }
}

fn be(bytes: &[u8], at: usize) -> u32 {
    u32::from_be_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
}

/// The page size in a database file's header.
fn page_size_of(file: &std::fs::File) -> Result<usize, String> {
    let mut header = [0u8; 100];
    let mut reader = file;
    reader.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
    reader.read_exact(&mut header).map_err(|e| e.to_string())?;
    Ok(match u16::from_be_bytes([header[16], header[17]]) {
        1 => 65_536,
        n => usize::from(n),
    })
}

/// Sets the header of a copy to the rollback journal mode with `pages` pages and a new change
/// counter, so a connection drops its page cache before its next read
/// (<https://sqlite.org/fileformat2.html#database_header>).
fn rollback_header(file: &std::fs::File, pages: u32) -> Result<(), String> {
    let mut header = [0u8; 100];
    let mut handle = file;
    handle.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
    handle.read_exact(&mut header).map_err(|e| e.to_string())?;
    // File format write and read versions: 1 = legacy (rollback journal), 2 = WAL.
    header[18] = 1;
    header[19] = 1;
    let counter = be(&header, 24).wrapping_add(1).to_be_bytes();
    header[24..28].copy_from_slice(&counter);
    header[28..32].copy_from_slice(&pages.to_be_bytes());
    // "Version valid for": the size in the header is valid for this change counter.
    header[92..96].copy_from_slice(&counter);
    handle.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
    handle.write_all(&header).map_err(|e| e.to_string())
}

/// Writes the newest image of every page of whole committed WAL frames into the copy and cuts
/// it to the last commit's size.
pub(crate) fn apply(path: &Path, page_size: usize, frames: &[u8]) -> Result<(), String> {
    let frame = FRAME_HEADER + page_size;
    if frames.is_empty() || !frames.len().is_multiple_of(frame) {
        return Err("the frames are not whole".into());
    }
    let mut pages = std::collections::BTreeMap::new();
    let mut size = 0;
    for (index, chunk) in frames.chunks_exact(frame).enumerate() {
        let page = be(chunk, 0);
        if page == 0 {
            return Err("a frame without a page number".into());
        }
        pages.insert(page, index * frame + FRAME_HEADER);
        let commit = be(chunk, 4);
        if commit != 0 {
            size = commit;
        }
    }
    if be(&frames[frames.len() - frame..], 4) == 0 {
        return Err("the frames end inside a commit".into());
    }
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|e| e.to_string())?;
    for (page, at) in pages.range(..=size) {
        file.seek(SeekFrom::Start(u64::from(page - 1) * page_size as u64))
            .map_err(|e| e.to_string())?;
        file.write_all(&frames[*at..*at + page_size])
            .map_err(|e| e.to_string())?;
    }
    file.set_len(u64::from(size) * page_size as u64)
        .map_err(|e| e.to_string())?;
    rollback_header(&file, size)
}
