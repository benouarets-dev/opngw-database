//! One database: a dedicated thread owns the SQLite connection (one writer, WAL), runs batches
//! of statements in a transaction and enforces the limits.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::limits::Limit;
use rusqlite::types::{ToSqlOutput, ValueRef};
use rusqlite::{Connection, OpenFlags, ToSql};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use tokio::sync::{mpsc, oneshot};

use crate::log::{Bookmark, Log, Tracker};

/// Limits of one database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Largest database file.
    pub max_bytes: u64,
    /// Longest time of one batch.
    pub max_duration: Duration,
    /// Most rows in one response.
    pub max_rows: usize,
    /// Most bytes of values in one response (roughly the JSON size).
    pub max_result_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_bytes: 1024 * 1024 * 1024,
            max_duration: Duration::from_secs(30),
            max_rows: 100_000,
            max_result_bytes: 32 * 1024 * 1024,
        }
    }
}

/// Longest SQL text of one statement.
pub const MAX_SQL: usize = 100_000;
/// Most statements in one batch.
pub const MAX_STATEMENTS: usize = 100;
/// Most bound parameters of one statement.
pub const MAX_PARAMS: usize = 100;
/// Largest string or blob value.
const MAX_VALUE: i32 = 16 * 1024 * 1024;

/// Pragmas a query may use: introspection and harmless settings. Everything else (journal mode,
/// size limit, file locations, …) is reserved to opngw.
const PRAGMAS: [&str; 19] = [
    "application_id",
    "collation_list",
    "data_version",
    "defer_foreign_keys",
    "foreign_key_check",
    "foreign_key_list",
    "foreign_keys",
    "freelist_count",
    "function_list",
    "index_info",
    "index_list",
    "index_xinfo",
    "integrity_check",
    "optimize",
    "page_count",
    "quick_check",
    "table_info",
    "table_list",
    "table_xinfo",
];

/// Virtual table modules a query may use (what Cloudflare D1 allows); every other module, such
/// as `rtree`, stays refused.
const VTAB_MODULES: [&str; 2] = ["fts5", "fts5vocab"];

/// A bound parameter: JSON `null`, a boolean (stored as 0/1), a number, a string, or
/// `{"blob": "<base64>"}`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum Param {
    Null,
    Bool(bool),
    Integer(i64),
    Real(f64),
    Text(String),
    Blob { blob: String },
}

impl ToSql for Param {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(match self {
            Self::Null => ToSqlOutput::Borrowed(ValueRef::Null),
            Self::Bool(b) => ToSqlOutput::Owned(i64::from(*b).into()),
            Self::Integer(i) => ToSqlOutput::Owned((*i).into()),
            Self::Real(r) => ToSqlOutput::Owned((*r).into()),
            Self::Text(t) => ToSqlOutput::Borrowed(ValueRef::Text(t.as_bytes())),
            Self::Blob { blob } => ToSqlOutput::Owned(
                STANDARD
                    .decode(blob)
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?
                    .into(),
            ),
        })
    }
}

/// One statement with its parameters (`?1`, `?2`, … or `?`).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Statement {
    pub sql: String,
    #[serde(default)]
    pub params: Vec<Param>,
}

/// What one statement returned.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Outcome {
    pub columns: Vec<String>,
    /// Rows as arrays of values; blobs as `{"blob": "<base64>"}`.
    pub rows: Vec<Vec<Json>>,
    pub meta: Meta,
}

/// Counters of one statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Meta {
    /// Rows inserted, updated or deleted.
    pub changes: u64,
    pub last_row_id: i64,
    pub duration_ms: u64,
    /// Whether the primary ran the statement (`false` on a read replica, ADR-0125).
    pub served_by_primary: bool,
}

/// What a batch returned, with the position of the state it saw (after a write: its commit).
#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    pub outcomes: Vec<Outcome>,
    pub bookmark: Bookmark,
}

/// Why a batch failed (nothing of it was kept).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueryError {
    /// The request itself is invalid (empty, too many statements, wrong parameter count, …).
    #[error("{0}")]
    Invalid(String),
    /// SQLite refused a statement.
    #[error("statement {index}: {message}")]
    Sql { index: usize, message: String },
    /// A statement is not allowed (pragmas, transactions, attaching databases, …).
    #[error("statement {index}: not allowed: {message}")]
    Denied { index: usize, message: String },
    /// The batch took longer than allowed.
    #[error("the batch took longer than {0} ms")]
    Timeout(u64),
    /// The result has more rows or bytes than allowed.
    #[error("the result is larger than allowed")]
    TooLarge,
    /// The database is full.
    #[error("the database reached its size limit")]
    Full,
    /// The database is not available (closed, removed, I/O failure).
    #[error("the database is not available")]
    Unavailable,
    /// A read replica cannot run the batch (it writes, or the replica lacks a table it uses);
    /// the primary runs it instead (ADR-0125).
    #[error("the batch needs the primary")]
    ReadOnly,
}

enum Job {
    Query(Vec<Statement>, oneshot::Sender<Result<Answer, QueryError>>),
    /// Closes the connection, then answers; later requests fail as unavailable.
    Close(oneshot::Sender<()>),
}

/// Handle of an open database; dropping the last one closes it.
#[derive(Debug, Clone)]
pub struct Database {
    jobs: mpsc::Sender<Job>,
    pub(crate) log: Arc<Log>,
    pub(crate) path: PathBuf,
}

/// Shared between the connection's hooks and the worker.
#[derive(Debug, Default)]
pub(crate) struct Guard {
    /// The worker runs its own statements (transaction control).
    pub(crate) internal: AtomicBool,
    /// Deadline in nanoseconds since `start`.
    pub(crate) deadline: AtomicU64,
    /// Why the authorizer refused the last statement.
    pub(crate) denied: std::sync::Mutex<Option<String>>,
}

impl Database {
    /// Opens (or creates) the database file and starts its worker; with `backup` every commit is
    /// shipped to the object store (ADR-0067). Needs a Tokio runtime for the uploads.
    ///
    /// # Errors
    ///
    /// The file cannot be opened or configured.
    pub fn open(
        path: &Path,
        limits: Limits,
        backup: Option<(uuid::Uuid, Arc<dyn crate::backup::ObjectStore>)>,
    ) -> Result<Self, String> {
        let guard = Arc::new(Guard::default());
        let connection = connect(path, limits, &guard, false).map_err(|e| e.to_string())?;
        // Only opngw checkpoints: when a generation starts (ADR-0067, ADR-0125).
        internal(&connection, &guard, "PRAGMA wal_autocheckpoint = 0")
            .map_err(|e| e.to_string())?;
        // Past the authorizer, like the worker's own statements.
        guard.internal.store(true, Ordering::Relaxed);
        let page_size = connection.pragma_query_value(None, "page_size", |r| r.get::<_, i64>(0));
        guard.internal.store(false, Ordering::Relaxed);
        let page_size = page_size.map_err(|e| e.to_string())?;
        let shipper = backup.map(|(id, store)| crate::backup::Shipper::new(id, path, store));
        let log = Arc::new(Log::default());
        let mut tracker = Tracker::new(
            path,
            Arc::clone(&log),
            usize::try_from(page_size).unwrap_or(4096),
            shipper,
        );
        let (jobs, mut queue) = mpsc::channel::<Job>(64);
        let name = path.display().to_string();
        let worker_log = Arc::clone(&log);
        std::thread::Builder::new()
            .name("opngw-db".into())
            .spawn(move || {
                let start = Instant::now();
                tracker.new_generation(|| checkpoint(&connection, &guard));
                let mut closed = None;
                while let Some(job) = queue.blocking_recv() {
                    match job {
                        Job::Query(statements, reply) => {
                            let result = run(
                                &connection,
                                &guard,
                                start,
                                limits,
                                &statements,
                                Mode::Primary,
                            )
                            .map(|outcomes| {
                                tracker.after_commit(|| checkpoint(&connection, &guard));
                                Answer {
                                    outcomes,
                                    bookmark: worker_log.position(),
                                }
                            });
                            let _ = reply.send(result);
                        }
                        Job::Close(reply) => {
                            closed = Some(reply);
                            break;
                        }
                    }
                }
                drop(connection);
                tracing::debug!(database = name, "closed");
                if let Some(reply) = closed {
                    let _ = reply.send(());
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(Self {
            jobs,
            log,
            path: path.to_path_buf(),
        })
    }

    /// Runs the statements in one transaction: all of them or none.
    ///
    /// # Errors
    ///
    /// See [`QueryError`].
    pub async fn query(&self, statements: Vec<Statement>) -> Result<Vec<Outcome>, QueryError> {
        self.execute(statements).await.map(|a| a.outcomes)
    }

    /// Like [`Database::query`], with the bookmark of the state the batch saw.
    ///
    /// # Errors
    ///
    /// See [`QueryError`].
    pub async fn execute(&self, statements: Vec<Statement>) -> Result<Answer, QueryError> {
        check_request(&statements)?;
        let (reply, answer) = oneshot::channel();
        self.jobs
            .send(Job::Query(statements, reply))
            .await
            .map_err(|_| QueryError::Unavailable)?;
        answer.await.map_err(|_| QueryError::Unavailable)?
    }

    /// Closes the database file (queued requests finish first; later ones fail) and waits until
    /// it is closed.
    pub async fn close(&self) {
        let (reply, done) = oneshot::channel();
        if self.jobs.send(Job::Close(reply)).await.is_ok() {
            let _ = done.await;
        }
    }
}

pub(crate) fn check_request(statements: &[Statement]) -> Result<(), QueryError> {
    if statements.is_empty() || statements.len() > MAX_STATEMENTS {
        return Err(QueryError::Invalid(format!(
            "a batch has 1 to {MAX_STATEMENTS} statements"
        )));
    }
    for (index, statement) in statements.iter().enumerate() {
        if statement.sql.trim().is_empty() || statement.sql.len() > MAX_SQL {
            return Err(QueryError::Invalid(format!(
                "statement {index}: SQL has 1 to {MAX_SQL} bytes"
            )));
        }
        if statement.params.len() > MAX_PARAMS {
            return Err(QueryError::Invalid(format!(
                "statement {index}: at most {MAX_PARAMS} parameters"
            )));
        }
    }
    Ok(())
}

/// A connection with the engine's settings, authorizer and limits; `read_only` for a replica's
/// file (rollback journal, never written through SQLite).
pub(crate) fn connect(
    path: &Path,
    limits: Limits,
    guard: &Arc<Guard>,
    read_only: bool,
) -> rusqlite::Result<Connection> {
    let flags = if read_only {
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX
    } else {
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
    };
    let mut connection = Connection::open_with_flags(path, flags)?;
    if !read_only {
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "NORMAL")?;
        let page_size: i64 = connection.pragma_query_value(None, "page_size", |r| r.get(0))?;
        let pages = limits.max_bytes / u64::try_from(page_size.max(512)).unwrap_or(4096);
        connection.pragma_update(
            None,
            "max_page_count",
            i64::try_from(pages.max(1)).unwrap_or(i64::MAX),
        )?;
    }
    connection.pragma_update(None, "foreign_keys", true)?;
    connection.pragma_update(None, "trusted_schema", false)?;
    connection.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?;
    connection.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA,
        false,
    )?;
    connection.set_limit(Limit::SQLITE_LIMIT_ATTACHED, 0)?;
    connection.set_limit(Limit::SQLITE_LIMIT_LENGTH, MAX_VALUE)?;
    connection.set_limit(
        Limit::SQLITE_LIMIT_SQL_LENGTH,
        i32::try_from(MAX_SQL).unwrap_or(i32::MAX),
    )?;
    connection.set_limit(
        Limit::SQLITE_LIMIT_VARIABLE_NUMBER,
        i32::try_from(MAX_PARAMS).unwrap_or(i32::MAX),
    )?;
    let hook = Arc::clone(guard);
    connection.authorizer(Some(move |context: AuthContext<'_>| {
        authorize(&hook, context)
    }))?;
    let progress = Arc::clone(guard);
    let start = Instant::now();
    connection.progress_handler(
        10_000,
        Some(move || {
            let now = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
            let deadline = progress.deadline.load(Ordering::Relaxed);
            deadline != 0 && now > deadline
        }),
    )?;
    Ok(connection)
}

pub(crate) fn authorize(guard: &Guard, context: AuthContext<'_>) -> Authorization {
    if guard.internal.load(Ordering::Relaxed) {
        return Authorization::Allow;
    }
    let refused = match context.action {
        AuthAction::Attach { .. } | AuthAction::Detach { .. } => Some("attaching databases"),
        AuthAction::Transaction { .. } | AuthAction::Savepoint { .. } => {
            Some("transaction control (every batch is one transaction)")
        }
        AuthAction::Pragma { pragma_name, .. }
            if !PRAGMAS.contains(&pragma_name.to_ascii_lowercase().as_str()) =>
        {
            Some("this pragma")
        }
        AuthAction::Function { function_name }
            if function_name.eq_ignore_ascii_case("load_extension") =>
        {
            Some("loading extensions")
        }
        // Full-text search as Cloudflare D1 offers it: FTS5 and its vocabulary tables. Their
        // shadow tables are ordinary tables in the database file (backups, branches and WAL
        // frames carry them like any other); defensive mode keeps them read-only to queries.
        AuthAction::CreateVtable { module_name, .. }
        | AuthAction::DropVtable { module_name, .. }
            if !VTAB_MODULES.contains(&module_name.to_ascii_lowercase().as_str()) =>
        {
            Some("virtual tables other than fts5 and fts5vocab")
        }
        // The temporary database has no size limit and lives as long as the connection.
        AuthAction::CreateTempTable { .. }
        | AuthAction::CreateTempIndex { .. }
        | AuthAction::CreateTempTrigger { .. }
        | AuthAction::CreateTempView { .. } => {
            Some("temporary tables, indexes, triggers and views")
        }
        _ => None,
    };
    match refused {
        Some(message) => {
            *guard
                .denied
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(message.to_owned());
            Authorization::Deny
        }
        None => Authorization::Allow,
    }
}

/// Moves the WAL into the database file and empties it.
pub(crate) fn checkpoint(connection: &Connection, guard: &Guard) -> Result<(), String> {
    guard.internal.store(true, Ordering::Relaxed);
    let busy = connection.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
        row.get::<_, i64>(0)
    });
    guard.internal.store(false, Ordering::Relaxed);
    match busy {
        Ok(0) => Ok(()),
        Ok(_) => Err("the checkpoint could not complete".into()),
        Err(e) => Err(e.to_string()),
    }
}

/// Runs the worker's own statement, past the authorizer.
pub(crate) fn internal(connection: &Connection, guard: &Guard, sql: &str) -> rusqlite::Result<()> {
    guard.internal.store(true, Ordering::Relaxed);
    let result = connection.execute_batch(sql);
    guard.internal.store(false, Ordering::Relaxed);
    result
}

/// Where a batch runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// The writer: one write transaction.
    Primary,
    /// A read replica: a read transaction; statements that are not read-only are refused before
    /// anything runs ([`QueryError::ReadOnly`]).
    Replica,
}

pub(crate) fn run(
    connection: &Connection,
    guard: &Guard,
    start: Instant,
    limits: Limits,
    statements: &[Statement],
    mode: Mode,
) -> Result<Vec<Outcome>, QueryError> {
    if mode == Mode::Replica {
        for statement in statements {
            // A statement the replica cannot compile (a table it has not received yet) or that
            // writes goes to the primary.
            let read_only = connection
                .prepare(statement.sql.trim())
                .is_ok_and(|s| s.readonly());
            guard
                .denied
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if !read_only {
                return Err(QueryError::ReadOnly);
            }
        }
    }
    let deadline = start.elapsed() + limits.max_duration;
    guard.deadline.store(
        u64::try_from(deadline.as_nanos()).unwrap_or(u64::MAX),
        Ordering::Relaxed,
    );
    let begin = match mode {
        Mode::Primary => "BEGIN IMMEDIATE",
        Mode::Replica => "BEGIN",
    };
    let result = internal(connection, guard, begin)
        .map_err(|_| QueryError::Unavailable)
        .and_then(|()| {
            let mut budget = Budget {
                rows: limits.max_rows,
                bytes: limits.max_result_bytes,
            };
            statements
                .iter()
                .enumerate()
                .map(|(index, statement)| {
                    execute(connection, guard, index, statement, &mut budget, mode)
                        .map_err(|e| e.with_timeout(limits.max_duration))
                })
                .collect::<Result<Vec<_>, _>>()
        });
    let end = if result.is_ok() { "COMMIT" } else { "ROLLBACK" };
    let ended = internal(connection, guard, end);
    guard.deadline.store(0, Ordering::Relaxed);
    match (result, ended) {
        (Ok(outcomes), Ok(())) => Ok(outcomes),
        (Ok(_), Err(e)) => Err(classify(0, &e, guard)),
        (Err(e), _) => {
            // A failed COMMIT leaves the transaction open; never keep it.
            if !connection.is_autocommit() {
                let _ = internal(connection, guard, "ROLLBACK");
            }
            Err(e)
        }
    }
}

/// What is left of the response limits.
struct Budget {
    rows: usize,
    bytes: usize,
}

impl QueryError {
    fn with_timeout(self, limit: Duration) -> Self {
        match self {
            Self::Sql { ref message, .. } if message == "interrupted" => {
                Self::Timeout(u64::try_from(limit.as_millis()).unwrap_or(u64::MAX))
            }
            other => other,
        }
    }
}

fn classify(index: usize, error: &rusqlite::Error, guard: &Guard) -> QueryError {
    let denied = guard
        .denied
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    match error {
        rusqlite::Error::SqliteFailure(e, _)
            if e.code == rusqlite::ErrorCode::OperationInterrupted =>
        {
            QueryError::Sql {
                index,
                message: "interrupted".into(),
            }
        }
        rusqlite::Error::SqliteFailure(e, _) if e.code == rusqlite::ErrorCode::DiskFull => {
            QueryError::Full
        }
        rusqlite::Error::SqliteFailure(e, _)
            if e.code == rusqlite::ErrorCode::AuthorizationForStatementDenied =>
        {
            QueryError::Denied {
                index,
                message: denied.unwrap_or_else(|| "this statement".into()),
            }
        }
        rusqlite::Error::MultipleStatement => {
            QueryError::Invalid(format!("statement {index}: one SQL statement per entry"))
        }
        other => QueryError::Sql {
            index,
            message: other.to_string(),
        },
    }
}

fn execute(
    connection: &Connection,
    guard: &Guard,
    index: usize,
    statement: &Statement,
    budget: &mut Budget,
    mode: Mode,
) -> Result<Outcome, QueryError> {
    let began = Instant::now();
    let sql = statement.sql.trim();
    // `VACUUM INTO` writes a copy of the database to any path; opngw maintains the file itself.
    if sql
        .split_whitespace()
        .next()
        .is_some_and(|w| w.eq_ignore_ascii_case("vacuum"))
    {
        return Err(QueryError::Denied {
            index,
            message: "VACUUM (opngw maintains the database file)".into(),
        });
    }
    let fail = |e: rusqlite::Error| classify(index, &e, guard);
    let mut prepared = connection.prepare(sql).map_err(fail)?;
    if prepared.parameter_count() != statement.params.len() {
        return Err(QueryError::Invalid(format!(
            "statement {index}: expects {} parameters, got {}",
            prepared.parameter_count(),
            statement.params.len()
        )));
    }
    for (i, param) in statement.params.iter().enumerate() {
        prepared.raw_bind_parameter(i + 1, param).map_err(fail)?;
    }
    let columns: Vec<String> = prepared.column_names().map(str::to_owned).collect();
    let mut rows = Vec::new();
    {
        let mut cursor = prepared.raw_query();
        while let Some(row) = cursor.next().map_err(fail)? {
            if budget.rows == 0 {
                return Err(QueryError::TooLarge);
            }
            budget.rows -= 1;
            let mut values = Vec::with_capacity(columns.len());
            for i in 0..columns.len() {
                let (value, size) = json(row.get_ref(i).map_err(fail)?);
                budget.bytes = budget.bytes.checked_sub(size).ok_or(QueryError::TooLarge)?;
                values.push(value);
            }
            rows.push(values);
        }
    }
    Ok(Outcome {
        columns,
        rows,
        meta: Meta {
            changes: if prepared.readonly() {
                0
            } else {
                connection.changes()
            },
            last_row_id: connection.last_insert_rowid(),
            duration_ms: u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX),
            served_by_primary: mode == Mode::Primary,
        },
    })
}

/// A value as JSON and roughly its size in the response.
fn json(value: ValueRef<'_>) -> (Json, usize) {
    match value {
        ValueRef::Null => (Json::Null, 4),
        ValueRef::Integer(i) => (Json::from(i), 20),
        ValueRef::Real(r) => (
            serde_json::Number::from_f64(r).map_or(Json::Null, Json::Number),
            24,
        ),
        ValueRef::Text(t) => (
            Json::String(String::from_utf8_lossy(t).into_owned()),
            t.len() + 2,
        ),
        ValueRef::Blob(b) => {
            let encoded = STANDARD.encode(b);
            let size = encoded.len() + 12;
            (serde_json::json!({ "blob": encoded }), size)
        }
    }
}

/// The files of a database (the database, its WAL and shared memory).
#[must_use]
pub fn files(path: &Path) -> [PathBuf; 3] {
    let with = |suffix: &str| {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        PathBuf::from(name)
    };
    [path.to_path_buf(), with("-wal"), with("-shm")]
}
