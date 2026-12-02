//! Continuous backups to object storage (ADR-0067). A database's history is a series of
//! generations: a snapshot of the database file right after a checkpoint, then the WAL segments
//! of every commit since, in order. Restoring writes the snapshot and the concatenated segments
//! (up to a point in time) and lets SQLite read the WAL.
//!
//! Layout: `databases/<id>/<generation>/snapshot` and
//! `databases/<id>/<generation>/wal/<sequence>-<unix ms>`, generations named by their start
//! time in Unix milliseconds (13 digits), so names sort by time.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use uuid::Uuid;

use crate::wal::{self, Position};

/// Where backups go (S3 in production, memory in tests).
#[async_trait::async_trait]
pub trait ObjectStore: Send + Sync + std::fmt::Debug + 'static {
    /// Stores an object.
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), String>;
    /// Stores the contents of a file (may be large).
    async fn put_file(&self, key: &str, path: &Path) -> Result<(), String>;
    /// An object, if it exists (small objects).
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String>;
    /// Writes an object to a new file readable by the owner only; `false` if it does not exist.
    async fn get_to_file(&self, key: &str, path: &Path) -> Result<bool, String> {
        match self.get(key).await? {
            Some(body) => {
                use tokio::io::AsyncWriteExt as _;
                let mut file = private_file(path).await.map_err(|e| e.to_string())?;
                file.write_all(&body).await.map_err(|e| e.to_string())?;
                file.sync_all().await.map_err(|e| e.to_string())?;
                Ok(true)
            }
            None => Ok(false),
        }
    }
    /// Keys under a prefix, sorted.
    async fn list(&self, prefix: &str) -> Result<Vec<String>, String>;
    /// Removes objects.
    async fn delete(&self, keys: Vec<String>) -> Result<(), String>;
}

/// How long generations are kept (the window of point-in-time restores); the two newest are kept
/// in any case.
pub const RETENTION: Duration = Duration::from_hours(7 * 24);
/// WAL size after which a checkpoint starts a new generation.
pub const WAL_LIMIT: usize = 64 * 1024 * 1024;

/// Creates (or truncates) a file readable by its owner only (backups hold database contents).
///
/// # Errors
///
/// The file cannot be created.
pub async fn private_file(path: &Path) -> std::io::Result<tokio::fs::File> {
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    options.mode(0o600);
    options.open(path).await
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn prefix(id: Uuid) -> String {
    format!("databases/{}/", id.simple())
}

enum Upload {
    Snapshot { generation: String, file: PathBuf },
    Segment { key: String, bytes: Vec<u8> },
}

/// Ships one database's WAL; lives in the database's worker thread.
pub(crate) struct Shipper {
    id: Uuid,
    db: PathBuf,
    generation: String,
    sequence: u64,
    position: Option<Position>,
    uploads: mpsc::UnboundedSender<Upload>,
}

impl Shipper {
    /// Starts the uploader of a database.
    pub(crate) fn new(id: Uuid, db: &Path, store: Arc<dyn ObjectStore>) -> Self {
        let (uploads, queue) = mpsc::unbounded_channel();
        tokio::spawn(upload(id, store, queue));
        Self {
            id,
            db: db.to_path_buf(),
            generation: String::new(),
            sequence: 0,
            position: None,
            uploads,
        }
    }

    fn wal(&self) -> PathBuf {
        crate::engine::files(&self.db)[1].clone()
    }

    /// Starts a new generation: checkpoints the WAL into the file (the worker owns the only
    /// connection), copies the file aside and queues it as the snapshot.
    pub(crate) fn new_generation(&mut self, checkpoint: impl FnOnce() -> Result<(), String>) {
        if let Err(error) = checkpoint() {
            tracing::warn!(database = %self.id, error, "checkpoint failed; keeping the generation");
            return;
        }
        let generation = format!("{:013}", now_ms());
        let file = self.db.with_extension(format!("snapshot-{generation}"));
        if let Err(error) = std::fs::copy(&self.db, &file) {
            tracing::error!(database = %self.id, error = %error, "cannot copy the snapshot");
            return;
        }
        self.generation.clone_from(&generation);
        self.sequence = 0;
        self.position = None;
        let _ = self.uploads.send(Upload::Snapshot { generation, file });
    }

    /// Queues the WAL frames committed since the last call; starts a new generation when the
    /// WAL is large.
    pub(crate) fn after_commit(&mut self, checkpoint: impl FnOnce() -> Result<(), String>) {
        if self.generation.is_empty() {
            return self.new_generation(checkpoint);
        }
        // Only what was written since the last segment is read.
        let begin = self.position.map_or(0, |p| p.offset);
        let Ok(bytes) = read_from(&self.wal(), begin) else {
            return;
        };
        let from = match self.position {
            Some(p) => p,
            None => match wal::start(&bytes) {
                Some(p) => p,
                None => return,
            },
        };
        let Some(to) = bytes
            .get(from.offset - begin..)
            .and_then(|tail| wal::advance(&from, tail))
        else {
            return;
        };
        let key = format!(
            "{}{}/wal/{:08}-{:013}",
            prefix(self.id),
            self.generation,
            self.sequence,
            now_ms()
        );
        let _ = self.uploads.send(Upload::Segment {
            key,
            bytes: bytes[..to.offset - begin].to_vec(),
        });
        self.sequence += 1;
        self.position = Some(to);
        if to.offset > WAL_LIMIT {
            self.new_generation(checkpoint);
        }
    }
}

/// The file from `offset` to its end.
fn read_from(path: &Path, offset: usize) -> std::io::Result<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path)?;
    file.seek(SeekFrom::Start(offset as u64))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Uploads in order; retries until it succeeds (the queue keeps the order).
async fn upload(id: Uuid, store: Arc<dyn ObjectStore>, mut queue: mpsc::UnboundedReceiver<Upload>) {
    while let Some(item) = queue.recv().await {
        let mut backoff = Duration::from_millis(200);
        loop {
            let result = match &item {
                Upload::Snapshot { generation, file } => {
                    let key = format!("{}{generation}/snapshot", prefix(id));
                    store.put_file(&key, file).await
                }
                Upload::Segment { key, bytes } => store.put(key, bytes.clone()).await,
            };
            match result {
                Ok(()) => break,
                Err(error) => {
                    tracing::warn!(database = %id, error, "backup upload failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
            }
        }
        if let Upload::Snapshot { file, .. } = item {
            let _ = tokio::fs::remove_file(&file).await;
            if let Err(error) = prune(store.as_ref(), id, now_ms()).await {
                tracing::warn!(database = %id, error, "cannot remove old generations");
            }
        }
    }
}

/// Generations of a database with their snapshot and segments, oldest first.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Generation {
    pub name: String,
    pub snapshot: bool,
    /// Segment keys in order, with their commit time.
    pub segments: Vec<(String, u64)>,
}

/// The backups of a database.
///
/// # Errors
///
/// The store failed.
pub async fn generations(store: &dyn ObjectStore, id: Uuid) -> Result<Vec<Generation>, String> {
    let base = prefix(id);
    let mut out: Vec<Generation> = Vec::new();
    for key in store.list(&base).await? {
        let Some(rest) = key.strip_prefix(&base) else {
            continue;
        };
        let Some((name, item)) = rest.split_once('/') else {
            continue;
        };
        if out.last().is_none_or(|g| g.name != name) {
            out.push(Generation {
                name: name.to_owned(),
                ..Generation::default()
            });
        }
        let Some(generation) = out.last_mut() else {
            continue;
        };
        if item == "snapshot" {
            generation.snapshot = true;
        } else if let Some(segment) = item.strip_prefix("wal/")
            && let Some((_, time)) = segment.split_once('-')
            && let Ok(time) = time.parse()
        {
            generation.segments.push((key.clone(), time));
        }
    }
    Ok(out)
}

/// Removes generations older than [`RETENTION`], keeping the two newest complete ones.
async fn prune(store: &dyn ObjectStore, id: Uuid, now: u64) -> Result<(), String> {
    let all = generations(store, id).await?;
    let complete = all.iter().filter(|g| g.snapshot).count();
    let limit = now.saturating_sub(u64::try_from(RETENTION.as_millis()).unwrap_or(u64::MAX));
    let mut keep_complete = complete;
    let mut remove = Vec::new();
    for generation in &all {
        let start: u64 = generation.name.parse().unwrap_or(u64::MAX);
        let newest_two = generation.snapshot && keep_complete <= 2;
        if start < limit && !newest_two {
            remove.push(format!("{}{}/snapshot", prefix(id), generation.name));
            remove.extend(generation.segments.iter().map(|(k, _)| k.clone()));
        }
        if generation.snapshot {
            keep_complete -= 1;
        }
    }
    if !remove.is_empty() {
        store.delete(remove).await?;
    }
    Ok(())
}

/// Removes every backup of a database.
///
/// # Errors
///
/// The store failed.
pub async fn remove_all(store: &dyn ObjectStore, id: Uuid) -> Result<(), String> {
    let keys = store.list(&prefix(id)).await?;
    for chunk in keys.chunks(1000) {
        store.delete(chunk.to_vec()).await?;
    }
    Ok(())
}

/// Writes the database as it was at `at` (Unix ms; the newest state without) to `db` and its WAL
/// file: the newest generation that started before, its snapshot and its segments up to `at`.
/// Returns `false` if there is no backup.
///
/// # Errors
///
/// The store failed or a file could not be written.
pub async fn restore(
    store: &dyn ObjectStore,
    id: Uuid,
    db: &Path,
    at: Option<u64>,
) -> Result<bool, String> {
    let all = generations(store, id).await?;
    let Some(generation) = all.iter().rev().find(|g| {
        g.snapshot && at.is_none_or(|at| g.name.parse::<u64>().is_ok_and(|start| start <= at))
    }) else {
        return Ok(false);
    };
    let [file, wal_file, shm] = crate::engine::files(db);
    // Written next to the database and renamed into place, so a failure leaves no mixed pair.
    let staged = db.with_extension("restore");
    let staged_wal = db.with_extension("restore-wal");
    let result = async {
        if !store
            .get_to_file(
                &format!("{}{}/snapshot", prefix(id), generation.name),
                &staged,
            )
            .await?
        {
            return Err("the snapshot disappeared".to_owned());
        }
        let mut wal = private_file(&staged_wal).await.map_err(|e| e.to_string())?;
        let mut any = false;
        for (index, (key, time)) in generation.segments.iter().enumerate() {
            if at.is_some_and(|at| *time > at) {
                break;
            }
            // Sequence numbers must be contiguous; a gap ends the usable history.
            let sequence = key
                .rsplit('/')
                .next()
                .and_then(|s| s.split_once('-'))
                .and_then(|(n, _)| n.parse::<usize>().ok());
            if sequence != Some(index) {
                break;
            }
            let segment = store.get(key).await?.ok_or("a WAL segment disappeared")?;
            tokio::io::AsyncWriteExt::write_all(&mut wal, &segment)
                .await
                .map_err(|e| e.to_string())?;
            any = true;
        }
        wal.sync_all().await.map_err(|e| e.to_string())?;
        let _ = tokio::fs::remove_file(&shm).await;
        if any {
            tokio::fs::rename(&staged_wal, &wal_file)
                .await
                .map_err(|e| e.to_string())?;
        } else {
            let _ = tokio::fs::remove_file(&wal_file).await;
        }
        tokio::fs::rename(&staged, &file)
            .await
            .map_err(|e| e.to_string())
    }
    .await;
    let _ = tokio::fs::remove_file(&staged).await;
    let _ = tokio::fs::remove_file(&staged_wal).await;
    result?;
    tracing::info!(database = %id, generation = generation.name, "restored from the backup");
    Ok(true)
}

/// Objects in memory (tests and development).
#[derive(Debug, Default)]
pub struct MemoryStore {
    objects: std::sync::Mutex<std::collections::BTreeMap<String, Vec<u8>>>,
}

#[async_trait::async_trait]
impl ObjectStore for MemoryStore {
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), String> {
        self.objects
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key.to_owned(), body);
        Ok(())
    }

    async fn put_file(&self, key: &str, path: &Path) -> Result<(), String> {
        let body = tokio::fs::read(path).await.map_err(|e| e.to_string())?;
        self.put(key, body).await
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self
            .objects
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(key)
            .cloned())
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        Ok(self
            .objects
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }

    async fn delete(&self, keys: Vec<String>) -> Result<(), String> {
        let mut objects = self
            .objects
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for key in keys {
            objects.remove(&key);
        }
        Ok(())
    }
}
