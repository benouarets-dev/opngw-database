//! Log positions of a database (opngw ADR-0125): the current generation (the WAL since the last
//! checkpoint) and the commits in it. Bookmarks name such a position; replicas pull the WAL frames
//! after one.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{RwLock, watch};

use crate::backup::{Shipper, WAL_LIMIT};
use crate::wal;

/// A position in a database's history: `<generation>-<sequence>`, each 16 lowercase hex digits,
/// so that a larger string is a later state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Bookmark {
    /// Start of the generation, Unix milliseconds made strictly increasing in the process.
    pub generation: u64,
    /// Committed requests with WAL frames in the generation.
    pub sequence: u64,
}

impl std::fmt::Display for Bookmark {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}-{:016x}", self.generation, self.sequence)
    }
}

impl std::str::FromStr for Bookmark {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let hex = |part: &str| {
            (part.len() == 16
                && part
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
            .then(|| u64::from_str_radix(part, 16).ok())
            .flatten()
        };
        let (generation, sequence) = s.split_once('-').ok_or("not a bookmark")?;
        match (hex(generation), hex(sequence)) {
            (Some(generation), Some(sequence)) => Ok(Self {
                generation,
                sequence,
            }),
            _ => Err("not a bookmark".into()),
        }
    }
}

/// The newest generation started in this process.
static LAST_GENERATION: AtomicU64 = AtomicU64::new(0);

/// A new generation: now in Unix milliseconds, later than every generation before.
pub(crate) fn next_generation() -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    let mut last = LAST_GENERATION.load(Ordering::Relaxed);
    loop {
        let next = now.max(last + 1);
        match LAST_GENERATION.compare_exchange(last, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(current) => last = current,
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct State {
    /// 0 until the first checkpoint succeeded.
    pub generation: u64,
    /// The WAL offset after each commit of the generation.
    pub ends: Vec<u64>,
    /// The last position of the previous generation (the same state as sequence 0 of this one).
    pub previous: Option<Bookmark>,
    /// The WAL frames of the previous generation's last commits (up to
    /// [`crate::replica::MAX_FRAMES`]): replicas a little behind at a checkpoint catch up from
    /// them instead of taking a snapshot.
    pub previous_tail: Option<Tail>,
    pub page_size: usize,
}

/// The last commits of a generation, kept past its checkpoint.
#[derive(Debug, Clone)]
pub(crate) struct Tail {
    /// The position (sequence) where `bytes` start: the number of commits before them.
    pub first: u64,
    /// The offset in `bytes` after each commit.
    pub ends: Vec<usize>,
    pub bytes: Arc<Vec<u8>>,
}

impl State {
    pub fn position(&self) -> Bookmark {
        Bookmark {
            generation: self.generation,
            sequence: self.ends.len() as u64,
        }
    }
}

/// Shared between a database's worker (which writes it) and the replication API.
#[derive(Debug)]
pub(crate) struct Log {
    pub state: Mutex<State>,
    /// The position after every commit.
    pub changed: watch::Sender<Bookmark>,
    /// Held for reading while replicas copy the file or read the WAL; a checkpoint (which writes
    /// the file and empties the WAL) holds it for writing.
    pub files: RwLock<()>,
}

impl Default for Log {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            changed: watch::channel(Bookmark::default()).0,
            files: RwLock::new(()),
        }
    }
}

impl Log {
    pub fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn position(&self) -> Bookmark {
        self.lock().position()
    }

    /// Starts a generation (the WAL was just emptied).
    pub fn start(&self, generation: u64, page_size: usize, tail: Option<Tail>) {
        let position = {
            let mut state = self.lock();
            if state.generation != 0 {
                state.previous = Some(state.position());
            }
            state.previous_tail = tail;
            state.generation = generation;
            state.ends.clear();
            state.page_size = page_size;
            state.position()
        };
        self.changed.send_replace(position);
    }

    /// Records a commit that ends at `end` in the WAL.
    pub fn commit(&self, end: u64) {
        let position = {
            let mut state = self.lock();
            state.ends.push(end);
            state.position()
        };
        self.changed.send_replace(position);
    }
}

/// Follows the WAL in a database's worker thread: starts generations (checkpoints) and records
/// every commit in the [`Log`], shipping both to the backup store when there is one (ADR-0067).
pub(crate) struct Tracker {
    db: PathBuf,
    log: Arc<Log>,
    page_size: usize,
    /// After the last recorded commit.
    position: Option<wal::Position>,
    shipper: Option<Shipper>,
}

impl Tracker {
    pub fn new(db: &Path, log: Arc<Log>, page_size: usize, shipper: Option<Shipper>) -> Self {
        Self {
            db: db.to_path_buf(),
            log,
            page_size,
            position: None,
            shipper,
        }
    }

    fn wal(&self) -> PathBuf {
        crate::engine::files(&self.db)[1].clone()
    }

    /// Checkpoints the WAL into the file (the worker owns the only writing connection) and starts
    /// a new generation; on failure the current one goes on.
    pub fn new_generation(&mut self, checkpoint: impl FnOnce() -> Result<(), String>) {
        let _files = self.log.files.blocking_write();
        let tail = self.tail();
        if let Err(error) = checkpoint() {
            tracing::warn!(db = %self.db.display(), error, "checkpoint failed; keeping the generation");
            return;
        }
        let generation = next_generation();
        self.position = None;
        if let Some(shipper) = &mut self.shipper {
            shipper.generation(generation);
        }
        self.log.start(generation, self.page_size, tail);
    }

    /// The frames of the current generation's last commits, read before its checkpoint.
    fn tail(&self) -> Option<Tail> {
        let ends = self.log.lock().ends.clone();
        let last = *ends.last()?;
        let limit = crate::replica::MAX_FRAMES as u64;
        // Where commit `i` starts in the WAL.
        let start = |i: usize| {
            if i == 0 {
                crate::wal::HEADER as u64
            } else {
                ends[i - 1]
            }
        };
        // The earliest commit from which the rest fits (the last commit in any case).
        let mut first = ends.len() - 1;
        while first > 0 && last - start(first - 1) <= limit {
            first -= 1;
        }
        let begin = start(first);
        let bytes = crate::replica::read_range(&self.wal(), begin, last).ok()?;
        Some(Tail {
            first: first as u64,
            ends: ends[first..]
                .iter()
                .map(|e| usize::try_from(e - begin).unwrap_or(usize::MAX))
                .collect(),
            bytes: Arc::new(bytes),
        })
    }

    /// Records the frames committed since the last call (none after a read); starts a new
    /// generation when the WAL is large.
    pub fn after_commit(&mut self, checkpoint: impl FnOnce() -> Result<(), String>) {
        if self.log.lock().generation == 0
            || self.shipper.as_ref().is_some_and(Shipper::needs_generation)
        {
            return self.new_generation(checkpoint);
        }
        // Only what was written since the last commit is read.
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
        if let Some(shipper) = &mut self.shipper {
            shipper.segment(bytes[..to.offset - begin].to_vec());
        }
        self.position = Some(to);
        self.log.commit(to.offset as u64);
        if to.offset > WAL_LIMIT {
            self.new_generation(checkpoint);
        }
    }
}

/// The file from `offset` to its end.
pub(crate) fn read_from(path: &Path, offset: usize) -> std::io::Result<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path)?;
    file.seek(SeekFrom::Start(offset as u64))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bookmarks_round_trip_and_sort_like_their_strings() {
        let a = Bookmark {
            generation: 0x18f_0000_0000,
            sequence: 9,
        };
        let b = Bookmark {
            generation: 0x18f_0000_0000,
            sequence: 10,
        };
        assert_eq!(a.to_string(), "0000018f00000000-0000000000000009");
        assert_eq!(a.to_string().parse::<Bookmark>(), Ok(a));
        assert!(a < b && a.to_string() < b.to_string());
        for bad in ["", "1-2", "0000018F00000000-0000000000000009", "x"] {
            assert!(bad.parse::<Bookmark>().is_err(), "{bad}");
        }
        let first = next_generation();
        assert!(next_generation() > first);
    }
}
