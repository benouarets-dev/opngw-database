//! Reading SQLite's write-ahead log: where the last committed frame ends, verified by the WAL's
//! salts and cumulative checksums (<https://sqlite.org/fileformat2.html#walformat>). Bytes past it
//! (frames of a rolled-back transaction, a torn write) are never shipped.

/// Size of the WAL header.
pub const HEADER: usize = 32;
/// Size of a frame header.
const FRAME_HEADER: usize = 24;

/// Where reading continues: the checksum and salts after the last committed frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    /// Byte offset in the WAL file.
    pub offset: usize,
    big_endian: bool,
    page_size: usize,
    salt: (u32, u32),
    checksum: (u32, u32),
}

fn be(bytes: &[u8], at: usize) -> u32 {
    u32::from_be_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
}

/// SQLite's checksum over `data` (a multiple of 8 bytes), continuing from `(s1, s2)`.
fn checksum(data: &[u8], big_endian: bool, (mut s1, mut s2): (u32, u32)) -> (u32, u32) {
    for pair in data.as_chunks::<8>().0 {
        let word = |b: &[u8]| {
            let b = [b[0], b[1], b[2], b[3]];
            if big_endian {
                u32::from_be_bytes(b)
            } else {
                u32::from_le_bytes(b)
            }
        };
        s1 = s1.wrapping_add(word(&pair[..4])).wrapping_add(s2);
        s2 = s2.wrapping_add(word(&pair[4..])).wrapping_add(s1);
    }
    (s1, s2)
}

/// The position after the WAL header at the start of `wal`, if the header is valid.
#[must_use]
pub fn start(wal: &[u8]) -> Option<Position> {
    if wal.len() < HEADER {
        return None;
    }
    let big_endian = match be(wal, 0) {
        0x377f_0682 => false,
        0x377f_0683 => true,
        _ => return None,
    };
    let page_size = match be(wal, 8) {
        1 => 65_536,
        n => usize::try_from(n).ok()?,
    };
    if !page_size.is_power_of_two() || !(512..=65_536).contains(&page_size) {
        return None;
    }
    let sum = checksum(&wal[..24], big_endian, (0, 0));
    if sum != (be(wal, 24), be(wal, 28)) {
        return None;
    }
    Some(Position {
        offset: HEADER,
        big_endian,
        page_size,
        salt: (be(wal, 16), be(wal, 20)),
        checksum: sum,
    })
}

/// The position after the last committed frame in `tail`, which holds the WAL from
/// `from.offset` on; `None` if no further frame is committed.
#[must_use]
pub fn advance(from: &Position, tail: &[u8]) -> Option<Position> {
    let frame = FRAME_HEADER + from.page_size;
    let mut at = 0;
    let mut running = from.checksum;
    let mut committed = None;
    while at + frame <= tail.len() {
        let header = &tail[at..at + FRAME_HEADER];
        if (be(header, 8), be(header, 12)) != from.salt {
            break;
        }
        let sum = checksum(&header[..8], from.big_endian, running);
        let sum = checksum(&tail[at + FRAME_HEADER..at + frame], from.big_endian, sum);
        if sum != (be(header, 16), be(header, 20)) {
            break;
        }
        running = sum;
        at += frame;
        if be(header, 4) != 0 {
            committed = Some(Position {
                offset: from.offset + at,
                checksum: running,
                ..*from
            });
        }
    }
    committed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn real_wal_files_are_read_to_the_last_commit() {
        let dir = std::env::temp_dir().join(format!("opngw-wal-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.db");
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        connection
            .pragma_update(None, "wal_autocheckpoint", 0)
            .unwrap();
        connection
            .execute_batch("CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('a');")
            .unwrap();
        let wal = std::fs::read(dir.join("t.db-wal")).unwrap();
        let header = start(&wal).unwrap();
        let first = advance(&header, &wal[HEADER..]).unwrap();
        assert_eq!(first.offset, wal.len());
        connection
            .execute("INSERT INTO t VALUES (?1)", ["b".repeat(10_000)])
            .unwrap();
        let wal = std::fs::read(dir.join("t.db-wal")).unwrap();
        let second = advance(&first, &wal[first.offset..]).unwrap();
        assert_eq!(second.offset, wal.len());
        // A torn last frame is not shipped.
        let torn = &wal[first.offset..wal.len() - 1];
        assert!(advance(&first, torn).is_none_or(|p| p.offset < second.offset));
        // Garbage is not a frame.
        assert!(advance(&second, &vec![7u8; 5000]).is_none());
        assert!(start(&[0u8; 32]).is_none());
        let _ = std::fs::remove_dir_all(dir);
    }
}
