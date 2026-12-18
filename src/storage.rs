//! Durable storage for the state Raft requires to survive a restart
//! (Raft paper, Figure 2, "persistent state on all servers"): `currentTerm`,
//! `votedFor` and the log.
//!
//! Every write is fsync'd before the call returns, and callers make the
//! write before replying to any RPC, so a node never acknowledges a vote or
//! an entry that it could forget after a crash.
//!
//! Layout inside the data directory:
//!
//! - `meta`: `[u64 term][u8 has_vote][u64 voted_for][u32 checksum]`, all
//!   little-endian. Replaced atomically: write `meta.tmp`, fsync it, rename
//!   it over `meta`, fsync the directory.
//! - `log`: append-only records `[u32 len][u32 checksum][u64 term][command]`,
//!   where `len` counts the term and command bytes. A record cut short by a
//!   crash in the middle of a write fails its length or checksum check on
//!   open and is truncated away (it was never fsync'd, so never acknowledged).
//!
//! Checksums are 32-bit FNV-1a: enough to detect a torn write, and it avoids
//! pulling in a CRC crate for one function.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

const META_FILE: &str = "meta";
const META_TMP_FILE: &str = "meta.tmp";
const LOG_FILE: &str = "log";
const META_LEN: usize = 8 + 1 + 8 + 4;
const RECORD_HEADER_LEN: u64 = 8;

pub fn fnv1a(data: &[u8]) -> u32 {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in data {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Receives the duration of every fsync call made after it is attached:
/// `(op, call, duration)` where `op` is `meta`, `append` or `truncate` and
/// `call` is `sync_data`, `sync_all` or `dir_sync_all`. Only the sync call
/// itself is timed, not the write before it.
#[derive(Clone)]
pub struct SyncObserver(Arc<dyn Fn(&'static str, &'static str, Duration) + Send + Sync>);

impl SyncObserver {
    pub fn new(f: impl Fn(&'static str, &'static str, Duration) + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }
}

impl std::fmt::Debug for SyncObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SyncObserver")
    }
}

/// Runs one sync call, reporting its duration to `observer` (if any).
fn timed(
    observer: &Option<SyncObserver>,
    op: &'static str,
    call: &'static str,
    sync: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let start = Instant::now();
    let result = sync();
    if let Some(o) = observer {
        (o.0)(op, call, start.elapsed());
    }
    result
}

/// `currentTerm` and `votedFor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HardState {
    pub term: u64,
    pub voted_for: Option<u64>,
}

impl HardState {
    fn encode(&self) -> [u8; META_LEN] {
        let mut buf = [0u8; META_LEN];
        buf[0..8].copy_from_slice(&self.term.to_le_bytes());
        buf[8] = u8::from(self.voted_for.is_some());
        buf[9..17].copy_from_slice(&self.voted_for.unwrap_or(0).to_le_bytes());
        let sum = fnv1a(&buf[0..17]);
        buf[17..21].copy_from_slice(&sum.to_le_bytes());
        buf
    }

    fn decode(buf: &[u8]) -> io::Result<Self> {
        if buf.len() != META_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("meta file is {} bytes, expected {META_LEN}", buf.len()),
            ));
        }
        let stored = u32::from_le_bytes(buf[17..21].try_into().unwrap());
        if stored != fnv1a(&buf[0..17]) {
            // `meta` is only ever replaced by an atomic rename, so a bad
            // checksum means the disk is lying. Refuse to start rather than
            // guess a term or vote.
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "meta file checksum mismatch",
            ));
        }
        let term = u64::from_le_bytes(buf[0..8].try_into().unwrap());
        let voted_for = match buf[8] {
            0 => None,
            _ => Some(u64::from_le_bytes(buf[9..17].try_into().unwrap())),
        };
        Ok(Self { term, voted_for })
    }
}

/// Atomically replaced file holding the [`HardState`].
#[derive(Debug)]
pub struct MetaFile {
    dir: PathBuf,
    observer: Option<SyncObserver>,
}

impl MetaFile {
    pub fn open(dir: &Path) -> io::Result<(Self, HardState)> {
        fs::create_dir_all(dir)?;
        let path = dir.join(META_FILE);
        let state = match fs::read(&path) {
            Ok(buf) => HardState::decode(&buf)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => HardState::default(),
            Err(e) => return Err(e),
        };
        Ok((
            Self {
                dir: dir.to_path_buf(),
                observer: None,
            },
            state,
        ))
    }

    pub fn set_sync_observer(&mut self, observer: SyncObserver) {
        self.observer = Some(observer);
    }

    pub fn save(&self, state: HardState) -> io::Result<()> {
        let tmp = self.dir.join(META_TMP_FILE);
        {
            let mut f = File::create(&tmp)?;
            f.write_all(&state.encode())?;
            timed(&self.observer, "meta", "sync_all", || f.sync_all())?;
        }
        fs::rename(&tmp, self.dir.join(META_FILE))?;
        timed(&self.observer, "meta", "dir_sync_all", || {
            sync_dir(&self.dir)
        })
    }
}

/// Entries as stored on disk: `(term, command)`, in index order.
pub type StoredEntries = Vec<(u64, Vec<u8>)>;

/// Append-only log file. Entry `i` (1-based) is the `i`th record.
#[derive(Debug)]
pub struct LogFile {
    file: File,
    /// Byte offset of the start of each record; `offsets[i - 1]` is entry `i`.
    offsets: Vec<u64>,
    end: u64,
    observer: Option<SyncObserver>,
}

impl LogFile {
    /// Opens (or creates) the log and returns every intact entry as
    /// `(term, command)`. A torn record at the tail is truncated away.
    /// The syncs made here run before any observer is attached, so they
    /// are not timed.
    pub fn open(dir: &Path) -> io::Result<(Self, StoredEntries)> {
        fs::create_dir_all(dir)?;
        let path = dir.join(LOG_FILE);
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;

        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;

        let mut entries = Vec::new();
        let mut offsets = Vec::new();
        let mut pos: usize = 0;
        while let Some((term, command, next)) = parse_record(&bytes, pos) {
            offsets.push(pos as u64);
            entries.push((term, command));
            pos = next;
        }

        if pos != bytes.len() {
            tracing::warn!(
                discarded_bytes = bytes.len() - pos,
                kept_entries = entries.len(),
                "Truncating torn record at the end of the Raft log"
            );
            file.set_len(pos as u64)?;
            file.sync_all()?;
        }
        sync_dir(dir)?;

        Ok((
            Self {
                file,
                offsets,
                end: pos as u64,
                observer: None,
            },
            entries,
        ))
    }

    pub fn set_sync_observer(&mut self, observer: SyncObserver) {
        self.observer = Some(observer);
    }

    /// Appends entries and fsyncs once for the whole batch.
    pub fn append(&mut self, entries: &[(u64, &[u8])]) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::new();
        let mut new_offsets = Vec::with_capacity(entries.len());
        for (term, command) in entries {
            new_offsets.push(self.end + buf.len() as u64);
            let mut body = Vec::with_capacity(8 + command.len());
            body.extend_from_slice(&term.to_le_bytes());
            body.extend_from_slice(command);
            let len = u32::try_from(body.len())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "log entry too large"))?;
            buf.extend_from_slice(&len.to_le_bytes());
            buf.extend_from_slice(&fnv1a(&body).to_le_bytes());
            buf.extend_from_slice(&body);
        }
        self.file.seek(SeekFrom::Start(self.end))?;
        self.file.write_all(&buf)?;
        let file = &self.file;
        timed(&self.observer, "append", "sync_data", || file.sync_data())?;
        self.end += buf.len() as u64;
        self.offsets.extend(new_offsets);
        Ok(())
    }

    /// Removes entry `index` (1-based) and everything after it.
    pub fn truncate_from(&mut self, index: u64) -> io::Result<()> {
        let keep = index.saturating_sub(1) as usize;
        if keep >= self.offsets.len() {
            return Ok(());
        }
        let new_end = self.offsets[keep];
        self.file.set_len(new_end)?;
        let file = &self.file;
        timed(&self.observer, "truncate", "sync_all", || file.sync_all())?;
        self.offsets.truncate(keep);
        self.end = new_end;
        Ok(())
    }
}

/// Parses the record starting at `pos`. Returns `None` if it is incomplete
/// or its checksum does not match (a torn write).
fn parse_record(bytes: &[u8], pos: usize) -> Option<(u64, Vec<u8>, usize)> {
    let header_end = pos.checked_add(RECORD_HEADER_LEN as usize)?;
    let header = bytes.get(pos..header_end)?;
    let len = u32::from_le_bytes(header[0..4].try_into().ok()?) as usize;
    let sum = u32::from_le_bytes(header[4..8].try_into().ok()?);
    if len < 8 {
        return None;
    }
    let body = bytes.get(header_end..header_end.checked_add(len)?)?;
    if fnv1a(body) != sum {
        return None;
    }
    let term = u64::from_le_bytes(body[0..8].try_into().ok()?);
    Some((term, body[8..].to_vec(), header_end + len))
}

#[cfg(test)]
pub mod test_util {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    /// A fresh, empty directory under the system temp dir. Removed on drop.
    pub struct TempDir(pub PathBuf);

    impl TempDir {
        pub fn new(tag: &str) -> Self {
            let n = COUNTER.fetch_add(1, Ordering::SeqCst);
            let path = std::env::temp_dir().join(format!(
                "raft-test-{tag}-{}-{n}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        pub fn path(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_util::TempDir;
    use super::*;

    #[test]
    fn observer_sees_each_sync_call_once() {
        use std::sync::Mutex;
        let dir = TempDir::new("observer");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let observer = {
            let seen = seen.clone();
            SyncObserver::new(move |op, call, _| seen.lock().unwrap().push((op, call)))
        };
        let (mut meta, _) = MetaFile::open(dir.path()).unwrap();
        let (mut log, _) = LogFile::open(dir.path()).unwrap();
        meta.set_sync_observer(observer.clone());
        log.set_sync_observer(observer);

        meta.save(HardState {
            term: 1,
            voted_for: Some(2),
        })
        .unwrap();
        log.append(&[(1, b"a".as_slice()), (1, b"b".as_slice())])
            .unwrap();
        log.truncate_from(2).unwrap();
        log.truncate_from(5).unwrap(); // nothing to remove: no sync

        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                ("meta", "sync_all"),
                ("meta", "dir_sync_all"),
                ("append", "sync_data"), // one per batch, not per entry
                ("truncate", "sync_all"),
            ]
        );
    }

    #[test]
    fn meta_round_trips_across_reopen() {
        let dir = TempDir::new("meta");
        let (meta, initial) = MetaFile::open(dir.path()).unwrap();
        assert_eq!(initial, HardState::default());

        let state = HardState {
            term: 7,
            voted_for: Some(3),
        };
        meta.save(state).unwrap();
        drop(meta);

        let (_, reopened) = MetaFile::open(dir.path()).unwrap();
        assert_eq!(reopened, state);
    }

    #[test]
    fn meta_distinguishes_no_vote_from_vote_for_zero() {
        let dir = TempDir::new("meta-zero");
        let (meta, _) = MetaFile::open(dir.path()).unwrap();
        meta.save(HardState {
            term: 2,
            voted_for: Some(0),
        })
        .unwrap();
        let (_, s) = MetaFile::open(dir.path()).unwrap();
        assert_eq!(s.voted_for, Some(0));
    }

    #[test]
    fn corrupt_meta_is_refused() {
        let dir = TempDir::new("meta-corrupt");
        let (meta, _) = MetaFile::open(dir.path()).unwrap();
        meta.save(HardState {
            term: 4,
            voted_for: None,
        })
        .unwrap();
        let path = dir.path().join(META_FILE);
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 0xff;
        fs::write(&path, bytes).unwrap();
        assert!(MetaFile::open(dir.path()).is_err());
    }

    #[test]
    fn log_round_trips_and_truncates_across_reopen() {
        let dir = TempDir::new("log");
        let (mut log, entries) = LogFile::open(dir.path()).unwrap();
        assert!(entries.is_empty());

        log.append(&[(1, b"a"), (1, b"bb"), (2, b"")]).unwrap();
        log.append(&[(2, b"dddd")]).unwrap();
        log.truncate_from(3).unwrap();
        log.append(&[(3, b"e")]).unwrap();
        drop(log);

        let (_, entries) = LogFile::open(dir.path()).unwrap();
        assert_eq!(
            entries,
            vec![(1, b"a".to_vec()), (1, b"bb".to_vec()), (3, b"e".to_vec())]
        );
    }

    #[test]
    fn torn_tail_record_is_discarded() {
        let dir = TempDir::new("log-torn");
        let (mut log, _) = LogFile::open(dir.path()).unwrap();
        log.append(&[(1, b"kept"), (1, b"torn-record")]).unwrap();
        drop(log);

        // Simulate a crash part-way through writing the second record.
        let path = dir.path().join(LOG_FILE);
        let len = fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(len - 3)
            .unwrap();

        let (mut log, entries) = LogFile::open(dir.path()).unwrap();
        assert_eq!(entries, vec![(1, b"kept".to_vec())]);

        // The file is usable afterwards: new appends land after the good record.
        log.append(&[(2, b"next")]).unwrap();
        drop(log);
        let (_, entries) = LogFile::open(dir.path()).unwrap();
        assert_eq!(entries, vec![(1, b"kept".to_vec()), (2, b"next".to_vec())]);
    }

    #[test]
    fn corrupted_record_body_is_discarded() {
        let dir = TempDir::new("log-bitflip");
        let (mut log, _) = LogFile::open(dir.path()).unwrap();
        log.append(&[(1, b"good"), (1, b"flipped")]).unwrap();
        drop(log);

        let path = dir.path().join(LOG_FILE);
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        fs::write(&path, bytes).unwrap();

        let (_, entries) = LogFile::open(dir.path()).unwrap();
        assert_eq!(entries, vec![(1, b"good".to_vec())]);
    }
}
