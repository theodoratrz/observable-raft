use crate::raft::LogEntry;
use crate::storage::{LogFile, SyncObserver};
use crate::types::*;
use std::io;
use std::path::Path;

/// The Raft log: an in-memory copy of every entry, optionally backed by an
/// fsync'd [`LogFile`]. With a file attached, every append and truncation is
/// on disk before the method returns.
///
/// Storage errors panic. A node that cannot make its log durable must not
/// keep acknowledging entries, and crashing is the safe way to stop it
/// (etcd/raft and TiKV take the same approach).
#[derive(Debug)]
pub struct Log {
    entries: Vec<LogEntry>,
    file: Option<LogFile>,
}

impl Log {
    /// An in-memory log that is lost on restart. Used by unit tests and by
    /// the local demo when no data directory is configured.
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            file: None,
        }
    }

    /// Opens the log stored in `dir`, loading every intact entry.
    pub fn open(dir: &Path) -> io::Result<Self> {
        let (file, stored) = LogFile::open(dir)?;
        let entries = stored
            .into_iter()
            .enumerate()
            .map(|(i, (term, command))| LogEntry {
                term,
                command,
                index: i as u64 + 1,
            })
            .collect();
        Ok(Self {
            entries,
            file: Some(file),
        })
    }

    /// Reports the duration of every later fsync of the log file.
    pub fn set_sync_observer(&mut self, observer: SyncObserver) {
        if let Some(file) = &mut self.file {
            file.set_sync_observer(observer);
        }
    }

    pub fn get(&self, index: u64) -> Option<&LogEntry> {
        if index == 0 {
            return None;
        }
        self.entries.get(index as usize - 1)
    }

    pub fn term_at(&self, index: u64) -> Option<Term> {
        self.get(index).map(|e| e.term)
    }

    pub fn last_index(&self) -> u64 {
        self.entries.len() as u64
    }

    pub fn last_term(&self) -> Term {
        self.entries.last().map(|entry| entry.term).unwrap_or(0)
    }

    #[cfg(test)]
    pub fn append(&mut self, term: Term, command: Vec<u8>) -> u64 {
        self.append_batch(vec![(term, command)])
    }

    /// Appends entries with a single fsync. Returns the new last index.
    pub fn append_batch(&mut self, batch: Vec<(Term, Vec<u8>)>) -> u64 {
        if let Some(file) = &mut self.file {
            let refs: Vec<(u64, &[u8])> = batch.iter().map(|(t, c)| (*t, c.as_slice())).collect();
            file.append(&refs)
                .expect("failed to persist Raft log entries; stopping rather than acknowledging non-durable state");
        }
        for (term, command) in batch {
            let index = self.entries.len() as u64 + 1;
            self.entries.push(LogEntry {
                term,
                command,
                index,
            });
        }
        self.last_index()
    }

    pub fn contains(&self, index: u64, term: Term) -> bool {
        match self.get(index) {
            Some(entry) => entry.term == term,
            None => index == 0,
        }
    }

    /// Removes entry `index` and everything after it.
    pub fn truncate_from(&mut self, index: u64) {
        if let Some(file) = &mut self.file {
            file.truncate_from(index)
                .expect("failed to truncate the persisted Raft log");
        }
        self.entries.truncate(index.saturating_sub(1) as usize);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::test_util::TempDir;

    #[test]
    fn test_log_append_and_get() {
        let mut log = Log::new();
        let index1 = log.append(1, b"command1".to_vec());
        let index2 = log.append(1, b"command2".to_vec());

        assert_eq!(index1, 1);
        assert_eq!(index2, 2);

        let entry1 = log.get(index1).unwrap();
        assert_eq!(entry1.term, 1);
        assert_eq!(entry1.command, b"command1");
        assert_eq!(entry1.index, index1);

        let entry2 = log.get(index2).unwrap();
        assert_eq!(entry2.term, 1);
        assert_eq!(entry2.command, b"command2");
        assert_eq!(entry2.index, index2);
    }

    #[test]
    fn test_log_truncate() {
        let mut log = Log::new();
        log.append(1, b"command1".to_vec());
        log.append(1, b"command2".to_vec());
        log.append(1, b"command3".to_vec());

        log.truncate_from(3);
        assert!(log.get(3).is_none());
        assert!(log.get(4).is_none());
    }

    #[test]
    fn test_contains() {
        let mut log = Log::new();
        log.append(1, b"cmd".to_vec());
        log.append(2, b"cmd".to_vec());

        assert!(log.contains(0, 0));
        assert!(log.contains(1, 1));
        assert!(!log.contains(1, 2));
        assert!(!log.contains(99, 1));
    }

    #[test]
    fn test_last_index_and_term() {
        let mut log = Log::new();
        assert_eq!(log.last_index(), 0);
        assert_eq!(log.last_term(), 0);

        log.append(3, b"cmd".to_vec());
        assert_eq!(log.last_index(), 1);
        assert_eq!(log.last_term(), 3);
    }

    #[test]
    fn persisted_log_survives_reopen_with_indices() {
        let dir = TempDir::new("log-reopen");
        {
            let mut log = Log::open(dir.path()).unwrap();
            log.append_batch(vec![(1, b"a".to_vec()), (1, b"b".to_vec())]);
            log.append(2, b"c".to_vec());
            log.truncate_from(3);
            log.append(3, b"d".to_vec());
        }
        let log = Log::open(dir.path()).unwrap();
        assert_eq!(log.last_index(), 3);
        assert_eq!(log.last_term(), 3);
        assert_eq!(log.get(3).unwrap().index, 3);
        assert_eq!(log.get(3).unwrap().command, b"d");
        assert_eq!(log.term_at(1), Some(1));
    }
}
