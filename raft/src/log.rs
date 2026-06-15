use crate::raft::LogEntry;
use crate::types::*;

#[derive(Debug)]
pub struct Log {
    entries: Vec<LogEntry>,
}

impl Log {
    pub fn new() -> Self {
        Self { entries: Vec::new() }
    }

    pub fn get(&self, index: u64) -> Option<&LogEntry> {
        if index == 0 { return None; }
        self.entries.get(index as usize - 1)
    }

    pub fn last_index(&self) -> u64 {
        self.entries.len() as u64
    }

    pub fn last_term(&self) -> Term {
        self.entries.last().map(|entry| entry.term).unwrap_or(0)
    }

    pub fn append(&mut self, term: Term, command: Vec<u8>) -> u64 {
        let index = self.entries.len() as u64 + 1;
        self.entries.push(LogEntry {
            term,
            command,
            index,
        });
        index
    }

    pub fn contains(&self, index: u64, term: Term) -> bool {
        match self.get(index) {
            Some(entry) => entry.term == term,
            None => index == 0,
        }
    }

    pub fn truncate_from(&mut self, index: u64) {
        self.entries.truncate(index as usize - 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}