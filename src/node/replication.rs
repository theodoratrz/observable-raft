use crate::types::*;
use std::time::{Duration, Instant};

/// Leader-side bookkeeping per node (indexed by position in the node list;
/// the leader's own slot is unused).
#[derive(Debug, Clone)]
pub struct ReplicationState {
    pub next_index: Vec<u64>,
    pub match_index: Vec<u64>,
    /// When each follower last answered an AppendEntries of this term,
    /// accepted or not (check-quorum). Starts at the election, so a new
    /// leader gets one full window before it can step down.
    pub last_heard: Vec<Instant>,
}

impl ReplicationState {
    pub fn new(nodes: &[NodeId], last_log_index: u64) -> Self {
        Self {
            next_index: vec![last_log_index + 1; nodes.len()],
            match_index: vec![0; nodes.len()],
            last_heard: vec![Instant::now(); nodes.len()],
        }
    }

    pub fn get_node_index(&self, node_id: NodeId, all_nodes: &[NodeId]) -> Option<usize> {
        all_nodes.iter().position(|&id| id == node_id)
    }

    /// The follower confirmed it holds everything up to `index`. Never moves
    /// match_index backwards (a delayed response can carry an older index).
    pub fn update_match_index(&mut self, node_idx: usize, index: u64) {
        if node_idx < self.match_index.len() {
            self.match_index[node_idx] = self.match_index[node_idx].max(index);
            self.next_index[node_idx] = index + 1;
        }
    }

    /// The follower rejected AppendEntries at next_index - 1. Step back, using
    /// the follower's reported last index to skip straight to its log end.
    pub fn decrement_next_index(&mut self, node_idx: usize, follower_last_index: Option<u64>) {
        if node_idx >= self.next_index.len() {
            return;
        }
        let current = self.next_index[node_idx];
        let mut next = current.saturating_sub(1);
        if let Some(last) = follower_last_index {
            next = next.min(last + 1);
        }
        // Deliberately not floored at match_index + 1: if a follower lost its
        // disk, its log really is shorter than match_index, and the leader
        // must be able to walk back to it.
        self.next_index[node_idx] = next.max(1);
    }

    pub fn heard_from(&mut self, node_idx: usize) {
        if let Some(t) = self.last_heard.get_mut(node_idx) {
            *t = Instant::now();
        }
    }

    pub fn heard_within(&self, node_idx: usize, window: Duration) -> bool {
        self.last_heard
            .get(node_idx)
            .is_some_and(|t| t.elapsed() < window)
    }

    pub fn next_index_for(&self, node_idx: usize) -> u64 {
        self.next_index.get(node_idx).copied().unwrap_or(0)
    }

    pub fn match_index_for(&self, node_idx: usize) -> u64 {
        self.match_index.get(node_idx).copied().unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_replication_state_init() {
        let nodes = vec![1, 2, 3];
        let state = ReplicationState::new(&nodes, 5);

        assert_eq!(state.next_index.len(), 3);
        assert_eq!(state.match_index.len(), 3);
        assert_eq!(state.next_index[0], 6);
        assert_eq!(state.match_index[0], 0);
    }

    #[test]
    fn test_update_match_index() {
        let nodes = vec![1, 2, 3];
        let mut state = ReplicationState::new(&nodes, 0);

        state.update_match_index(0, 5);
        assert_eq!(state.match_index[0], 5);
        assert_eq!(state.next_index[0], 6);

        // A stale response must not move match_index backwards.
        state.update_match_index(0, 3);
        assert_eq!(state.match_index[0], 5);
        assert_eq!(state.next_index[0], 4);
    }

    #[test]
    fn test_decrement_next_index() {
        let nodes = vec![1, 2, 3];
        let mut state = ReplicationState::new(&nodes, 10);

        assert_eq!(state.next_index[0], 11);
        state.decrement_next_index(0, None);
        assert_eq!(state.next_index[0], 10);
    }

    #[test]
    fn decrement_jumps_to_follower_log_end() {
        let mut state = ReplicationState::new(&[1, 2, 3], 1000);
        state.decrement_next_index(1, Some(3));
        assert_eq!(state.next_index[1], 4);
    }

    #[test]
    fn decrement_never_goes_below_one() {
        let mut fresh = ReplicationState::new(&[1, 2, 3], 0);
        fresh.decrement_next_index(2, Some(0));
        assert_eq!(fresh.next_index[2], 1);
    }
}
