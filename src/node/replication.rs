use crate::types::*;

#[derive(Debug, Clone)]
pub struct ReplicationState {
    pub next_index: Vec<u64>,
    pub match_index: Vec<u64>,
}

impl ReplicationState {
    pub fn new(nodes: &[NodeId], last_log_index: u64) -> Self {
        Self {
            next_index: vec![last_log_index + 1; nodes.len()],
            match_index: vec![0; nodes.len()],
        }
    }

    pub fn get_node_index(&self, node_id: NodeId, all_nodes: &[NodeId]) -> Option<usize> {
        all_nodes.iter().position(|&id| id == node_id)
    }

    pub fn update_match_index(&mut self, node_idx: usize, index: u64) {
        if node_idx < self.match_index.len() {
            self.match_index[node_idx] = index;
            self.next_index[node_idx] = index + 1;
        }
    }

    #[allow(dead_code)]
    pub fn decrement_next_index(&mut self, node_idx: usize) {
        if node_idx < self.next_index.len() && self.next_index[node_idx] > 1 {
            self.next_index[node_idx] -= 1;
        }
    }

    // NEW: get next index for a follower
    pub fn next_index_for(&self, node_idx: usize) -> u64 {
        self.next_index.get(node_idx).copied().unwrap_or(0)
    }

    // NEW: get match index for a follower
    #[allow(dead_code)]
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
    }

    #[test]
    fn test_decrement_next_index() {
        let nodes = vec![1, 2, 3];
        let mut state = ReplicationState::new(&nodes, 10);

        assert_eq!(state.next_index[0], 11);
        state.decrement_next_index(0);
        assert_eq!(state.next_index[0], 10);
    }
}
