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

    pub fn decrement_next_index(&mut self, node_idx: usize) {
        if node_idx < self.next_index.len() && self.next_index[node_idx] > 1 {
            self.next_index[node_idx] -= 1;
        }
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
}