use crate::types::*;

#[derive(Debug, Clone)]
pub struct VoteState {
    pub votes_received: u64,
    pub nodes: Vec<NodeId>,
}

impl VoteState {
    pub fn new(nodes: Vec<NodeId>) -> Self {
        Self {
            votes_received: 1,  // vote for self
            nodes,
        }
    }

    pub fn record_vote(&mut self) {
        self.votes_received += 1;
    }

    pub fn is_winner(&self) -> bool {
        let majority = (self.nodes.len() as u64 / 2) + 1;
        self.votes_received >= majority
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_vote_state_majority() {
        let nodes = vec![1, 2, 3];
        let mut state = VoteState::new(nodes);
        
        // Start with 1 vote (self)
        assert_eq!(state.votes_received, 1);
        assert!(!state.is_winner());  // 1 < 2, not majority

        // Receive vote from follower 1: now have 2 votes
        state.record_vote();
        assert_eq!(state.votes_received, 2);
        assert!(state.is_winner());  // 2 >= 2, majority! Changed from false to true
    }

    #[test]
    fn test_vote_state_even_cluster() {
        let nodes = vec![1, 2, 3, 4];
        let mut state = VoteState::new(nodes);
        
        // majority in 4-node = (4/2)+1 = 3 votes
        assert!(!state.is_winner());  // 1 < 3
        
        state.record_vote();  // 2 votes
        assert!(!state.is_winner());  // 2 < 3
        
        state.record_vote();  // 3 votes
        assert!(state.is_winner());  // 3 >= 3, majority!
    }
}