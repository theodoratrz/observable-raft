use crate::types::*;
use std::collections::HashSet;

/// Votes collected by a candidate in one term.
///
/// Votes are tracked per voter, not as a bare counter: the candidate re-sends
/// RequestVote every tick, and a voter that already voted for it grants again
/// (Raft allows that). Counting those repeats would let a candidate in a
/// 5-node cluster "win" with two real votes.
#[derive(Debug, Clone)]
pub struct VoteState {
    voters: HashSet<NodeId>,
    pub nodes: Vec<NodeId>,
}

impl VoteState {
    pub fn new(self_id: NodeId, nodes: Vec<NodeId>) -> Self {
        let mut voters = HashSet::new();
        voters.insert(self_id);
        Self { voters, nodes }
    }

    pub fn record_vote(&mut self, voter: NodeId) {
        if self.nodes.contains(&voter) {
            self.voters.insert(voter);
        }
    }

    pub fn votes_received(&self) -> u64 {
        self.voters.len() as u64
    }

    pub fn is_winner(&self) -> bool {
        let majority = (self.nodes.len() as u64 / 2) + 1;
        self.votes_received() >= majority
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_vote_state_majority() {
        let mut state = VoteState::new(1, vec![1, 2, 3]);
        assert_eq!(state.votes_received(), 1);
        assert!(!state.is_winner());

        state.record_vote(2);
        assert_eq!(state.votes_received(), 2);
        assert!(state.is_winner());
    }

    #[test]
    fn test_vote_state_even_cluster() {
        let mut state = VoteState::new(1, vec![1, 2, 3, 4]);
        assert!(!state.is_winner());
        state.record_vote(2);
        assert!(!state.is_winner());
        state.record_vote(3);
        assert!(state.is_winner());
    }

    #[test]
    fn repeated_votes_from_one_voter_count_once() {
        let mut state = VoteState::new(1, vec![1, 2, 3, 4, 5]);
        state.record_vote(2);
        state.record_vote(2);
        state.record_vote(2);
        assert_eq!(state.votes_received(), 2);
        assert!(!state.is_winner());
    }

    #[test]
    fn votes_from_unknown_nodes_are_ignored() {
        let mut state = VoteState::new(1, vec![1, 2, 3]);
        state.record_vote(99);
        assert!(!state.is_winner());
    }
}
