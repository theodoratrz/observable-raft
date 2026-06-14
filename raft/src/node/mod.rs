pub mod election;
pub mod replication;

use std::time::{Duration, Instant};

use crate::{rpc::{AppendEntries, AppendEntriesResponse, RequestVote, RequestVoteResponse}, types::*};
use crate::log::{Log, LogEntry};
use election::VoteState;
use replication::ReplicationState;

#[derive(Debug)]
pub struct Node {
    id: NodeId,
    current_term: Term,
    role: Role,
    voted_for: Option<NodeId>,
    commit_index: u64,
    last_heartbeat: Instant,
    election_timeout: Duration,
    log: Log,
    vote_state: Option<VoteState>,
    nodes: Vec<NodeId>,
    replication_state: Option<ReplicationState>,
}

impl Node {
    pub fn new(id: NodeId, nodes: Vec<NodeId>) -> Self {
        Self {
            id,
            current_term: 0,
            role: Role::Follower,
            voted_for: None,
            commit_index: 0,
            last_heartbeat: Instant::now(),
            election_timeout: Duration::from_millis(300),
            log: Log::new(),
            vote_state: None,
            nodes,
            replication_state: None,
        }
    }

    pub fn new_with_timeout(id: NodeId, nodes: Vec<NodeId>, election_timeout: Duration) -> Self {
        Self {
            id,
            current_term: 0,
            role: Role::Follower,
            voted_for: None,
            commit_index: 0,
            last_heartbeat: Instant::now(),
            election_timeout,
            log: Log::new(),
            vote_state: None,
            nodes,
            replication_state: None,
        }
    }

    // Getters
    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn current_term(&self) -> Term {
        self.current_term
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn last_log_index(&self) -> u64 {
        self.log.last_index()
    }

    pub fn last_log_term(&self) -> Term {
        self.log.last_term()
    }

    // Role transitions
    pub fn become_candidate(&mut self) {
        self.current_term += 1;
        self.role = Role::Candidate;
        self.voted_for = Some(self.id);
        self.vote_state = Some(VoteState::new(self.nodes.clone()));
    }

    pub fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.reset_election_timeout();
        self.vote_state = None;
        self.replication_state = Some(ReplicationState::new(&self.nodes, self.log.last_index()));
    }

    pub fn become_follower(&mut self, term: Term) {
        self.role = Role::Follower;
        self.current_term = term;
        self.voted_for = None;
        self.vote_state = None;
        self.replication_state = None;
    }

    // State checks
    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    pub fn election_timeout_expired(&self) -> bool {
        self.last_heartbeat.elapsed() >= self.election_timeout
    }

    pub fn reset_election_timeout(&mut self) {
        self.last_heartbeat = Instant::now();
    }

    // Main tick loop
    pub fn tick(&mut self) {
        match self.role {
            Role::Leader => {
                println!("Node {} (Leader) sending heartbeats", self.id);
            }
            Role::Follower | Role::Candidate => {
                if self.election_timeout_expired() {
                    self.become_candidate();
                }
            }
        }
    }

    // RPC Handlers
    pub fn handle_request_vote(&mut self, req: &RequestVote) -> RequestVoteResponse {
        if req.term < self.current_term {
            return RequestVoteResponse {
                term: self.current_term,
                vote_granted: false,
            };
        }

        if req.term > self.current_term {
            self.become_follower(req.term);
        }

        let can_vote = self.voted_for.is_none() || self.voted_for == Some(req.candidate_id);

        let log_ok = req.last_log_term > self.last_log_term()
            || (req.last_log_term == self.last_log_term()
                && req.last_log_index >= self.last_log_index());

        if can_vote && log_ok {
            self.voted_for = Some(req.candidate_id);
            self.reset_election_timeout();
            RequestVoteResponse {
                term: self.current_term,
                vote_granted: true,
            }
        } else {
            RequestVoteResponse {
                term: self.current_term,
                vote_granted: false,
            }
        }
    }

    pub fn handle_append_entries(&mut self, req: &AppendEntries) -> AppendEntriesResponse {
        if req.term < self.current_term {
            return AppendEntriesResponse {
                term: self.current_term,
                success: false,
            };
        }

        if req.term > self.current_term {
            self.become_follower(req.term);
        }

        if !self.log.contains(req.prev_log_index, req.prev_log_term) {
            return AppendEntriesResponse {
                term: self.current_term,
                success: false,
            };
        }

        if req.entries.len() > 0 {
            let first_new_index = req.prev_log_index + 1;

            if let Some(existing) = self.log.get(first_new_index) {
                if existing.term() != req.entries[0].term() {
                    self.log.truncate_from(first_new_index);
                }
            }

            for entry in &req.entries {
                self.log.append(entry.term(), entry.command().to_vec());
            }
        }

        if req.leader_commit > self.commit_index {
            self.commit_index = std::cmp::min(req.leader_commit, self.log.last_index());
        }

        self.reset_election_timeout();

        AppendEntriesResponse {
            term: self.current_term,
            success: true,
        }
    }

    pub fn record_vote(&mut self) {
        if let Some(vote_state) = &mut self.vote_state {
            vote_state.record_vote();
            if vote_state.is_winner() {
                self.become_leader();
            }
        }
    }

    // Build AppendEntries for a specific follower
    pub fn build_append_entries_for(&self, follower_id: NodeId) -> Option<AppendEntries> {
        // Only leaders can build AppendEntries
        if !self.is_leader() {
            return None;
        }

        let repl = self.replication_state.as_ref()?;
        let follower_idx = repl.get_node_index(follower_id, &self.nodes)?;

        let next_idx = repl.next_index_for(follower_idx);
        
        // Get prev_log_index and prev_log_term
        let prev_log_index = if next_idx > 1 { next_idx - 1 } else { 0 };
        let prev_log_term = if prev_log_index > 0 {
            self.log.get(prev_log_index).map(|e| e.term()).unwrap_or(0)
        } else {
            0
        };

        // Collect entries from next_idx to end of log
        let mut entries = Vec::new();
        for i in next_idx..=self.log.last_index() {
            if let Some(entry) = self.log.get(i) {
                entries.push(LogEntry::new(entry.term(), entry.command().to_vec(), i));
            }
        }

        Some(AppendEntries {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit: self.commit_index,
        })
    }

    // Build heartbeat (empty AppendEntries) for a specific follower
    pub fn build_heartbeat_for(&self, follower_id: NodeId) -> Option<AppendEntries> {
        let repl = self.replication_state.as_ref()?;
        let follower_idx = repl.get_node_index(follower_id, &self.nodes)?;

        let next_idx = repl.next_index_for(follower_idx);
        let prev_log_index = if next_idx > 1 { next_idx - 1 } else { 0 };
        let prev_log_term = if prev_log_index > 0 {
            self.log.get(prev_log_index).map(|e| e.term()).unwrap_or(0)
        } else {
            0
        };

        Some(AppendEntries {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index,
            prev_log_term,
            entries: vec![],  // heartbeat is empty
            leader_commit: self.commit_index,
        })
    }

    // Process successful AppendEntries response from follower
    pub fn record_append_entries_success(&mut self, follower_id: NodeId, replicated_index: u64) {
        if let Some(repl) = &mut self.replication_state {
            if let Some(idx) = repl.get_node_index(follower_id, &self.nodes) {
                repl.update_match_index(idx, replicated_index);
            }
        }
    }

    // Process failed AppendEntries response from follower
    pub fn record_append_entries_failure(&mut self, follower_id: NodeId) {
        if let Some(repl) = &mut self.replication_state {
            if let Some(idx) = repl.get_node_index(follower_id, &self.nodes) {
                repl.decrement_next_index(idx);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::sleep;

    #[test]
    fn test_candidate_transition() {
        let nodes = vec![1, 2, 3];
        let mut node = Node::new(1, nodes);

        node.become_candidate();

        assert_eq!(node.role(), Role::Candidate);
        assert_eq!(node.current_term, 1);
        assert_eq!(node.voted_for, Some(1));
    }

    #[test]
    fn test_leader_transition() {
        let nodes = vec![1, 2, 3];
        let mut node = Node::new(1, nodes);

        node.become_candidate();
        node.become_leader();

        assert_eq!(node.role(), Role::Leader);
    }

    #[test]
    fn tick_transitions_to_candidate_after_timeout() {
        let nodes = vec![1, 2, 3];
        let mut node = Node::new_with_timeout(1, nodes, Duration::from_millis(10));
        sleep(Duration::from_millis(20));

        node.tick();

        assert_eq!(node.role(), Role::Candidate);
        assert_eq!(node.current_term(), 1);
    }

    #[test]
    fn test_vote_counting() {
        let nodes = vec![1, 2, 3];
        let mut node = Node::new(1, nodes);

        node.become_candidate();
        assert_eq!(node.role(), Role::Candidate);

        node.record_vote();  
        assert_eq!(node.role(), Role::Leader);  
    }

    #[test]
    fn test_append_entries_success() {
        let nodes = vec![1, 2, 3];
        let mut follower = Node::new(2, nodes.clone());
        let mut leader = Node::new(1, nodes);

        leader.become_candidate();
        leader.become_leader();
        leader.log.append(1, b"cmd1".to_vec());

        let req = AppendEntries {
            term: leader.current_term(),
            leader_id: leader.id(),
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![LogEntry::new(1, b"cmd1".to_vec(), 1)],
            leader_commit: 0,
        };

        let resp = follower.handle_append_entries(&req);

        assert!(resp.success);
        assert_eq!(follower.log.last_index(), 1);
    }

    #[test]
    fn test_append_entries_reject_old_term() {
        let nodes = vec![1, 2, 3];
        let mut follower = Node::new(2, nodes);
        follower.current_term = 5;

        let req = AppendEntries {
            term: 3,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
        };

        let resp = follower.handle_append_entries(&req);

        assert!(!resp.success);
        assert_eq!(resp.term, 5);
    }

    #[test]
    fn test_build_heartbeat() {
        let nodes = vec![1, 2, 3];
        let mut leader = Node::new(1, nodes);

        leader.become_candidate();
        leader.become_leader();

        let hb = leader.build_heartbeat_for(2).unwrap();

        assert_eq!(hb.term, 1);
        assert_eq!(hb.leader_id, 1);
        assert_eq!(hb.prev_log_index, 0);
        assert_eq!(hb.prev_log_term, 0);
        assert!(hb.entries.is_empty());
    }

    #[test]
    fn test_build_append_entries_with_entries() {
        let nodes = vec![1, 2, 3];
        let mut leader = Node::new(1, nodes);

        leader.become_candidate();
        leader.become_leader();

        // Leader appends entries
        leader.log.append(1, b"cmd1".to_vec());
        leader.log.append(1, b"cmd2".to_vec());
        leader.log.append(1, b"cmd3".to_vec());

        let ae = leader.build_append_entries_for(2).unwrap();

        assert_eq!(ae.term, 1);
        assert_eq!(ae.leader_id, 1);
        assert_eq!(ae.prev_log_index, 0);
        assert_eq!(ae.prev_log_term, 0);
        assert_eq!(ae.entries.len(), 3);
        assert_eq!(ae.entries[0].command(), b"cmd1");
        assert_eq!(ae.entries[2].command(), b"cmd3");
    }

    #[test]
    fn test_different_followers_get_different_entries() {
        let nodes = vec![1, 2, 3];
        let mut leader = Node::new(1, nodes);

        leader.become_candidate();
        leader.become_leader();

        leader.log.append(1, b"cmd1".to_vec());
        leader.log.append(1, b"cmd2".to_vec());
        leader.log.append(1, b"cmd3".to_vec());

        // Simulate follower 2 has replicated up to index 2
        leader.record_append_entries_success(2, 2);

        // Follower 2 gets only cmd3
        let ae2 = leader.build_append_entries_for(2).unwrap();
        assert_eq!(ae2.entries.len(), 1);
        assert_eq!(ae2.entries[0].command(), b"cmd3");
        assert_eq!(ae2.prev_log_index, 2);

        // Follower 3 (not yet replicated) gets all 3
        let ae3 = leader.build_append_entries_for(3).unwrap();
        assert_eq!(ae3.entries.len(), 3);
        assert_eq!(ae3.prev_log_index, 0);
    }

    #[test]
    fn test_append_entries_failure_decrement() {
        let nodes = vec![1, 2, 3];
        let mut leader = Node::new(1, nodes);

        leader.become_candidate();
        leader.become_leader();

        leader.log.append(1, b"cmd1".to_vec());
        leader.log.append(1, b"cmd2".to_vec());

        // Follower 2 reports failure
        leader.record_append_entries_failure(2);

        // next_index should have decremented
        let ae = leader.build_append_entries_for(2).unwrap();
        assert_eq!(ae.prev_log_index, 0);
        assert_eq!(ae.entries.len(), 2);  // send from index 1
    }

    #[test]
    fn test_only_leader_can_build_append_entries() {
        let nodes = vec![1, 2, 3];
        let mut node = Node::new(1, nodes);

        assert!(node.build_append_entries_for(2).is_none());
        assert!(node.build_heartbeat_for(2).is_none());

        node.become_candidate();
        assert!(node.build_append_entries_for(2).is_none());

        node.become_leader();
        assert!(node.build_append_entries_for(2).is_some());
        assert!(node.build_heartbeat_for(2).is_some());
    }

    #[test]
    fn test_append_entries_includes_leader_commit() {
        let nodes = vec![1, 2, 3];
        let mut leader = Node::new(1, nodes);

        leader.become_candidate();
        leader.become_leader();
        leader.log.append(1, b"cmd1".to_vec());

        leader.commit_index = 1;  // Simulate committing the entry

        let ae = leader.build_append_entries_for(2).unwrap();
        assert_eq!(ae.leader_commit, 1);
    }
}