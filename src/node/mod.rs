pub mod election;
pub mod replication;

use std::time::{Duration, Instant};

use crate::log::Log;
use crate::metrics::RaftMetrics;
use crate::raft::{AppendEntries, AppendEntriesResponse, RequestVote, RequestVoteResponse};
use crate::types::*;
use election::VoteState;
use rand::Rng;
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
    metrics: Option<RaftMetrics>,
    leader_id: Option<NodeId>,
}

impl Node {
    pub fn new(id: NodeId, nodes: Vec<NodeId>) -> Self {
        let mut rng = rand::thread_rng();
        // Random timeout between 300-600ms
        let timeout_ms = rng.gen_range(300..600);
        let metrics = RaftMetrics::new(id).ok();

        Self {
            id,
            current_term: 0,
            role: Role::Follower,
            voted_for: None,
            commit_index: 0,
            last_heartbeat: Instant::now(),
            election_timeout: Duration::from_millis(timeout_ms),
            log: Log::new(),
            vote_state: None,
            nodes,
            replication_state: None,
            metrics,
            leader_id: None,
        }
    }
    #[allow(dead_code)]
    pub fn new_with_timeout(id: NodeId, nodes: Vec<NodeId>, election_timeout: Duration) -> Self {
        let metrics = RaftMetrics::new(id).ok();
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
            metrics,
            leader_id: None,
        }
    }

    // Getters
    #[allow(dead_code)]
    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn current_term(&self) -> Term {
        self.current_term
    }

    pub fn role(&self) -> Role {
        self.role
    }

    #[allow(dead_code)]
    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }

    #[allow(dead_code)]
    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn last_log_index(&self) -> u64 {
        self.log.last_index()
    }

    pub fn last_log_term(&self) -> Term {
        self.log.last_term()
    }

    pub fn metrics(&self) -> Option<&RaftMetrics> {
        self.metrics.as_ref()
    }

    /// Snapshot of this node's view of the cluster, used by the client-facing
    /// GetStatus RPC (role, term, commit index, and known leader).
    pub fn status(&self) -> crate::raft::StatusResponse {
        crate::raft::StatusResponse {
            node_id: self.id,
            role: match self.role {
                Role::Follower => "follower".to_string(),
                Role::Candidate => "candidate".to_string(),
                Role::Leader => "leader".to_string(),
            },
            current_term: self.current_term,
            commit_index: self.commit_index,
            last_log_index: self.log.last_index(),
            has_leader: self.leader_id.is_some(),
            leader_id: self.leader_id.unwrap_or(0),
        }
    }

    // Role transitions
    pub fn become_candidate(&mut self) {
        self.current_term += 1;
        self.role = Role::Candidate;
        self.voted_for = Some(self.id);
        self.vote_state = Some(VoteState::new(self.nodes.clone()));
        self.leader_id = None;
        self.reset_election_timeout();
        if let Some(metrics) = &self.metrics {
            metrics.current_term.set(self.current_term as i64);
        }
    }

    pub fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.reset_election_timeout();
        self.vote_state = None;
        self.replication_state = Some(ReplicationState::new(&self.nodes, self.log.last_index()));
        self.leader_id = Some(self.id);

        if let Some(metrics) = &self.metrics {
            metrics.elections_won.inc();
            tracing::info!(
                node_id = self.id,
                term = self.current_term,
                "Node became leader"
            );
        }
    }

    pub fn become_follower(&mut self, term: Term) {
        self.role = Role::Follower;
        self.current_term = term;
        self.voted_for = None;
        self.vote_state = None;
        self.replication_state = None;
        self.leader_id = None;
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
            Role::Leader => {}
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
            if let Some(metrics) = &self.metrics {
                metrics.current_term.set(req.term as i64);
            }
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
            if let Some(metrics) = &self.metrics {
                metrics.current_term.set(req.term as i64);
            }
        } else if self.role != Role::Follower {
            // Same term: another node already won this term's election and
            // is sending valid heartbeats/entries. Step down without
            // bumping the term.
            self.role = Role::Follower;
            self.vote_state = None;
            self.replication_state = None;
        }

        if !self.log.contains(req.prev_log_index, req.prev_log_term) {
            return AppendEntriesResponse {
                term: self.current_term,
                success: false,
            };
        }

        if !req.entries.is_empty() {
            let first_new_index = req.prev_log_index + 1;

            if let Some(existing) = self.log.get(first_new_index) {
                if existing.term != req.entries[0].term {
                    // CHANGED: .term instead of .term()
                    self.log.truncate_from(first_new_index);
                }
            }

            for entry in &req.entries {
                self.log.append(entry.term, entry.command.clone()); // CHANGED: .term and .command (fields)
            }
        }

        if req.leader_commit > self.commit_index {
            self.commit_index = std::cmp::min(req.leader_commit, self.log.last_index());
        }

        self.leader_id = Some(req.leader_id);
        self.reset_election_timeout();

        AppendEntriesResponse {
            term: self.current_term,
            success: true,
        }
    }

    pub fn record_vote(&mut self) {
        if let Some(vote_state) = &mut self.vote_state {
            vote_state.record_vote();
            if let Some(metrics) = &self.metrics {
                metrics.votes_received.inc();
                tracing::debug!(
                    node_id = self.id,
                    votes = vote_state.votes_received,
                    "Vote recorded"
                );
            }
            if vote_state.is_winner() {
                self.become_leader();
            }
        }
    }

    #[allow(dead_code)]
    pub fn build_append_entries_for(&self, follower_id: NodeId) -> Option<AppendEntries> {
        if !self.is_leader() {
            return None;
        }

        let repl = self.replication_state.as_ref()?;
        let follower_idx = repl.get_node_index(follower_id, &self.nodes)?;

        let next_idx = repl.next_index_for(follower_idx);

        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = if prev_log_index > 0 {
            self.log.get(prev_log_index).map(|e| e.term).unwrap_or(0) // CHANGED: .term
        } else {
            0
        };

        let mut entries = Vec::new();
        for i in next_idx..=self.log.last_index() {
            if let Some(entry) = self.log.get(i) {
                entries.push(crate::raft::LogEntry {
                    term: entry.term,
                    command: entry.command.clone(),
                    index: i,
                });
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

    pub fn build_heartbeat_for(&self, follower_id: NodeId) -> Option<AppendEntries> {
        let repl = self.replication_state.as_ref()?;
        let follower_idx = repl.get_node_index(follower_id, &self.nodes)?;

        let next_idx = repl.next_index_for(follower_idx);
        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = if prev_log_index > 0 {
            self.log.get(prev_log_index).map(|e| e.term).unwrap_or(0) // CHANGED: .term
        } else {
            0
        };

        Some(AppendEntries {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index,
            prev_log_term,
            entries: vec![],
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
    #[allow(dead_code)]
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
            entries: vec![crate::raft::LogEntry {
                term: 1,
                command: b"cmd1".to_vec(),
                index: 1,
            }],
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

        leader.log.append(1, b"cmd1".to_vec());
        leader.log.append(1, b"cmd2".to_vec());
        leader.log.append(1, b"cmd3".to_vec());

        let ae = leader.build_append_entries_for(2).unwrap();

        assert_eq!(ae.term, 1);
        assert_eq!(ae.leader_id, 1);
        assert_eq!(ae.prev_log_index, 0);
        assert_eq!(ae.prev_log_term, 0);
        assert_eq!(ae.entries.len(), 3);
        assert_eq!(ae.entries[0].command, b"cmd1"); // CHANGED: .command (field)
        assert_eq!(ae.entries[2].command, b"cmd3"); // CHANGED: .command (field)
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

        leader.record_append_entries_success(2, 2);

        let ae2 = leader.build_append_entries_for(2).unwrap();
        assert_eq!(ae2.entries.len(), 1);
        assert_eq!(ae2.entries[0].command, b"cmd3"); // CHANGED
        assert_eq!(ae2.prev_log_index, 2);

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

        leader.record_append_entries_failure(2);

        let ae = leader.build_append_entries_for(2).unwrap();
        assert_eq!(ae.prev_log_index, 0);
        assert_eq!(ae.entries.len(), 2);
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

        leader.commit_index = 1;

        let ae = leader.build_append_entries_for(2).unwrap();
        assert_eq!(ae.leader_commit, 1);
    }
}
