use std::time::{Duration, Instant};

use crate::{log::Log, rpc::{RequestVote, RequestVoteResponse}, types::*};

#[derive(Debug)]
struct VoteState {
    votes_received: u64,
    nodes: Vec<NodeId>,  // all node IDs in the cluster
}

impl VoteState {
    fn new(nodes: Vec<NodeId>) -> Self {
        Self {
            votes_received: 1,  // vote for self
            nodes,
        }
    }

    fn record_vote(&mut self) {
        self.votes_received += 1;
    }

    fn is_winner(&self) -> bool {
        let majority = (self.nodes.len() as u64 / 2) + 1;
        self.votes_received >= majority
    }
}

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
}

impl Node{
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
        }
    }

    // test purposes
    pub fn new_with_timeout(id: NodeId, election_timeout: Duration, nodes: Vec<NodeId>) -> Self {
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
    }
}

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
    }

    pub fn become_follower(&mut self, term: Term) {
        self.role = Role::Follower;
        self.current_term = term;
        self.voted_for = None;
        self.vote_state = None;
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader   
    }

    pub fn election_timeout_expired(&self) -> bool {
        // last_heartbeat.elapsed() = time since last leader contact
        // if greater than timeout, start election
        self.last_heartbeat.elapsed() >= self.election_timeout
    }

    // when heartbeat arrives, node refreesh the timestamp
    pub fn reset_election_timeout(&mut self) {
        self.last_heartbeat = Instant::now();
    }

    pub fn record_vote(&mut self) {
        if let Some(vote_state) = &mut self.vote_state {
            vote_state.record_vote();
            if vote_state.is_winner() {
                // Collect all node IDs before becoming leader
                let nodes = vote_state.nodes.clone();
                self.become_leader();
            }
        }
    }

    //if you are not leader and election timeout expired -> start election
    // if you are leader -> send heartbeats to followers
    pub fn tick(&mut self) {
        match self.role {
            Role::Leader => {
                // send heartbeats to followers
                println!("Node {} (Leader) sending heartbeats", self.id);
            }
            Role::Follower | Role::Candidate => {
                if self.election_timeout_expired() {
                    self.become_candidate();
                }
            }
        }
    }
    
    pub fn last_log_index(&self) -> u64 {
        self.log.last_index()
    }

    pub fn last_log_term(&self) -> Term {
        self.log.last_term()
    }

pub fn handle_request_vote(&mut self, req: &RequestVote) -> RequestVoteResponse {
    // 1. if term in request is less than current term, reject
    if req.term < self.current_term {
        return RequestVoteResponse { 
            term: self.current_term, 
            vote_granted: false 
        };
    }

    // 2. if we see a higher term, step down
    if req.term > self.current_term {
        self.become_follower(req.term);
    }

    // 3. check if we have voted in this term
    let can_vote = self.voted_for.is_none() || self.voted_for == Some(req.candidate_id);

    // 4. check candidate log is at least as up-to-date as ours
    // Candidate's log is up-to-date if:
    // - candidate's last term > our last term, OR
    // - same last term AND candidate's last index >= our last index
    let log_ok = req.last_log_term > self.last_log_term()
        || (req.last_log_term == self.last_log_term() 
            && req.last_log_index >= self.last_log_index());

    if can_vote && log_ok {
        self.voted_for = Some(req.candidate_id);
        self.reset_election_timeout();
        RequestVoteResponse { 
            term: self.current_term, 
            vote_granted: true 
        }
    } else {
        RequestVoteResponse { 
            term: self.current_term, 
            vote_granted: false 
        }
    }
}
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::sleep;
    use std::time::Duration;

    #[test]
    fn test_candidate_transition() {
        let nodes = vec![1, 2, 3];  // NEW - define cluster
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
    fn test_election_timeout_expires() {
        let nodes = vec![1, 2, 3];
        let node = Node::new_with_timeout(1, Duration::from_millis(10), nodes);
        sleep(Duration::from_millis(20));
        assert!(node.election_timeout_expired());
    }

    #[test]
    fn tick_transitions_to_candidate_after_timeout() {
        let nodes = vec![1, 2, 3];
        let mut node = Node::new_with_timeout(1, Duration::from_millis(10), nodes);
        sleep(Duration::from_millis(20));

        node.tick();

        assert_eq!(node.role(), Role::Candidate);
        assert_eq!(node.current_term(), 1);
    }

    #[test]
    fn tick_does_not_start_election_if_leader() {
        let nodes = vec![1, 2, 3];
        let mut node = Node::new_with_timeout(1, Duration::from_millis(10), nodes);
        node.become_candidate();
        node.become_leader();

        sleep(Duration::from_millis(20));
        node.tick();

        assert_eq!(node.role(), Role::Leader);
    }

    #[test]
    fn test_vote_counting() {
        let nodes = vec![1, 2, 3];
        let mut node = Node::new(1, nodes);

        node.become_candidate();
        assert_eq!(node.role(), Role::Candidate);

        // Simulate receiving votes
        node.record_vote();  // now has 2 votes (self + 1)
        assert_eq!(node.role(), Role::Candidate);  // not majority yet

        node.record_vote();  // now has 3 votes (majority in 3-node cluster!)
        assert_eq!(node.role(), Role::Leader);  // should transition to leader
    }
}