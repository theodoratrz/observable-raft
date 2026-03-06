use std::time::{Duration, Instant};

use crate::types::*;

#[derive(Debug)]
pub struct Node {
    id: NodeId,
    current_term: Term,
    role: Role,
    voted_for: Option<NodeId>,
    commit_index: u64,
    last_heartbeat: Instant,
    election_timeout: Duration
}

impl Node{
    pub fn new(id: NodeId) -> Self {
        Self {
            id,
            current_term: 0,
            role: Role::Follower,
            voted_for: None,
            commit_index: 0,
            last_heartbeat: Instant::now(),
            election_timeout: Duration::from_millis(300), 
        }
    }

    // test purposes
    pub fn new_with_timeout(id: NodeId, election_timeout: Duration) -> Self {
    Self {
        id,
        current_term: 0,
        role: Role::Follower,
        voted_for: None,
        commit_index: 0,
        last_heartbeat: Instant::now(),
        election_timeout,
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
    }

    pub fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.reset_election_timeout();
    }

    pub fn become_follower(&mut self, term: Term) {
        self.role = Role::Follower;
        self.current_term = term;
        self.voted_for = None;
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

    //if you are not leader and election timeout expired -> start election
    // if you are elader -> send heartbeats to followers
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

    pub fn handle_request_vote() {
        
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::sleep;
    use std::time::Duration;

    #[test]
    fn test_candidate_transition() {
        let mut node = Node::new(1);

        node.become_candidate();

        assert_eq!(node.role(), Role::Candidate);
        assert_eq!(node.current_term, 1);
        assert_eq!(node.voted_for, Some(1));
    }

    #[test]
    fn test_leader_transition() {
        let mut node = Node::new(1);

        node.become_candidate();
        node.become_leader();

        assert_eq!(node.role(), Role::Leader);
    }

    #[test]
    fn test_election_timeout_expires() {
        let node = Node::new_with_timeout(1, Duration::from_millis(10));
        sleep(Duration::from_millis(20));
        assert!(node.election_timeout_expired());
    }

    #[test]
    fn tick_transitions_to_candidate_after_timeout() {
        use std::thread::sleep;
        use std::time::Duration;

        let mut node = Node::new_with_timeout(1, Duration::from_millis(10));
        sleep(Duration::from_millis(20));

        node.tick();

        assert_eq!(node.role(), Role::Candidate);
        assert_eq!(node.current_term(), 1);
    }

    // leader doesn't become candidate
    #[test]
    fn tick_does_not_start_election_if_leader() {
        use std::thread::sleep;
        use std::time::Duration;

        let mut node = Node::new_with_timeout(1, Duration::from_millis(10));
        node.become_candidate();
        node.become_leader();

        sleep(Duration::from_millis(20));
        node.tick();

        assert_eq!(node.role(), Role::Leader);
    }
}
