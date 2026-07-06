pub type NodeId = u64;
pub type Term = u64;
#[derive(Debug, PartialEq, Clone, Eq, Copy)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}
