use crate::types::*;

pub struct RequestVote {
    pub term: Term,
    pub candidate_id: NodeId,
}

pub struct RequestVoteResponse {
    pub term: Term,
    pub vote_granted: bool,
}