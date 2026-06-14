use crate::types::*;
use crate::log::LogEntry;

pub struct RequestVote {
    pub term: Term,
    pub candidate_id: NodeId,
    pub last_log_index: u64,  
    pub last_log_term: Term,  
}

pub struct RequestVoteResponse {
    pub term: Term,
    pub vote_granted: bool,
}

pub struct AppendEntries {
    pub term: Term,
    pub leader_id: NodeId,
    pub prev_log_index: u64,
    pub prev_log_term: Term,
    pub entries: Vec<LogEntry>,
    pub leader_commit: u64,
}

pub struct AppendEntriesResponse {
    pub term: Term,
    pub success: bool,
}