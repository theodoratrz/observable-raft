use crate::node::Node;
use crate::raft::{
    raft_service_server::{RaftService, RaftServiceServer},
    AppendEntries, AppendEntriesResponse, ProposeRequest, ProposeResponse, ProposeResult,
    RequestVote, RequestVoteResponse, StatusRequest, StatusResponse,
};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tonic::{transport::Server, Request, Response, Status};

pub struct RaftServiceImpl {
    node: Arc<Mutex<Node>>,
    /// Wakes the replication loop so a new entry is sent without waiting for
    /// the next heartbeat tick.
    replicate_now: Arc<Notify>,
    propose_timeout: Duration,
}

impl RaftServiceImpl {
    pub fn new(
        node: Arc<Mutex<Node>>,
        replicate_now: Arc<Notify>,
        propose_timeout: Duration,
    ) -> Self {
        Self {
            node,
            replicate_now,
            propose_timeout,
        }
    }

    fn respond(
        &self,
        start: Instant,
        result: ProposeResult,
        index: u64,
        term: u64,
    ) -> ProposeResponse {
        let node = self.node.lock().unwrap();
        if let Some(m) = node.metrics() {
            let label = match result {
                ProposeResult::ProposeOk => "ok",
                ProposeResult::ProposeNotLeader => "not_leader",
                ProposeResult::ProposeTimeout => "timeout",
                _ => "leadership_lost",
            };
            m.observe_proposal(label, start.elapsed().as_secs_f64());
        }
        ProposeResponse {
            result: result as i32,
            index,
            term,
            has_leader: node.leader_id().is_some(),
            leader_id: node.leader_id().unwrap_or(0),
        }
    }
}

#[tonic::async_trait]
impl RaftService for RaftServiceImpl {
    async fn request_vote_rpc(
        &self,
        request: Request<RequestVote>,
    ) -> Result<Response<RequestVoteResponse>, Status> {
        let req = request.into_inner();
        let mut node = self.node.lock().unwrap();
        let resp = node.handle_request_vote(&req);
        Ok(Response::new(resp))
    }

    async fn append_entries_rpc(
        &self,
        request: Request<AppendEntries>,
    ) -> Result<Response<AppendEntriesResponse>, Status> {
        let req = request.into_inner();
        let mut node = self.node.lock().unwrap();
        let resp = node.handle_append_entries(&req);
        Ok(Response::new(resp))
    }

    async fn get_status(
        &self,
        _request: Request<StatusRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        let node = self.node.lock().unwrap();
        Ok(Response::new(node.status()))
    }

    async fn propose(
        &self,
        request: Request<ProposeRequest>,
    ) -> Result<Response<ProposeResponse>, Status> {
        let start = Instant::now();
        let command = request.into_inner().command;

        // Append (fsync'd) and subscribe under the same lock, so no commit
        // can slip between the two unseen.
        let (index, term, mut changes) = {
            let mut node = self.node.lock().unwrap();
            match node.propose(command) {
                Some((index, term)) => (index, term, node.subscribe()),
                None => {
                    drop(node);
                    let resp = self.respond(start, ProposeResult::ProposeNotLeader, 0, 0);
                    return Ok(Response::new(resp));
                }
            }
        };
        self.replicate_now.notify_one();

        let wait = async {
            loop {
                {
                    let node = self.node.lock().unwrap();
                    if node.commit_index() >= index {
                        // Committed at this index; check it is our entry and
                        // not one a later leader wrote over it.
                        return if node.term_at(index) == Some(term) {
                            ProposeResult::ProposeOk
                        } else {
                            ProposeResult::ProposeLeadershipLost
                        };
                    }
                    if !node.is_leader() || node.current_term() != term {
                        return ProposeResult::ProposeLeadershipLost;
                    }
                }
                if changes.changed().await.is_err() {
                    return ProposeResult::ProposeLeadershipLost;
                }
            }
        };

        let result = tokio::time::timeout(self.propose_timeout, wait)
            .await
            .unwrap_or(ProposeResult::ProposeTimeout);
        Ok(Response::new(self.respond(start, result, index, term)))
    }
}

pub async fn start_server(
    node: Arc<Mutex<Node>>,
    addr: std::net::SocketAddr,
    replicate_now: Arc<Notify>,
    propose_timeout: Duration,
    shutdown: CancellationToken,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let raft_service = RaftServiceImpl::new(node, replicate_now, propose_timeout);

    Server::builder()
        .add_service(RaftServiceServer::new(raft_service))
        .serve_with_shutdown(addr, async move { shutdown.cancelled().await })
        .await?;

    Ok(())
}
