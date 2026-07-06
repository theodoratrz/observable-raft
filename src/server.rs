use crate::node::Node;
use crate::raft::{
    raft_service_server::{RaftService, RaftServiceServer},
    AppendEntries, AppendEntriesResponse, RequestVote, RequestVoteResponse, StatusRequest,
    StatusResponse,
};
use std::sync::{Arc, Mutex};
use tonic::{transport::Server, Request, Response, Status};

pub struct RaftServiceImpl {
    node: Arc<Mutex<Node>>,
}

impl RaftServiceImpl {
    pub fn new(node: Arc<Mutex<Node>>) -> Self {
        Self { node }
    }
}

#[tonic::async_trait]
impl RaftService for RaftServiceImpl {
    async fn request_vote_rpc(
        // CHANGED: request_vote_rpc
        &self,
        request: Request<RequestVote>,
    ) -> Result<Response<RequestVoteResponse>, Status> {
        let req = request.into_inner();
        let mut node = self.node.lock().unwrap();
        let resp = node.handle_request_vote(&req);
        Ok(Response::new(resp))
    }

    async fn append_entries_rpc(
        // CHANGED: append_entries_rpc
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
}

pub async fn start_server(
    node: Arc<Mutex<Node>>,
    addr: std::net::SocketAddr,
) -> Result<(), Box<dyn std::error::Error>> {
    let raft_service = RaftServiceImpl::new(node);

    Server::builder()
        .add_service(RaftServiceServer::new(raft_service))
        .serve(addr)
        .await?;

    Ok(())
}
