use tonic::{transport::Server, Request, Response, Status};
use crate::raft::{
    raft_service_server::{RaftService, RaftServiceServer},
    AppendEntries, AppendEntriesResponse, RequestVote, RequestVoteResponse,
};
use crate::node::Node;
use std::sync::{Arc, Mutex};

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
    async fn request_vote_rpc(  // CHANGED: request_vote_rpc
        &self,
        request: Request<RequestVote>,
    ) -> Result<Response<RequestVoteResponse>, Status> {
        let req = request.into_inner();
        let mut node = self.node.lock().unwrap();
        let resp = node.handle_request_vote(&req);
        Ok(Response::new(resp))
    }

    async fn append_entries_rpc(  // CHANGED: append_entries_rpc
        &self,
        request: Request<AppendEntries>,
    ) -> Result<Response<AppendEntriesResponse>, Status> {
        let req = request.into_inner();
        let mut node = self.node.lock().unwrap();
        let resp = node.handle_append_entries(&req);
        Ok(Response::new(resp))
    }
}

pub async fn start_server(
    node: Arc<Mutex<Node>>,
    addr: std::net::SocketAddr,
) -> Result<(), Box<dyn std::error::Error>> {
    let raft_service = RaftServiceImpl::new(node);

    println!("Server listening on {}", addr);  // ADD THIS

    Server::builder()
        .add_service(RaftServiceServer::new(raft_service))
        .serve(addr)
        .await?;

    Ok(())
}