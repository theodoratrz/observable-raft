use tonic::transport::Channel;
use crate::raft::{
    raft_service_client::RaftServiceClient,
    AppendEntries, AppendEntriesResponse, RequestVote, RequestVoteResponse,
};
use std::collections::HashMap;

pub struct RaftClient {
    clients: HashMap<u64, RaftServiceClient<Channel>>,
}

impl RaftClient {
    pub fn new() -> Self {
        Self {
            clients: HashMap::new(),
        }
    }

    pub async fn get_or_connect(
        &mut self,
        node_id: u64,
        addr: &str,
    ) -> Result<&mut RaftServiceClient<Channel>, Box<dyn std::error::Error>> {
        if !self.clients.contains_key(&node_id) {
            let channel = Channel::from_shared(addr.to_string())?
                .connect()
                .await?;
            self.clients.insert(node_id, RaftServiceClient::new(channel));
        }

        Ok(self.clients.get_mut(&node_id).unwrap())
    }

    pub async fn request_vote(
        &mut self,
        node_id: u64,
        addr: &str,
        req: RequestVote,
    ) -> Result<RequestVoteResponse, Box<dyn std::error::Error>> {
        let client = self.get_or_connect(node_id, addr).await?;
        let resp = client.request_vote_rpc(req).await?;  // CHANGED
        Ok(resp.into_inner())
    }

    pub async fn append_entries(
        &mut self,
        node_id: u64,
        addr: &str,
        req: AppendEntries,
    ) -> Result<AppendEntriesResponse, Box<dyn std::error::Error>> {
        let client = self.get_or_connect(node_id, addr).await?;
        let resp = client.append_entries_rpc(req).await?;  // CHANGED
        Ok(resp.into_inner())
    }
}