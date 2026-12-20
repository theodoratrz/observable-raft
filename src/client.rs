use crate::raft::{
    raft_service_client::RaftServiceClient, AppendEntries, AppendEntriesResponse, RequestVote,
    RequestVoteResponse,
};
use std::collections::HashMap;
use std::time::Duration;
use tonic::transport::Channel;

/// TCP connect timeout for a peer channel, below the 250ms RPC deadline
/// so an unreachable peer fails the connect rather than the whole RPC.
const CONNECT_TIMEOUT: Duration = Duration::from_millis(200);

/// One gRPC channel per peer, created on first use (Fix B).
///
/// After any failed RPC the peer's channel is dropped, and the next call
/// connects a new one with CONNECT_TIMEOUT. The previous version kept the
/// first channel forever, so a connection left half-open by a partition
/// could be reused after the partition healed. Channel state changes are
/// logged at info. (Dropping the channel alone was measured first as a
/// hypothesis check and did not stop the repeated elections after a
/// follower restart: see the revert of 71ec406.)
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
        if let std::collections::hash_map::Entry::Vacant(e) = self.clients.entry(node_id) {
            let channel = match Channel::from_shared(addr.to_string())?
                .connect_timeout(CONNECT_TIMEOUT)
                .connect()
                .await
            {
                Ok(channel) => channel,
                Err(err) => {
                    // Not cached: the next call tries again. Debug only, as
                    // this repeats every tick while the peer is down.
                    tracing::debug!(peer = node_id, error = %err, "Peer channel connect failed");
                    return Err(err.into());
                }
            };
            tracing::info!(peer = node_id, "Peer channel connected");
            e.insert(RaftServiceClient::new(channel));
        }

        Ok(self.clients.get_mut(&node_id).unwrap())
    }

    /// Drops the peer's channel after a failed RPC.
    fn drop_channel(&mut self, node_id: u64, rpc: &'static str, err: &tonic::Status) {
        if self.clients.remove(&node_id).is_some() {
            tracing::info!(
                peer = node_id,
                rpc,
                code = ?err.code(),
                error = %err.message(),
                "Peer channel dropped after failure"
            );
        }
    }

    #[cfg(test)]
    pub fn has_channel(&self, node_id: u64) -> bool {
        self.clients.contains_key(&node_id)
    }

    pub async fn request_vote(
        &mut self,
        node_id: u64,
        addr: &str,
        req: RequestVote,
    ) -> Result<RequestVoteResponse, Box<dyn std::error::Error>> {
        let client = self.get_or_connect(node_id, addr).await?;
        match client.request_vote_rpc(req).await {
            Ok(resp) => Ok(resp.into_inner()),
            Err(err) => {
                self.drop_channel(node_id, "request_vote", &err);
                Err(err.into())
            }
        }
    }

    pub async fn append_entries(
        &mut self,
        node_id: u64,
        addr: &str,
        req: AppendEntries,
    ) -> Result<AppendEntriesResponse, Box<dyn std::error::Error>> {
        let client = self.get_or_connect(node_id, addr).await?;
        match client.append_entries_rpc(req).await {
            Ok(resp) => Ok(resp.into_inner()),
            Err(err) => {
                self.drop_channel(node_id, "append_entries", &err);
                Err(err.into())
            }
        }
    }
}
