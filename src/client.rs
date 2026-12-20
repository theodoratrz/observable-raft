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

/// Deadline for one RPC to one peer, connecting included. Under the 300ms
/// minimum election timeout, so a peer that stops answering costs at most
/// one missed heartbeat to that peer before the next attempt.
pub const RPC_DEADLINE: Duration = Duration::from_millis(250);

/// Consecutive deadline expiries after which a peer's channel is dropped
/// (Fix C). More than one, so a live but slow peer (one late reply) is not
/// reconnected, which would add handshake round trips to a slow link.
pub const DEADLINE_EXPIRIES_BEFORE_RECONNECT: u32 = 3;

/// HTTP/2 keepalive (Fix C): a PING every interval, even with no RPC in
/// flight; the connection is closed if the PONG is not back within the
/// timeout. Catches a connection left half-open with no RPC to time out.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(1);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(1);

/// Connects a peer channel with the connect timeout and keepalive.
pub async fn connect_channel(addr: &str) -> Result<Channel, tonic::transport::Error> {
    Channel::from_shared(addr.to_string())
        .expect("peer address is a valid URI")
        .connect_timeout(CONNECT_TIMEOUT)
        .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
        .keep_alive_timeout(KEEPALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .connect()
        .await
}

/// Counts consecutive deadline expiries per peer.
#[derive(Default)]
struct DeadlineStrikes {
    strikes: HashMap<u64, u32>,
}

impl DeadlineStrikes {
    /// Records an expiry; true when the peer has reached the limit, which
    /// also starts its count again.
    fn expired(&mut self, node_id: u64) -> bool {
        let n = self.strikes.entry(node_id).or_insert(0);
        *n += 1;
        if *n >= DEADLINE_EXPIRIES_BEFORE_RECONNECT {
            self.strikes.remove(&node_id);
            true
        } else {
            false
        }
    }

    /// Any outcome other than an expiry (a reply, an RPC error or a failed
    /// connect) ends a run of expiries.
    fn answered(&mut self, node_id: u64) {
        self.strikes.remove(&node_id);
    }
}

/// One gRPC channel per peer, created on first use (Fix B).
///
/// Every RPC has RPC_DEADLINE, connecting included. After an RPC error the
/// peer's channel is dropped, and the next call connects a new one with
/// CONNECT_TIMEOUT. A deadline expiry is not an RPC error: the chaos runs on
/// Fix B (results/chaos/*-partition-leader-fixB-*) kept a channel half-open
/// through a 30s partition and for about 22s after it healed, because every
/// RPC on it just timed out. Fix C drops the channel after
/// DEADLINE_EXPIRIES_BEFORE_RECONNECT expiries in a row, and sets HTTP/2
/// keepalive. The previous version kept the
/// first channel forever, so a connection left half-open by a partition
/// could be reused after the partition healed. Channel state changes are
/// logged at info. (Dropping the channel alone was measured first as a
/// hypothesis check and did not stop the repeated elections after a
/// follower restart: see the revert of 71ec406.)
pub struct RaftClient {
    clients: HashMap<u64, RaftServiceClient<Channel>>,
    strikes: DeadlineStrikes,
}

impl RaftClient {
    pub fn new() -> Self {
        Self {
            clients: HashMap::new(),
            strikes: DeadlineStrikes::default(),
        }
    }

    pub async fn get_or_connect(
        &mut self,
        node_id: u64,
        addr: &str,
    ) -> Result<&mut RaftServiceClient<Channel>, Box<dyn std::error::Error>> {
        if let std::collections::hash_map::Entry::Vacant(e) = self.clients.entry(node_id) {
            let channel = match connect_channel(addr).await {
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

    /// Runs one RPC under RPC_DEADLINE and applies the channel policy.
    async fn call<T, F, Fut>(
        &mut self,
        node_id: u64,
        addr: &str,
        rpc: &'static str,
        send: F,
    ) -> Result<T, Box<dyn std::error::Error>>
    where
        F: FnOnce(RaftServiceClient<Channel>) -> Fut,
        Fut: std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    {
        let attempt = async {
            let client = self.get_or_connect(node_id, addr).await?.clone();
            send(client)
                .await
                .map_err(Box::<dyn std::error::Error>::from)
        };
        match tokio::time::timeout(RPC_DEADLINE, attempt).await {
            Ok(Ok(resp)) => {
                self.strikes.answered(node_id);
                Ok(resp.into_inner())
            }
            Ok(Err(err)) => {
                self.strikes.answered(node_id);
                if let Some(status) = err.downcast_ref::<tonic::Status>() {
                    self.drop_channel(node_id, rpc, status);
                }
                Err(err)
            }
            Err(elapsed) => {
                if self.strikes.expired(node_id) && self.clients.remove(&node_id).is_some() {
                    tracing::info!(
                        peer = node_id,
                        rpc,
                        expiries = DEADLINE_EXPIRIES_BEFORE_RECONNECT,
                        "Peer channel dropped after consecutive deadline expiries"
                    );
                }
                Err(Box::new(elapsed))
            }
        }
    }

    pub async fn request_vote(
        &mut self,
        node_id: u64,
        addr: &str,
        req: RequestVote,
    ) -> Result<RequestVoteResponse, Box<dyn std::error::Error>> {
        self.call(node_id, addr, "request_vote", |mut c| async move {
            c.request_vote_rpc(req).await
        })
        .await
    }

    pub async fn append_entries(
        &mut self,
        node_id: u64,
        addr: &str,
        req: AppendEntries,
    ) -> Result<AppendEntriesResponse, Box<dyn std::error::Error>> {
        self.call(node_id, addr, "append_entries", |mut c| async move {
            c.append_entries_rpc(req).await
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_is_dropped_only_after_consecutive_expiries() {
        let mut strikes = DeadlineStrikes::default();
        for _ in 1..DEADLINE_EXPIRIES_BEFORE_RECONNECT {
            assert!(!strikes.expired(1));
        }
        assert!(strikes.expired(1));
        // The count starts again after a drop.
        assert!(!strikes.expired(1));
    }

    #[test]
    fn an_answer_ends_a_run_of_expiries() {
        let mut strikes = DeadlineStrikes::default();
        for _ in 1..DEADLINE_EXPIRIES_BEFORE_RECONNECT {
            assert!(!strikes.expired(1));
        }
        strikes.answered(1);
        for _ in 1..DEADLINE_EXPIRIES_BEFORE_RECONNECT {
            assert!(!strikes.expired(1));
        }
        // Peers are counted separately.
        assert!(!strikes.expired(2));
    }
}
