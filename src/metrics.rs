use prometheus::{
    HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
};
use std::sync::Arc;

/// Outcome labels for `raft_proposals_total` / `raft_propose_duration_seconds`.
pub const PROPOSE_RESULTS: [&str; 4] = ["ok", "not_leader", "timeout", "leadership_lost"];

/// Latency buckets from 0.5ms to 5s: write commits on a healthy local
/// cluster are expected in the low milliseconds; the upper buckets cover
/// commits delayed by a leader election.
const LATENCY_BUCKETS: &[f64] = &[
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];
/// fsync stalls of several seconds have been seen; keep them out of +Inf.
const FSYNC_BUCKETS: &[f64] = &[
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

#[derive(Clone, Debug)]
pub struct RaftMetrics {
    pub elections_won: IntCounter,
    pub check_quorum_step_downs: IntCounter,
    pub votes_received: IntCounter,
    /// Successful AppendEntries round trips (heartbeats and entry batches).
    pub heartbeats_sent: IntCounter,
    pub current_term: IntGauge,
    #[allow(dead_code)]
    pub node_id: IntGauge,
    pub is_leader: IntGauge,
    pub leader_known: IntGauge,
    pub leader_id: IntGauge,
    pub commit_index: IntGauge,
    pub last_log_index: IntGauge,
    pub proposals: IntCounterVec,
    pub propose_duration_seconds: HistogramVec,
    pub peer_rpc_duration_seconds: HistogramVec,
    pub peer_rpc_errors: IntCounterVec,
    pub storage_sync_seconds: HistogramVec,
    pub fsync_seconds: HistogramVec,
    registry: Arc<Registry>,
}

impl RaftMetrics {
    pub fn new(node_id: u64) -> Result<Self, Box<dyn std::error::Error>> {
        let registry = Registry::new();

        let elections_won = IntCounter::new("raft_elections_won", "Number of elections won")?;
        let check_quorum_step_downs = IntCounter::new(
            "raft_check_quorum_step_downs",
            "Times this node stepped down as leader for not hearing from a majority",
        )?;
        let votes_received = IntCounter::new("raft_votes_received", "Number of votes received")?;
        let heartbeats_sent = IntCounter::new(
            "raft_heartbeats_sent",
            "Successful AppendEntries round trips sent by this node as leader",
        )?;
        let current_term = IntGauge::new("raft_current_term", "Current Raft term")?;
        let node_id_gauge = IntGauge::new("raft_node_id", "Node ID")?;
        let is_leader = IntGauge::new("raft_is_leader", "1 if this node is the leader")?;
        let leader_known = IntGauge::new(
            "raft_leader_known",
            "1 if this node knows a leader for its current term",
        )?;
        let leader_id = IntGauge::new(
            "raft_leader_id",
            "Leader this node currently follows (0 if none)",
        )?;
        let commit_index = IntGauge::new("raft_commit_index", "Highest committed log index")?;
        let last_log_index = IntGauge::new("raft_last_log_index", "Last log index")?;

        let proposals = IntCounterVec::new(
            Opts::new("raft_proposals_total", "Client Propose RPCs by result"),
            &["result"],
        )?;
        let propose_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "raft_propose_duration_seconds",
                "Time from receiving a Propose RPC to answering it, by result",
            )
            .buckets(LATENCY_BUCKETS.to_vec()),
            &["result"],
        )?;
        let peer_rpc_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "raft_peer_rpc_duration_seconds",
                "Duration of outgoing Raft RPCs to each peer, including failures",
            )
            .buckets(LATENCY_BUCKETS.to_vec()),
            &["peer", "rpc"],
        )?;
        let peer_rpc_errors = IntCounterVec::new(
            Opts::new(
                "raft_peer_rpc_errors_total",
                "Outgoing Raft RPCs to each peer that failed at the transport level",
            ),
            &["peer", "rpc"],
        )?;
        let storage_sync_seconds = HistogramVec::new(
            HistogramOpts::new(
                "raft_storage_sync_seconds",
                "Time to durably write Raft state (write + fsync), by operation",
            )
            .buckets(LATENCY_BUCKETS.to_vec()),
            &["op"],
        )?;
        let fsync_seconds = HistogramVec::new(
            HistogramOpts::new(
                "raft_fsync_seconds",
                "Duration of each fsync call alone (sync_data / sync_all), by operation and call",
            )
            .buckets(FSYNC_BUCKETS.to_vec()),
            &["op", "call"],
        )?;

        registry.register(Box::new(elections_won.clone()))?;
        registry.register(Box::new(check_quorum_step_downs.clone()))?;
        registry.register(Box::new(votes_received.clone()))?;
        registry.register(Box::new(heartbeats_sent.clone()))?;
        registry.register(Box::new(current_term.clone()))?;
        registry.register(Box::new(node_id_gauge.clone()))?;
        registry.register(Box::new(is_leader.clone()))?;
        registry.register(Box::new(leader_known.clone()))?;
        registry.register(Box::new(leader_id.clone()))?;
        registry.register(Box::new(commit_index.clone()))?;
        registry.register(Box::new(last_log_index.clone()))?;
        registry.register(Box::new(proposals.clone()))?;
        registry.register(Box::new(propose_duration_seconds.clone()))?;
        registry.register(Box::new(peer_rpc_duration_seconds.clone()))?;
        registry.register(Box::new(peer_rpc_errors.clone()))?;
        registry.register(Box::new(storage_sync_seconds.clone()))?;
        registry.register(Box::new(fsync_seconds.clone()))?;

        node_id_gauge.set(node_id as i64);

        // Export every result series from the start at 0, so rate() and
        // ratios are defined before the first failure happens.
        for result in PROPOSE_RESULTS {
            proposals.with_label_values(&[result]);
        }

        Ok(Self {
            elections_won,
            check_quorum_step_downs,
            votes_received,
            heartbeats_sent,
            current_term,
            node_id: node_id_gauge,
            is_leader,
            leader_known,
            leader_id,
            commit_index,
            last_log_index,
            proposals,
            propose_duration_seconds,
            peer_rpc_duration_seconds,
            peer_rpc_errors,
            storage_sync_seconds,
            fsync_seconds,
            registry: Arc::new(registry),
        })
    }

    pub fn observe_proposal(&self, result: &str, seconds: f64) {
        self.proposals.with_label_values(&[result]).inc();
        self.propose_duration_seconds
            .with_label_values(&[result])
            .observe(seconds);
    }

    pub fn observe_peer_rpc(&self, peer: u64, rpc: &str, seconds: f64, failed: bool) {
        let peer = peer.to_string();
        self.peer_rpc_duration_seconds
            .with_label_values(&[&peer, rpc])
            .observe(seconds);
        if failed {
            self.peer_rpc_errors.with_label_values(&[&peer, rpc]).inc();
        }
    }

    pub fn gather(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.registry.gather()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_proposal_results_are_exported_before_any_traffic() {
        let m = RaftMetrics::new(1).unwrap();
        let families = m.gather();
        let proposals = families
            .iter()
            .find(|f| f.get_name() == "raft_proposals_total")
            .unwrap();
        assert_eq!(proposals.get_metric().len(), PROPOSE_RESULTS.len());
    }
}
