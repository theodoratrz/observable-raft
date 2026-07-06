use prometheus::{IntCounter, IntGauge, Registry};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct RaftMetrics {
    pub elections_won: IntCounter,
    pub votes_received: IntCounter,
    pub heartbeats_sent: IntCounter,
    pub current_term: IntGauge,
    #[allow(dead_code)]
    pub node_id: IntGauge,
    registry: Arc<Registry>,
}

impl RaftMetrics {
    pub fn new(node_id: u64) -> Result<Self, Box<dyn std::error::Error>> {
        let registry = Registry::new();

        let elections_won = IntCounter::new("raft_elections_won", "Number of elections won")?;
        let votes_received = IntCounter::new("raft_votes_received", "Number of votes received")?;
        let heartbeats_sent = IntCounter::new("raft_heartbeats_sent", "Number of heartbeats sent")?;
        let current_term = IntGauge::new("raft_current_term", "Current Raft term")?;
        let node_id_gauge = IntGauge::new("raft_node_id", "Node ID")?;

        registry.register(Box::new(elections_won.clone()))?;
        registry.register(Box::new(votes_received.clone()))?;
        registry.register(Box::new(heartbeats_sent.clone()))?;
        registry.register(Box::new(current_term.clone()))?;
        registry.register(Box::new(node_id_gauge.clone()))?;

        node_id_gauge.set(node_id as i64);

        Ok(Self {
            elections_won,
            votes_received,
            heartbeats_sent,
            current_term,
            node_id: node_id_gauge,
            registry: Arc::new(registry),
        })
    }

    pub fn gather(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.registry.gather()
    }
}
