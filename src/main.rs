pub mod raft {
    tonic::include_proto!("raft");
}

mod client;
mod log;
mod metrics;
mod metrics_server;
mod node;
mod server;
mod types;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::interval;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();

    // RAFT_NODE_ID present -> this process is a single cluster member, addressed
    // over the network by its peers (used in Docker/Kubernetes/k3s deployments,
    // one node per pod/container).
    //
    // RAFT_NODE_ID absent -> fall back to spinning up a 3-node cluster in a
    // single process on localhost, for quick `cargo run` demos.
    if std::env::var("RAFT_NODE_ID").is_ok() {
        run_single_node().await
    } else {
        run_local_cluster().await
    }
}

/// Runs exactly one Raft node, wired up entirely from environment variables.
///
/// Env vars:
/// - RAFT_NODE_ID       (required) this node's numeric id
/// - RAFT_PEERS         (required) comma-separated "id=host:port" for every node
///                       in the cluster, including this one
/// - RAFT_BIND_ADDR     (default "0.0.0.0:50051") gRPC listen address
/// - RAFT_METRICS_ADDR  (default "0.0.0.0:9090")  Prometheus /metrics listen address
async fn run_single_node() -> Result<(), Box<dyn std::error::Error>> {
    let node_id: u64 = std::env::var("RAFT_NODE_ID")?.parse()?;

    let peers_raw = std::env::var("RAFT_PEERS")
        .map_err(|_| "RAFT_PEERS must be set (comma-separated id=host:port list)")?;

    let addrs_map: HashMap<u64, String> = peers_raw
        .split(',')
        .filter(|s| !s.trim().is_empty())
        .map(|entry| {
            let mut parts = entry.splitn(2, '=');
            let id: u64 = parts
                .next()
                .expect("peer entry missing id")
                .trim()
                .parse()
                .expect("peer id must be a number");
            let addr = parts
                .next()
                .expect("peer entry missing addr")
                .trim()
                .to_string();
            (id, addr)
        })
        .collect();

    let nodes: Vec<u64> = {
        let mut ids: Vec<u64> = addrs_map.keys().copied().collect();
        ids.sort();
        ids
    };

    let bind_addr: SocketAddr = std::env::var("RAFT_BIND_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:50051".to_string())
        .parse()?;
    let metrics_addr: SocketAddr = std::env::var("RAFT_METRICS_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:9090".to_string())
        .parse()?;

    tracing::info!(node_id, ?nodes, %bind_addr, %metrics_addr, "Starting single Raft node");

    let node = Arc::new(Mutex::new(node::Node::new(node_id, nodes.clone())));

    let mut tasks = vec![];

    let metrics_node = node.clone();
    tasks.push(tokio::spawn(async move {
        if let Err(e) = metrics_server::start_metrics_server(metrics_node, metrics_addr).await {
            eprintln!("Metrics server error: {}", e);
        }
    }));

    let server_node = node.clone();
    tasks.push(tokio::spawn(async move {
        if let Err(e) = server::start_server(server_node, bind_addr).await {
            eprintln!("Server error: {}", e);
        }
    }));

    tasks.push(spawn_ticker(node, node_id, nodes, addrs_map));

    for task in tasks {
        let _ = task.await;
    }

    Ok(())
}

/// Runs a 3-node cluster inside a single process on localhost. Handy for
/// local development without Docker/Kubernetes.
async fn run_local_cluster() -> Result<(), Box<dyn std::error::Error>> {
    tracing::info!("Starting Raft cluster with 3 nodes...");

    let nodes = vec![1, 2, 3];
    let addrs = vec!["127.0.0.1:50051", "127.0.0.1:50052", "127.0.0.1:50053"];
    let metrics_ports = vec![9090u16, 9091, 9092];

    let node_config: Vec<(u64, String)> = nodes
        .iter()
        .zip(addrs.iter())
        .map(|(id, addr)| (*id, addr.to_string()))
        .collect();

    let addrs_map: HashMap<u64, String> = node_config.iter().cloned().collect();

    let mut tasks = vec![];

    for (i, (node_id, addr_str)) in node_config.into_iter().enumerate() {
        let node = Arc::new(Mutex::new(node::Node::new(node_id, nodes.clone())));
        let addr: SocketAddr = addr_str.parse()?;
        let metrics_addr: SocketAddr = ([127, 0, 0, 1], metrics_ports[i]).into();

        let metrics_node = node.clone();
        tasks.push(tokio::spawn(async move {
            if let Err(e) = metrics_server::start_metrics_server(metrics_node, metrics_addr).await {
                eprintln!("Metrics server error: {}", e);
            }
        }));

        let server_node = node.clone();
        tasks.push(tokio::spawn(async move {
            if let Err(e) = server::start_server(server_node, addr).await {
                eprintln!("Server error: {}", e);
            }
        }));

        tasks.push(spawn_ticker(
            node,
            node_id,
            nodes.clone(),
            addrs_map.clone(),
        ));
    }

    for task in tasks {
        let _ = task.await;
    }

    Ok(())
}

/// Spawns the per-node tick loop: drives election timeouts, sends
/// RequestVote while a candidate, and sends heartbeats/AppendEntries while
/// leader.
fn spawn_ticker(
    node: Arc<Mutex<node::Node>>,
    node_id: u64,
    nodes_list: Vec<u64>,
    addrs_map: HashMap<u64, String>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;

        tracing::info!(node_id, "Node ticker starting");

        let mut interval = interval(Duration::from_millis(100));
        let mut client = client::RaftClient::new();

        loop {
            interval.tick().await;

            {
                let mut node = node.lock().unwrap();
                node.tick();
            }

            let (is_leader, is_candidate, current_term, last_log_index, last_log_term) = {
                let node = node.lock().unwrap();
                (
                    node.is_leader(),
                    node.role() == crate::types::Role::Candidate,
                    node.current_term(),
                    node.last_log_index(),
                    node.last_log_term(),
                )
            };

            // If candidate, send RequestVote to all followers
            if is_candidate {
                tracing::info!(node_id, current_term, "Candidate sending RequestVote");
                for follower_id in &nodes_list {
                    if *follower_id == node_id {
                        continue;
                    }

                    let vote_req = crate::raft::RequestVote {
                        term: current_term,
                        candidate_id: node_id,
                        last_log_index,
                        last_log_term,
                    };

                    let addr = match addrs_map.get(follower_id) {
                        Some(addr) => addr,
                        None => continue,
                    };

                    match client
                        .request_vote(*follower_id, &format!("http://{}", addr), vote_req)
                        .await
                    {
                        Ok(resp) => {
                            let mut node = node.lock().unwrap();
                            if resp.vote_granted {
                                node.record_vote();
                                tracing::debug!(
                                    node_id,
                                    voter = follower_id,
                                    current_term,
                                    "Vote received"
                                );
                            } else if resp.term > current_term {
                                node.become_follower(resp.term);
                            }
                        }
                        Err(e) => {
                            tracing::trace!(node_id, follower = follower_id, error = %e, "Failed to request vote");
                        }
                    }
                }
            }

            // If leader, send heartbeats
            if is_leader {
                for follower_id in &nodes_list {
                    if *follower_id == node_id {
                        continue;
                    }

                    let addr = match addrs_map.get(follower_id) {
                        Some(addr) => addr,
                        None => continue,
                    };

                    let hb = {
                        let node = node.lock().unwrap();
                        node.build_heartbeat_for(*follower_id)
                    };

                    if let Some(hb) = hb {
                        match client
                            .append_entries(*follower_id, &format!("http://{}", addr), hb)
                            .await
                        {
                            Ok(resp) => {
                                let mut node = node.lock().unwrap();
                                if resp.success {
                                    node.record_append_entries_success(*follower_id, 0);
                                    if let Some(metrics) = node.metrics() {
                                        metrics.heartbeats_sent.inc();
                                    }
                                    tracing::debug!(
                                        node_id,
                                        follower = follower_id,
                                        term = current_term,
                                        "Heartbeat sent"
                                    );
                                } else if resp.term > current_term {
                                    node.become_follower(resp.term);
                                }
                            }
                            Err(e) => {
                                tracing::debug!(node_id, follower = follower_id, error = %e, "Failed to send heartbeat");
                            }
                        }
                    }
                }
            }
        }
    })
}
