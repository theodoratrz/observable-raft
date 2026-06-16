pub mod raft {
    tonic::include_proto!("raft");
}

mod node;
mod types;
mod log;
mod server;
mod client;
mod metrics;

use std::sync::{Arc, Mutex};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::time::interval;
use tracing_subscriber::layer::SubscriberExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    println!("Main started!");
    // let fmt_layer = tracing_subscriber::fmt::layer()
    //     .with_writer(std::io::stdout)
    //     .with_level(true);
    // let filter = tracing_subscriber::EnvFilter::try_from_default_env()
    //     .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    // let subscriber = tracing_subscriber::registry()
    //     .with(filter)
    //     .with(fmt_layer);
    // tracing::subscriber::set_default(subscriber);

    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();


    tracing::info!("Starting Raft cluster with 3 nodes...");

    let nodes = vec![1, 2, 3];
    let addrs = vec![
        "127.0.0.1:50051",
        "127.0.0.1:50052",
        "127.0.0.1:50053",
    ];

    let node_config: Vec<(u64, String)> = nodes
        .iter()
        .zip(addrs.iter())
        .map(|(id, addr)| (*id, addr.to_string()))
        .collect();

    let mut tasks = vec![];

    for (node_id, addr_str) in node_config {
        let node = Arc::new(Mutex::new(node::Node::new(node_id, nodes.clone())));
        let addr: SocketAddr = addr_str.parse()?;

        let node_clone = node.clone();
        let nodes_list = nodes.clone();
        let addrs_map: std::collections::HashMap<u64, String> = nodes
            .iter()
            .zip(addrs.iter())
            .map(|(id, addr)| (*id, addr.to_string()))
            .collect();

        // Spawn server
        let server_handle = tokio::spawn(async move {
            if let Err(e) = server::start_server(node_clone, addr).await {
                eprintln!("Server error: {}", e);
            }
        });

        tasks.push(server_handle);

        // Spawn ticker later (after small delay)
        let ticker_handle = tokio::spawn(async move {
            // Wait for servers to start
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
    println!("Node {} - Leader: {}, Candidate: {}, Term: {}", node_id, is_leader, is_candidate, current_term);  // ADD THIS                // If candidate, send RequestVote to all followers
                if is_candidate {
                    println!("Node {} sending RequestVote (term {})", node_id, current_term);
                    tracing::debug!(node_id, current_term, "Candidate sending RequestVote");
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

                        let addr = &addrs_map[follower_id];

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
                            println!("Node {} sending heartbeats (term {})", node_id, current_term);  // ADD THIS
                    for follower_id in &nodes_list {
                        if *follower_id == node_id {
                            continue;
                        }

                        let addr = &addrs_map[follower_id];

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
                                    {
                                        let mut node = node.lock().unwrap();
                                        if resp.success {
                                            node.record_append_entries_success(*follower_id, 0);
                                            if let Some(metrics) = node.metrics() {
                                                metrics.heartbeats_sent.inc();
                                            }
                                            tracing::trace!(node_id, follower = follower_id, term = current_term, "Heartbeat sent");
                                        } else if resp.term > current_term {
                                            node.become_follower(resp.term);
                                        }
                                    }
                                }
                                Err(e) => {
                                    tracing::trace!(node_id, follower = follower_id, error = %e, "Failed to send heartbeat");
                                }
                            }
                        }
                    }
                }
            }
        });

        tasks.push(ticker_handle);
    }

    for task in tasks {
        let _ = task.await;
    }

    Ok(())
}