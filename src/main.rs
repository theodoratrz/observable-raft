pub mod raft {
    tonic::include_proto!("raft");
}

mod client;
mod log;
mod metrics;
mod metrics_server;
mod node;
mod server;
mod storage;
mod types;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::{interval, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(100);
const DEFAULT_PROPOSE_TIMEOUT_MS: u64 = 1000;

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

/// Everything needed to start one node.
#[derive(Clone, Debug)]
pub struct NodeConfig {
    pub id: u64,
    /// Every node in the cluster, including this one: id -> "host:port".
    pub peers: HashMap<u64, String>,
    pub bind_addr: SocketAddr,
    pub metrics_addr: SocketAddr,
    /// Where term, vote and log are persisted. `None` keeps them in memory
    /// only, which is unsafe across restarts.
    pub data_dir: Option<PathBuf>,
    pub propose_timeout: Duration,
}

/// A running node: its tasks, and a token that stops them.
pub struct RunningNode {
    pub tasks: Vec<JoinHandle<()>>,
    pub shutdown: CancellationToken,
}

impl RunningNode {
    pub async fn stop(self) {
        self.shutdown.cancel();
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

fn propose_timeout_from_env() -> Result<Duration, Box<dyn std::error::Error>> {
    let ms = match std::env::var("RAFT_PROPOSE_TIMEOUT_MS") {
        Ok(v) => v.parse()?,
        Err(_) => DEFAULT_PROPOSE_TIMEOUT_MS,
    };
    Ok(Duration::from_millis(ms))
}

/// Runs exactly one Raft node, wired up entirely from environment variables.
///
/// Env vars:
/// - RAFT_NODE_ID       (required) this node's numeric id
/// - RAFT_PEERS         (required) comma-separated "id=host:port" for every node in the cluster, including this one
/// - RAFT_BIND_ADDR     (default "0.0.0.0:50051") gRPC listen address
/// - RAFT_METRICS_ADDR  (default "0.0.0.0:9090")  Prometheus /metrics listen address
/// - RAFT_DATA_DIR      (optional) directory for persistent state; unset = in memory only
/// - RAFT_PROPOSE_TIMEOUT_MS (default 1000) how long Propose waits for a commit
async fn run_single_node() -> Result<(), Box<dyn std::error::Error>> {
    let node_id: u64 = std::env::var("RAFT_NODE_ID")?.parse()?;

    let peers_raw = std::env::var("RAFT_PEERS")
        .map_err(|_| "RAFT_PEERS must be set (comma-separated id=host:port list)")?;

    let peers: HashMap<u64, String> = peers_raw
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

    let config = NodeConfig {
        id: node_id,
        peers,
        bind_addr: std::env::var("RAFT_BIND_ADDR")
            .unwrap_or_else(|_| "0.0.0.0:50051".to_string())
            .parse()?,
        metrics_addr: std::env::var("RAFT_METRICS_ADDR")
            .unwrap_or_else(|_| "0.0.0.0:9090".to_string())
            .parse()?,
        data_dir: std::env::var("RAFT_DATA_DIR").ok().map(PathBuf::from),
        propose_timeout: propose_timeout_from_env()?,
    };

    tracing::info!(?config, "Starting single Raft node");
    let running = spawn_node(config)?;
    wait_for_shutdown_signal().await;
    tracing::info!(node_id, "Shutdown signal received, stopping");
    running.stop().await;
    Ok(())
}

/// Waits for SIGTERM (what Kubernetes sends on pod deletion) or Ctrl-C.
/// Without a handler, PID 1 in a container ignores SIGTERM and the kubelet
/// has to wait out the whole grace period before sending SIGKILL.
async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Runs a 3-node cluster inside a single process on localhost. Handy for
/// local development without Docker/Kubernetes. Set RAFT_DATA_DIR to persist
/// state under `$RAFT_DATA_DIR/node-<id>`.
async fn run_local_cluster() -> Result<(), Box<dyn std::error::Error>> {
    tracing::info!("Starting Raft cluster with 3 nodes...");

    let ids = [1u64, 2, 3];
    let addrs = ["127.0.0.1:50051", "127.0.0.1:50052", "127.0.0.1:50053"];
    let metrics_ports = [9090u16, 9091, 9092];
    let data_root = std::env::var("RAFT_DATA_DIR").ok().map(PathBuf::from);
    let propose_timeout = propose_timeout_from_env()?;

    let peers: HashMap<u64, String> = ids
        .iter()
        .zip(addrs.iter())
        .map(|(id, addr)| (*id, addr.to_string()))
        .collect();

    let mut running = Vec::new();
    for (i, id) in ids.iter().enumerate() {
        running.push(spawn_node(NodeConfig {
            id: *id,
            peers: peers.clone(),
            bind_addr: addrs[i].parse()?,
            metrics_addr: ([127, 0, 0, 1], metrics_ports[i]).into(),
            data_dir: data_root.as_ref().map(|d| d.join(format!("node-{id}"))),
            propose_timeout,
        })?);
    }

    wait_for_shutdown_signal().await;
    for node in running {
        node.stop().await;
    }
    Ok(())
}

/// Starts one node's gRPC server, metrics server and ticker.
pub fn spawn_node(config: NodeConfig) -> Result<RunningNode, Box<dyn std::error::Error>> {
    let mut nodes: Vec<u64> = config.peers.keys().copied().collect();
    nodes.sort();

    let node = match &config.data_dir {
        Some(dir) => node::Node::open(config.id, nodes.clone(), dir)?,
        None => {
            tracing::warn!(
                node_id = config.id,
                "RAFT_DATA_DIR not set: term, vote and log are kept in memory and lost on restart"
            );
            node::Node::new(config.id, nodes.clone())
        }
    };
    let node = Arc::new(Mutex::new(node));
    let replicate_now = Arc::new(Notify::new());
    let shutdown = CancellationToken::new();
    let mut tasks = vec![];

    let metrics_node = node.clone();
    let metrics_addr = config.metrics_addr;
    let token = shutdown.clone();
    tasks.push(tokio::spawn(async move {
        if let Err(e) =
            metrics_server::start_metrics_server(metrics_node, metrics_addr, token).await
        {
            tracing::error!(error = %e, "Metrics server error");
        }
    }));

    let server_node = node.clone();
    let bind_addr = config.bind_addr;
    let notify = replicate_now.clone();
    let token = shutdown.clone();
    let propose_timeout = config.propose_timeout;
    tasks.push(tokio::spawn(async move {
        if let Err(e) =
            server::start_server(server_node, bind_addr, notify, propose_timeout, token).await
        {
            tracing::error!(error = %e, "gRPC server error");
        }
    }));

    tasks.push(spawn_ticker(
        node,
        config.id,
        nodes,
        config.peers,
        replicate_now,
        shutdown.clone(),
    ));

    Ok(RunningNode { tasks, shutdown })
}

/// Spawns the per-node tick loop: drives election timeouts every
/// HEARTBEAT_INTERVAL, and immediately when a Propose wakes it. After each
/// tick it wakes one sender task per peer, which sends RequestVote while
/// this node is a candidate and AppendEntries (entries or an empty
/// heartbeat) while it is leader.
///
/// Each peer has its own task and every RPC has a deadline (client::RPC_DEADLINE),
/// so a slow or unreachable peer only delays its own RPCs. The first
/// version sent to peers one at a time with no deadline. The pre-fix chaos
/// runs (results/chaos/*-prefix-*) measured the cost. With one node
/// partitioned for 30s, the other two had no leader for about 52s: both
/// candidates waited on a RequestVote to the unreachable node. With a 200ms
/// delay on one follower, write p99 rose to about 200ms because the healthy
/// follower's AppendEntries waited behind the slow one.
fn spawn_ticker(
    node: Arc<Mutex<node::Node>>,
    node_id: u64,
    nodes_list: Vec<u64>,
    addrs_map: HashMap<u64, String>,
    replicate_now: Arc<Notify>,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            _ = shutdown.cancelled() => return,
        }

        tracing::info!(node_id, "Node ticker starting");

        let (ticks, _) = tokio::sync::watch::channel(());
        // Dropped on return, which aborts the peer tasks.
        let mut peers = tokio::task::JoinSet::new();
        for peer_id in nodes_list.iter().copied().filter(|id| *id != node_id) {
            let Some(addr) = addrs_map.get(&peer_id) else {
                continue;
            };
            peers.spawn(peer_sender(
                node.clone(),
                node_id,
                peer_id,
                format!("http://{addr}"),
                ticks.subscribe(),
            ));
        }

        let mut interval = interval(HEARTBEAT_INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = interval.tick() => {}
                _ = replicate_now.notified() => {}
            }

            let (is_candidate, current_term) = {
                let mut node = node.lock().unwrap();
                node.tick();
                (
                    node.role() == crate::types::Role::Candidate,
                    node.current_term(),
                )
            };
            if is_candidate {
                tracing::info!(node_id, current_term, "Candidate sending RequestVote");
            }
            ticks.send_replace(());
        }
    })
}

/// Sends this node's RPCs to one peer, one at a time, each time the ticker
/// ticks. Ticks that arrive while an RPC is in flight are merged into one.
async fn peer_sender(
    node: Arc<Mutex<node::Node>>,
    node_id: u64,
    peer_id: u64,
    addr: String,
    mut ticks: tokio::sync::watch::Receiver<()>,
) {
    let mut client = client::RaftClient::new();
    let metrics = node.lock().unwrap().metrics().cloned();

    while ticks.changed().await.is_ok() {
        enum Rpc {
            Vote(crate::raft::RequestVote),
            Append(crate::raft::AppendEntries),
        }
        let rpc = {
            let node = node.lock().unwrap();
            if node.role() == crate::types::Role::Candidate {
                Rpc::Vote(crate::raft::RequestVote {
                    term: node.current_term(),
                    candidate_id: node_id,
                    last_log_index: node.last_log_index(),
                    last_log_term: node.last_log_term(),
                })
            } else if let Some(req) = node.build_append_entries_for(peer_id) {
                Rpc::Append(req)
            } else {
                continue; // follower: nothing to send
            }
        };

        let start = Instant::now();
        match rpc {
            Rpc::Vote(req) => {
                let term = req.term;
                let result = client.request_vote(peer_id, &addr, req).await;
                if let Some(m) = &metrics {
                    m.observe_peer_rpc(
                        peer_id,
                        "request_vote",
                        start.elapsed().as_secs_f64(),
                        result.is_err(),
                    );
                }
                match result {
                    Ok(resp) => {
                        let mut node = node.lock().unwrap();
                        if resp.vote_granted {
                            node.record_vote(peer_id, term);
                        } else if resp.term > node.current_term() {
                            node.become_follower(resp.term);
                        }
                    }
                    Err(e) => {
                        tracing::trace!(node_id, follower = peer_id, error = %e, "Failed to request vote");
                    }
                }
            }
            Rpc::Append(req) => {
                let result = client.append_entries(peer_id, &addr, req.clone()).await;
                if let Some(m) = &metrics {
                    m.observe_peer_rpc(
                        peer_id,
                        "append_entries",
                        start.elapsed().as_secs_f64(),
                        result.is_err(),
                    );
                }
                match result {
                    Ok(resp) => {
                        node.lock()
                            .unwrap()
                            .handle_append_entries_response(peer_id, &req, &resp);
                    }
                    Err(e) => {
                        tracing::debug!(node_id, follower = peer_id, error = %e, "AppendEntries failed");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod cluster_tests {
    //! End-to-end tests: three real nodes in this process, talking gRPC over
    //! localhost, each persisting to its own temp directory.

    use super::*;
    use crate::raft::raft_service_client::RaftServiceClient;
    use crate::raft::{ProposeRequest, ProposeResult, StatusRequest, StatusResponse};
    use crate::storage::test_util::TempDir;
    use tonic::transport::Channel;

    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    struct TestCluster {
        configs: Vec<NodeConfig>,
        running: HashMap<u64, RunningNode>,
        _dirs: Vec<TempDir>,
        _black_hole: Option<JoinHandle<()>>,
    }

    /// Accepts TCP connections on `port` and never answers on them, like a
    /// peer behind a firewall that drops its replies.
    fn black_hole(port: u16) -> JoinHandle<()> {
        let listener = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
        listener.set_nonblocking(true).unwrap();
        tokio::spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        })
    }

    impl TestCluster {
        fn start() -> Self {
            Self::start_with(None)
        }

        /// Starts nodes 1-3, except `black_hole`, whose address answers
        /// nothing.
        fn start_with(black_hole_id: Option<u64>) -> Self {
            // Node logs go to the test's captured output, shown only when
            // the test fails.
            let _ = tracing_subscriber::fmt()
                .with_test_writer()
                .with_ansi(false)
                .try_init();
            let ids = [1u64, 2, 3];
            let grpc: Vec<u16> = ids.iter().map(|_| free_port()).collect();
            let peers: HashMap<u64, String> = ids
                .iter()
                .zip(&grpc)
                .map(|(id, port)| (*id, format!("127.0.0.1:{port}")))
                .collect();
            let dirs: Vec<TempDir> = ids
                .iter()
                .map(|id| TempDir::new(&format!("cluster-{id}")))
                .collect();
            let configs: Vec<NodeConfig> = ids
                .iter()
                .enumerate()
                .map(|(i, id)| NodeConfig {
                    id: *id,
                    peers: peers.clone(),
                    bind_addr: format!("127.0.0.1:{}", grpc[i]).parse().unwrap(),
                    metrics_addr: format!("127.0.0.1:{}", free_port()).parse().unwrap(),
                    data_dir: Some(dirs[i].path().to_path_buf()),
                    propose_timeout: Duration::from_secs(2),
                })
                .collect();
            let running = configs
                .iter()
                .filter(|c| Some(c.id) != black_hole_id)
                .map(|c| (c.id, spawn_node(c.clone()).unwrap()))
                .collect();
            let _black_hole = black_hole_id.map(|id| {
                let i = ids.iter().position(|x| *x == id).unwrap();
                black_hole(grpc[i])
            });
            Self {
                configs,
                running,
                _dirs: dirs,
                _black_hole,
            }
        }

        fn config(&self, id: u64) -> &NodeConfig {
            self.configs.iter().find(|c| c.id == id).unwrap()
        }

        async fn client(&self, id: u64) -> Option<RaftServiceClient<Channel>> {
            let url = format!("http://{}", self.config(id).bind_addr);
            RaftServiceClient::connect(url).await.ok()
        }

        async fn status(&self, id: u64) -> Option<StatusResponse> {
            let mut c = self.client(id).await?;
            c.get_status(StatusRequest {})
                .await
                .ok()
                .map(|r| r.into_inner())
        }

        /// Waits until a running node reports itself leader.
        async fn wait_for_leader(&self) -> u64 {
            let deadline = Instant::now() + Duration::from_secs(15);
            while Instant::now() < deadline {
                for id in self.running.keys() {
                    if let Some(s) = self.status(*id).await {
                        if s.role == "leader" {
                            return *id;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("no leader elected within 15s");
        }

        async fn propose(&self, id: u64, cmd: &[u8]) -> crate::raft::ProposeResponse {
            let mut c = self.client(id).await.expect("connect");
            c.propose(ProposeRequest {
                command: cmd.to_vec(),
            })
            .await
            .expect("propose rpc")
            .into_inner()
        }

        async fn wait_for_commit(&self, id: u64, index: u64) {
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                if let Some(s) = self.status(id).await {
                    if s.commit_index >= index {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            panic!("node {id} did not reach commit index {index}");
        }

        async fn stop_all(mut self) {
            for (_, node) in self.running.drain() {
                node.stop().await;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn writes_commit_on_all_nodes_and_survive_a_follower_restart() {
        let mut cluster = TestCluster::start();
        let leader = cluster.wait_for_leader().await;

        let mut last_index = 0;
        for i in 0..20 {
            let resp = cluster.propose(leader, format!("w{i}").as_bytes()).await;
            assert_eq!(resp.result(), ProposeResult::ProposeOk, "write {i}");
            assert!(resp.index > last_index);
            last_index = resp.index;
        }
        for id in [1, 2, 3] {
            cluster.wait_for_commit(id, last_index).await;
        }

        // A follower refuses writes and points at the leader.
        let follower = [1, 2, 3].into_iter().find(|id| *id != leader).unwrap();
        let resp = cluster.propose(follower, b"wrong-node").await;
        assert_eq!(resp.result(), ProposeResult::ProposeNotLeader);
        assert!(resp.has_leader);
        assert_eq!(resp.leader_id, leader);

        // Stop the follower; the remaining two still form a majority.
        let before = cluster.status(follower).await.unwrap();
        cluster.running.remove(&follower).unwrap().stop().await;
        for i in 0..5 {
            let resp = cluster.propose(leader, format!("x{i}").as_bytes()).await;
            assert_eq!(resp.result(), ProposeResult::ProposeOk);
            last_index = resp.index;
        }

        // Restart it from the same data directory: its log and term must come
        // back from disk, then it catches up on what it missed.
        let restarted = spawn_node(cluster.config(follower).clone()).unwrap();
        cluster.running.insert(follower, restarted);
        let after = {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(s) = cluster.status(follower).await {
                    break s;
                }
                assert!(Instant::now() < deadline, "restarted node never answered");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        assert!(after.last_log_index >= before.last_log_index);
        assert!(after.current_term >= before.current_term);
        cluster.wait_for_commit(follower, last_index).await;

        cluster.stop_all().await;
    }

    /// One peer accepts connections and never answers. The other two must
    /// still elect a leader and commit every write within the propose
    /// timeout. With sequential sends and no deadline, the leader waited on
    /// the silent peer and stopped sending heartbeats to the healthy one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_silent_peer_does_not_stall_the_other_two() {
        let cluster = TestCluster::start_with(Some(3));
        let leader = cluster.wait_for_leader().await;
        let follower = if leader == 1 { 2 } else { 1 };

        let mut last_index = 0;
        for i in 0..50 {
            let resp = cluster.propose(leader, format!("w{i}").as_bytes()).await;
            assert_eq!(resp.result(), ProposeResult::ProposeOk, "write {i}");
            last_index = resp.index;
        }
        cluster.wait_for_commit(follower, last_index).await;

        // Leadership stayed put: the follower kept hearing from the leader.
        let s = cluster.status(leader).await.unwrap();
        assert_eq!(s.role, "leader");
        cluster.stop_all().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn peer_client_drops_its_channel_after_a_failure_and_reconnects() {
        let mut cluster = TestCluster::start();
        let config = cluster.config(1).clone();
        let addr = format!("http://{}", config.bind_addr);
        // A stale term: the peer answers but refuses the vote.
        let vote = || crate::raft::RequestVote {
            term: 0,
            candidate_id: 99,
            last_log_index: 0,
            last_log_term: 0,
        };
        let mut peers = client::RaftClient::new();

        async fn until_ok(
            peers: &mut client::RaftClient,
            addr: &str,
            req: crate::raft::RequestVote,
        ) {
            let deadline = Instant::now() + Duration::from_secs(5);
            while peers.request_vote(1, addr, req.clone()).await.is_err() {
                assert!(Instant::now() < deadline, "peer never answered");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        until_ok(&mut peers, &addr, vote()).await;
        assert!(peers.has_channel(1));

        cluster.running.remove(&1).unwrap().stop().await;
        assert!(peers.request_vote(1, &addr, vote()).await.is_err());
        assert!(!peers.has_channel(1), "channel kept after a failed RPC");

        cluster.running.insert(1, spawn_node(config).unwrap());
        until_ok(&mut peers, &addr, vote()).await;
        assert!(peers.has_channel(1));

        cluster.stop_all().await;
    }

    /// A peer that never completes the connect is given up on after the
    /// connect timeout, well inside the RPC deadline.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connect_to_a_silent_address_times_out() {
        // A listener with a full accept backlog that is never accepted from
        // still completes the TCP handshake, so use an address that drops
        // SYNs instead: a non-routable TEST-NET-1 address.
        let mut peers = client::RaftClient::new();
        let start = Instant::now();
        let vote = crate::raft::RequestVote {
            term: 0,
            candidate_id: 99,
            last_log_index: 0,
            last_log_term: 0,
        };
        let result = peers.request_vote(1, "http://192.0.2.1:50051", vote).await;
        assert!(result.is_err());
        assert!(!peers.has_channel(1));
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "took {:?}",
            start.elapsed()
        );
    }

    /// A listener that accepts TCP connections and never answers, like a
    /// peer behind a partition that drops packets on an established
    /// connection. Returns its address and the number of accepted
    /// connections.
    fn counting_black_hole() -> (String, Arc<std::sync::atomic::AtomicUsize>, JoinHandle<()>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = accepted.clone();
        let task = tokio::spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                held.push(socket);
            }
        });
        (addr, accepted, task)
    }

    /// Fix C: RPCs on a connection that never answers expire; the channel
    /// is kept through fewer than DEADLINE_EXPIRIES_BEFORE_RECONNECT
    /// expiries in a row and replaced by a new connection after that many.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn channel_to_a_blackholed_peer_is_replaced_after_consecutive_expiries() {
        use std::sync::atomic::Ordering::SeqCst;
        let (addr, accepted, hole) = counting_black_hole();
        let mut peers = client::RaftClient::new();
        let vote = crate::raft::RequestVote {
            term: 0,
            candidate_id: 99,
            last_log_index: 0,
            last_log_term: 0,
        };

        for i in 1..client::DEADLINE_EXPIRIES_BEFORE_RECONNECT {
            let start = Instant::now();
            assert!(peers.request_vote(1, &addr, vote.clone()).await.is_err());
            assert!(start.elapsed() < client::RPC_DEADLINE + Duration::from_millis(100));
            assert!(peers.has_channel(1), "channel dropped after {i} expiries");
        }
        assert_eq!(accepted.load(SeqCst), 1);

        assert!(peers.request_vote(1, &addr, vote.clone()).await.is_err());
        assert!(!peers.has_channel(1), "channel kept after the limit");

        // The next RPC opens a new connection.
        assert!(peers.request_vote(1, &addr, vote).await.is_err());
        assert_eq!(accepted.load(SeqCst), 2);
        hole.abort();
    }

    /// Fix C: with no RPC deadline at all, HTTP/2 keepalive alone fails a
    /// connection to a peer that has stopped answering.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn keepalive_fails_a_connection_to_a_silent_peer() {
        let (addr, _accepted, hole) = counting_black_hole();
        let channel = client::connect_channel(&addr).await.unwrap();
        let mut raw = RaftServiceClient::new(channel);
        let vote = crate::raft::RequestVote {
            term: 0,
            candidate_id: 99,
            last_log_index: 0,
            last_log_term: 0,
        };
        let start = Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(10), raw.request_vote_rpc(vote))
            .await
            .expect("RPC still pending after 10s: keepalive did not fire");
        assert!(result.is_err());
        // Interval 1s + timeout 1s, with slack.
        assert!(
            start.elapsed() < Duration::from_secs(4),
            "took {:?}",
            start.elapsed()
        );
        hole.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn new_leader_is_elected_after_leader_stops() {
        let mut cluster = TestCluster::start();
        let old_leader = cluster.wait_for_leader().await;
        let committed = cluster.propose(old_leader, b"before").await;
        assert_eq!(committed.result(), ProposeResult::ProposeOk);

        cluster.running.remove(&old_leader).unwrap().stop().await;
        let new_leader = cluster.wait_for_leader().await;
        assert_ne!(new_leader, old_leader);

        // The new leader holds the entry committed under the old one, and
        // accepts writes.
        let resp = cluster.propose(new_leader, b"after").await;
        assert_eq!(resp.result(), ProposeResult::ProposeOk);
        assert!(resp.index > committed.index);
        cluster.wait_for_commit(new_leader, resp.index).await;

        cluster.stop_all().await;
    }
}
