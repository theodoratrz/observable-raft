pub mod election;
pub mod replication;

use std::io;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::log::Log;
use crate::metrics::RaftMetrics;
use crate::raft::{AppendEntries, AppendEntriesResponse, RequestVote, RequestVoteResponse};
use crate::storage::{HardState, MetaFile, SyncObserver};
use crate::types::*;
use election::VoteState;
use rand::Rng;
use replication::ReplicationState;
use tokio::sync::watch;

/// Most entries sent in one AppendEntries RPC.
pub const MAX_ENTRIES_PER_APPEND: u64 = 256;

/// One Raft node's state machine. No network I/O: the gRPC server and the
/// ticker in `main.rs` drive it. With a data directory attached
/// (`Node::open`), `current_term`, `voted_for` and the log are fsync'd before
/// any method that changes them returns.
#[derive(Debug)]
pub struct Node {
    id: NodeId,
    current_term: Term,
    role: Role,
    voted_for: Option<NodeId>,
    commit_index: u64,
    last_heartbeat: Instant,
    election_timeout: Duration,
    /// Set by new_with_timeout (tests). Otherwise every reset of the
    /// election timer draws a new random timeout (Raft §5.2).
    fixed_election_timeout: bool,
    log: Log,
    vote_state: Option<VoteState>,
    nodes: Vec<NodeId>,
    replication_state: Option<ReplicationState>,
    metrics: Option<RaftMetrics>,
    leader_id: Option<NodeId>,
    meta: Option<MetaFile>,
    /// Bumped whenever commit_index, role or term changes, so a pending
    /// Propose can wake up and re-check its entry.
    changes: watch::Sender<u64>,
}

/// Why the election timer was restarted (logged with the drawn timeout).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimerReset {
    /// AppendEntries from the current leader.
    Heartbeat,
    VoteGranted,
    Candidate,
    Leader,
}

const ELECTION_TIMEOUT_MIN_MS: u64 = 300;
const ELECTION_TIMEOUT_MAX_MS: u64 = 600;

fn random_election_timeout() -> Duration {
    Duration::from_millis(
        rand::thread_rng().gen_range(ELECTION_TIMEOUT_MIN_MS..ELECTION_TIMEOUT_MAX_MS),
    )
}

/// Check-quorum (Raft thesis §6.2): a leader that has not heard from a
/// majority within this window steps down, so clients stop waiting on it.
/// It is the longest election timeout, not the leader's own random draw: by
/// then any follower cut off from it has stood for election, and a shorter
/// window would make a leader with a slow but working link (200ms each way
/// in the slow-leader scenario) step down for nothing.
const CHECK_QUORUM_WINDOW: Duration = Duration::from_millis(ELECTION_TIMEOUT_MAX_MS);

/// fsyncs slower than this are also logged with their exact duration
/// (the histogram only says which bucket they fell in).
const SLOW_FSYNC: Duration = Duration::from_millis(250);

fn fsync_observer(id: NodeId, histogram: prometheus::HistogramVec) -> SyncObserver {
    SyncObserver::new(move |op, call, elapsed| {
        histogram
            .with_label_values(&[op, call])
            .observe(elapsed.as_secs_f64());
        if elapsed > SLOW_FSYNC {
            tracing::warn!(
                node_id = id,
                op,
                call,
                seconds = elapsed.as_secs_f64(),
                "Slow fsync"
            );
        }
    })
}

impl Node {
    /// A node whose state lives only in memory.
    pub fn new(id: NodeId, nodes: Vec<NodeId>) -> Self {
        Self::build(id, nodes, None, Log::new(), None)
    }

    #[allow(dead_code)]
    pub fn new_with_timeout(id: NodeId, nodes: Vec<NodeId>, election_timeout: Duration) -> Self {
        Self::build(id, nodes, Some(election_timeout), Log::new(), None)
    }

    /// A node whose term, vote and log are persisted in `dir`. Restores
    /// whatever a previous run stored there.
    pub fn open(id: NodeId, nodes: Vec<NodeId>, dir: &Path) -> io::Result<Self> {
        let (meta, hard_state) = MetaFile::open(dir)?;
        let log = Log::open(dir)?;
        tracing::info!(
            node_id = id,
            term = hard_state.term,
            voted_for = ?hard_state.voted_for,
            log_entries = log.last_index(),
            dir = %dir.display(),
            "Restored persistent Raft state"
        );
        let mut node = Self::build(id, nodes, None, log, Some(meta));
        node.current_term = hard_state.term;
        node.voted_for = hard_state.voted_for;
        Ok(node)
    }

    fn build(
        id: NodeId,
        nodes: Vec<NodeId>,
        fixed_election_timeout: Option<Duration>,
        mut log: Log,
        mut meta: Option<MetaFile>,
    ) -> Self {
        let (changes, _) = watch::channel(0);
        let metrics = RaftMetrics::new(id).ok();
        if let Some(m) = &metrics {
            let observer = fsync_observer(id, m.fsync_seconds.clone());
            log.set_sync_observer(observer.clone());
            if let Some(meta) = &mut meta {
                meta.set_sync_observer(observer);
            }
        }
        Self {
            id,
            current_term: 0,
            role: Role::Follower,
            voted_for: None,
            commit_index: 0,
            last_heartbeat: Instant::now(),
            election_timeout: fixed_election_timeout.unwrap_or_else(random_election_timeout),
            fixed_election_timeout: fixed_election_timeout.is_some(),
            log,
            vote_state: None,
            nodes,
            replication_state: None,
            metrics,
            leader_id: None,
            meta,
            changes,
        }
    }

    // Getters
    #[allow(dead_code)]
    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn current_term(&self) -> Term {
        self.current_term
    }

    pub fn role(&self) -> Role {
        self.role
    }

    #[allow(dead_code)]
    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn last_log_index(&self) -> u64 {
        self.log.last_index()
    }

    pub fn last_log_term(&self) -> Term {
        self.log.last_term()
    }

    pub fn term_at(&self, index: u64) -> Option<Term> {
        self.log.term_at(index)
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn metrics(&self) -> Option<&RaftMetrics> {
        self.metrics.as_ref()
    }

    /// Receiver that changes whenever commit_index, role or term changes.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }

    fn notify_change(&self) {
        self.changes.send_modify(|v| *v = v.wrapping_add(1));
    }

    /// Copies node state into the gauges. Called at scrape time so the
    /// gauges can never drift from the state they describe.
    pub fn refresh_gauges(&self) {
        if let Some(m) = &self.metrics {
            m.current_term.set(self.current_term as i64);
            m.is_leader.set(i64::from(self.is_leader()));
            m.leader_known.set(i64::from(self.leader_id.is_some()));
            m.leader_id.set(self.leader_id.unwrap_or(0) as i64);
            m.commit_index.set(self.commit_index as i64);
            m.last_log_index.set(self.log.last_index() as i64);
        }
    }

    /// Snapshot of this node's view of the cluster, used by the client-facing
    /// GetStatus RPC (role, term, commit index, and known leader).
    pub fn status(&self) -> crate::raft::StatusResponse {
        crate::raft::StatusResponse {
            node_id: self.id,
            role: match self.role {
                Role::Follower => "follower".to_string(),
                Role::Candidate => "candidate".to_string(),
                Role::Leader => "leader".to_string(),
            },
            current_term: self.current_term,
            commit_index: self.commit_index,
            last_log_index: self.log.last_index(),
            has_leader: self.leader_id.is_some(),
            leader_id: self.leader_id.unwrap_or(0),
        }
    }

    // Persistence

    /// Sets currentTerm/votedFor, writing them to disk first when a data
    /// directory is attached.
    fn set_hard_state(&mut self, term: Term, voted_for: Option<NodeId>) {
        if term == self.current_term && voted_for == self.voted_for {
            return;
        }
        if let Some(meta) = &self.meta {
            let start = Instant::now();
            meta.save(HardState { term, voted_for })
                .expect("failed to persist term/vote; stopping rather than risk voting twice");
            self.observe_storage("meta", start);
        }
        self.current_term = term;
        self.voted_for = voted_for;
    }

    fn observe_storage(&self, op: &str, start: Instant) {
        if let Some(m) = &self.metrics {
            m.storage_sync_seconds
                .with_label_values(&[op])
                .observe(start.elapsed().as_secs_f64());
        }
    }

    fn append_to_log(&mut self, batch: Vec<(Term, Vec<u8>)>) -> u64 {
        let start = Instant::now();
        let last = self.log.append_batch(batch);
        self.observe_storage("append", start);
        last
    }

    // Role transitions
    pub fn become_candidate(&mut self) {
        self.set_hard_state(self.current_term + 1, Some(self.id));
        self.role = Role::Candidate;
        self.vote_state = Some(VoteState::new(self.id, self.nodes.clone()));
        self.replication_state = None;
        self.leader_id = None;
        self.reset_election_timer(TimerReset::Candidate);
        self.notify_change();
        if self.vote_state.as_ref().is_some_and(|v| v.is_winner()) {
            // Single-node cluster.
            self.become_leader();
        }
    }

    pub fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.reset_election_timer(TimerReset::Leader);
        self.vote_state = None;
        self.replication_state = Some(ReplicationState::new(&self.nodes, self.log.last_index()));
        self.leader_id = Some(self.id);

        // A leader may only count replicas for entries from its own term
        // (Raft §5.4.2), so it appends an empty entry right away. Once that
        // commits, every earlier entry is committed too, without waiting for
        // the next client write.
        let term = self.current_term;
        self.append_to_log(vec![(term, Vec::new())]);

        if let Some(metrics) = &self.metrics {
            metrics.elections_won.inc();
        }
        tracing::info!(node_id = self.id, term, "Node became leader");
        self.notify_change();
        self.advance_commit_index();
    }

    /// Steps down. Clears the vote only when `term` is newer: resetting
    /// votedFor within the same term would let this node vote twice.
    pub fn become_follower(&mut self, term: Term) {
        if self.role != Role::Follower || term > self.current_term {
            // The election timer is not restarted here: what is left of it
            // is how long this node waits before it can stand itself.
            let remaining = self
                .election_timeout
                .saturating_sub(self.last_heartbeat.elapsed());
            tracing::info!(
                node_id = self.id,
                from = ?self.role,
                old_term = self.current_term,
                term,
                election_timeout_ms = self.election_timeout.as_millis() as u64,
                timer_remaining_ms = remaining.as_millis() as u64,
                "Stepping down to follower"
            );
        }
        if term > self.current_term {
            self.set_hard_state(term, None);
        }
        self.role = Role::Follower;
        self.vote_state = None;
        self.replication_state = None;
        self.leader_id = None;
        self.notify_change();
    }

    // State checks
    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    pub fn election_timeout_expired(&self) -> bool {
        self.last_heartbeat.elapsed() >= self.election_timeout
    }

    /// Restarts the election timer with a new random timeout. Drawing the
    /// timeout once per node, as the first version did, let two nodes whose
    /// timeouts fell in the same 100ms tick time out together after every
    /// split vote: a 3-node test cluster with the leader stopped went 15s
    /// without a leader, both survivors starting a new term every 600ms.
    ///
    /// Every timeout that can start an election is logged: the draw on
    /// becoming candidate or leader and on granting a vote, and for a
    /// follower the last draw, when it expires (see `tick`). Draws on each
    /// AppendEntries are not logged one by one: a follower makes ten a
    /// second and each is replaced by the next.
    pub fn reset_election_timeout(&mut self) {
        self.reset_election_timer(TimerReset::Heartbeat);
    }

    fn reset_election_timer(&mut self, reason: TimerReset) {
        self.last_heartbeat = Instant::now();
        if !self.fixed_election_timeout {
            self.election_timeout = random_election_timeout();
        }
        if reason != TimerReset::Heartbeat {
            tracing::info!(
                node_id = self.id,
                term = self.current_term,
                reason = ?reason,
                election_timeout_ms = self.election_timeout.as_millis() as u64,
                "Election timeout drawn"
            );
        }
    }

    // Main tick loop
    pub fn tick(&mut self) {
        match self.role {
            Role::Leader => self.check_quorum(),
            Role::Follower | Role::Candidate => {
                if self.election_timeout_expired() {
                    tracing::info!(
                        node_id = self.id,
                        role = ?self.role,
                        term = self.current_term,
                        election_timeout_ms = self.election_timeout.as_millis() as u64,
                        elapsed_ms = self.last_heartbeat.elapsed().as_millis() as u64,
                        "Election timeout expired"
                    );
                    self.become_candidate();
                }
            }
        }
    }

    fn check_quorum_window(&self) -> Duration {
        if self.fixed_election_timeout {
            self.election_timeout
        } else {
            CHECK_QUORUM_WINDOW
        }
    }

    /// Leader: steps down (same term) if fewer than a majority, itself
    /// included, answered an AppendEntries within the check-quorum window.
    /// Pending proposals then fail with leadership lost at once instead of
    /// timing out, and the node answers NOT_LEADER with no leader known.
    fn check_quorum(&mut self) {
        let window = self.check_quorum_window();
        let Some(repl) = &self.replication_state else {
            return;
        };
        let heard = self
            .nodes
            .iter()
            .enumerate()
            .filter(|(i, id)| **id == self.id || repl.heard_within(*i, window))
            .count();
        let majority = self.nodes.len() / 2 + 1;
        if heard >= majority {
            return;
        }
        tracing::warn!(
            node_id = self.id,
            term = self.current_term,
            heard,
            majority,
            window_ms = window.as_millis() as u64,
            "Check-quorum: no majority heard, stepping down"
        );
        if let Some(metrics) = &self.metrics {
            metrics.check_quorum_step_downs.inc();
        }
        self.become_follower(self.current_term);
    }

    // Client writes

    /// Appends a client command to the leader's log (durably). Returns
    /// `(index, term)`, or `None` if this node is not the leader.
    pub fn propose(&mut self, command: Vec<u8>) -> Option<(u64, Term)> {
        if !self.is_leader() {
            return None;
        }
        let term = self.current_term;
        let index = self.append_to_log(vec![(term, command)]);
        // Covers a single-node cluster; otherwise a no-op until followers ack.
        self.advance_commit_index();
        Some((index, term))
    }

    // RPC Handlers
    pub fn handle_request_vote(&mut self, req: &RequestVote) -> RequestVoteResponse {
        if req.term < self.current_term {
            return RequestVoteResponse {
                term: self.current_term,
                vote_granted: false,
            };
        }

        if req.term > self.current_term {
            self.become_follower(req.term);
        }

        let can_vote = self.voted_for.is_none() || self.voted_for == Some(req.candidate_id);

        let log_ok = req.last_log_term > self.last_log_term()
            || (req.last_log_term == self.last_log_term()
                && req.last_log_index >= self.last_log_index());

        if can_vote && log_ok {
            // Persisted before the reply leaves this function.
            self.set_hard_state(self.current_term, Some(req.candidate_id));
            self.reset_election_timer(TimerReset::VoteGranted);
            RequestVoteResponse {
                term: self.current_term,
                vote_granted: true,
            }
        } else {
            RequestVoteResponse {
                term: self.current_term,
                vote_granted: false,
            }
        }
    }

    pub fn handle_append_entries(&mut self, req: &AppendEntries) -> AppendEntriesResponse {
        if req.term < self.current_term {
            return self.append_response(false);
        }

        if req.term > self.current_term {
            self.become_follower(req.term);
        } else if self.role != Role::Follower {
            // Same term: another node already won this term's election and
            // is sending valid heartbeats/entries. Step down without
            // bumping the term.
            self.role = Role::Follower;
            self.vote_state = None;
            self.replication_state = None;
            self.notify_change();
        }

        self.leader_id = Some(req.leader_id);
        self.reset_election_timeout();

        if !self.log.contains(req.prev_log_index, req.prev_log_term) {
            return self.append_response(false);
        }

        // Skip entries we already hold, truncate at the first conflict, and
        // append the rest. A repeated or reordered RPC therefore never
        // duplicates entries or removes ones that match.
        let mut to_append = Vec::new();
        for (offset, entry) in req.entries.iter().enumerate() {
            let index = req.prev_log_index + 1 + offset as u64;
            if to_append.is_empty() {
                match self.log.term_at(index) {
                    Some(term) if term == entry.term => continue,
                    Some(_) => {
                        let start = Instant::now();
                        self.log.truncate_from(index);
                        self.observe_storage("truncate", start);
                    }
                    None => {}
                }
            }
            to_append.push((entry.term, entry.command.clone()));
        }
        if !to_append.is_empty() {
            self.append_to_log(to_append);
        }

        // Only entries confirmed by this RPC may be marked committed; anything
        // after them could still be a stale entry from an older term.
        let last_new_index = req.prev_log_index + req.entries.len() as u64;
        if req.leader_commit > self.commit_index {
            let new_commit = std::cmp::min(req.leader_commit, last_new_index);
            if new_commit > self.commit_index {
                self.commit_index = new_commit;
                self.notify_change();
            }
        }

        self.append_response(true)
    }

    fn append_response(&self, success: bool) -> AppendEntriesResponse {
        AppendEntriesResponse {
            term: self.current_term,
            success,
            last_log_index: self.log.last_index(),
        }
    }

    /// Leader: processes a follower's reply to `req`.
    pub fn handle_append_entries_response(
        &mut self,
        follower_id: NodeId,
        req: &AppendEntries,
        resp: &AppendEntriesResponse,
    ) {
        if resp.term > self.current_term {
            self.become_follower(resp.term);
            return;
        }
        if !self.is_leader() || req.term != self.current_term {
            return; // stale reply from an earlier term
        }
        if let Some(repl) = &mut self.replication_state {
            if let Some(idx) = repl.get_node_index(follower_id, &self.nodes) {
                repl.heard_from(idx);
            }
        }
        if resp.success {
            let matched = req.prev_log_index + req.entries.len() as u64;
            self.record_append_entries_success(follower_id, matched);
            if let Some(metrics) = &self.metrics {
                metrics.heartbeats_sent.inc();
            }
            self.advance_commit_index();
        } else {
            self.record_append_entries_failure(follower_id, Some(resp.last_log_index));
        }
    }

    /// Leader: commits the highest index stored on a majority whose entry is
    /// from the current term.
    fn advance_commit_index(&mut self) {
        let Some(repl) = &self.replication_state else {
            return;
        };
        let majority = self.nodes.len() / 2 + 1;
        let mut new_commit = self.commit_index;
        for n in (self.commit_index + 1..=self.log.last_index()).rev() {
            match self.log.term_at(n) {
                Some(t) if t == self.current_term => {}
                // Terms never decrease along the log, so nothing lower is
                // from the current term either.
                _ => break,
            }
            let replicas = self
                .nodes
                .iter()
                .enumerate()
                .filter(|(i, id)| **id == self.id || repl.match_index_for(*i) >= n)
                .count();
            if replicas >= majority {
                new_commit = n;
                break;
            }
        }
        if new_commit > self.commit_index {
            self.commit_index = new_commit;
            self.notify_change();
        }
    }

    /// Candidate: `voter` granted its vote in `term`.
    pub fn record_vote(&mut self, voter: NodeId, term: Term) {
        if self.role != Role::Candidate || term != self.current_term {
            return;
        }
        if let Some(vote_state) = &mut self.vote_state {
            vote_state.record_vote(voter);
            if let Some(metrics) = &self.metrics {
                metrics.votes_received.inc();
            }
            tracing::debug!(
                node_id = self.id,
                votes = vote_state.votes_received(),
                "Vote recorded"
            );
            if vote_state.is_winner() {
                self.become_leader();
            }
        }
    }

    /// Leader: the next AppendEntries for `follower_id`, carrying up to
    /// MAX_ENTRIES_PER_APPEND entries from its next_index (none if it is up
    /// to date, which makes it a heartbeat).
    pub fn build_append_entries_for(&self, follower_id: NodeId) -> Option<AppendEntries> {
        if !self.is_leader() {
            return None;
        }

        let repl = self.replication_state.as_ref()?;
        let follower_idx = repl.get_node_index(follower_id, &self.nodes)?;

        let next_idx = repl.next_index_for(follower_idx).max(1);
        let prev_log_index = next_idx - 1;
        let prev_log_term = self.log.term_at(prev_log_index).unwrap_or(0);

        let last = self
            .log
            .last_index()
            .min(prev_log_index + MAX_ENTRIES_PER_APPEND);
        let entries = (next_idx..=last)
            .filter_map(|i| self.log.get(i).cloned())
            .collect();

        Some(AppendEntries {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit: self.commit_index,
        })
    }

    pub fn record_append_entries_success(&mut self, follower_id: NodeId, replicated_index: u64) {
        if let Some(repl) = &mut self.replication_state {
            if let Some(idx) = repl.get_node_index(follower_id, &self.nodes) {
                repl.update_match_index(idx, replicated_index);
            }
        }
    }

    pub fn record_append_entries_failure(
        &mut self,
        follower_id: NodeId,
        follower_last_index: Option<u64>,
    ) {
        if let Some(repl) = &mut self.replication_state {
            if let Some(idx) = repl.get_node_index(follower_id, &self.nodes) {
                repl.decrement_next_index(idx, follower_last_index);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::LogEntry;
    use crate::storage::test_util::TempDir;
    use std::thread::sleep;

    fn entry(term: Term, index: u64, cmd: &[u8]) -> LogEntry {
        LogEntry {
            term,
            command: cmd.to_vec(),
            index,
        }
    }

    /// Leader in term 1 with the election no-op at index 1.
    fn leader() -> Node {
        let mut node = Node::new(1, vec![1, 2, 3]);
        node.become_candidate();
        node.become_leader();
        node
    }

    #[test]
    fn test_candidate_transition() {
        let nodes = vec![1, 2, 3];
        let mut node = Node::new(1, nodes);
        node.become_candidate();
        assert_eq!(node.role(), Role::Candidate);
        assert_eq!(node.current_term, 1);
        assert_eq!(node.voted_for, Some(1));
    }

    #[test]
    fn test_leader_transition() {
        let node = leader();
        assert_eq!(node.role(), Role::Leader);
        // The election no-op.
        assert_eq!(node.last_log_index(), 1);
        assert_eq!(node.log.get(1).unwrap().command, b"");
    }

    /// Runs `f` with this thread's log lines captured, and returns them.
    fn capture_logs(f: impl FnOnce()) -> String {
        #[derive(Clone, Default)]
        struct Buf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Buf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let buf = Buf::default();
        let out = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || out.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, f);
        let bytes = buf.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn election_timeouts_that_can_start_an_election_are_logged() {
        let mut node = Node::new(1, vec![1, 2, 3]);
        let mut drawn = Vec::new();
        let logs = capture_logs(|| {
            node.reset_election_timeout(); // heartbeat: not logged
            node.become_candidate();
            drawn.push(node.election_timeout.as_millis());
            node.record_vote(2, node.current_term());
            assert!(node.is_leader());
            drawn.push(node.election_timeout.as_millis());
            node.become_follower(node.current_term() + 1);
        });
        let drawn_lines: Vec<&str> = logs
            .lines()
            .filter(|l| l.contains("Election timeout drawn"))
            .collect();
        assert_eq!(drawn_lines.len(), 2, "{logs}");
        assert!(drawn_lines[0].contains("reason=Candidate"), "{logs}");
        assert!(drawn_lines[0].contains(&format!("election_timeout_ms={}", drawn[0])));
        assert!(drawn_lines[1].contains("reason=Leader"), "{logs}");
        assert!(drawn_lines[1].contains(&format!("election_timeout_ms={}", drawn[1])));

        let step_down = logs
            .lines()
            .find(|l| l.contains("Stepping down to follower"))
            .expect("step-down not logged");
        assert!(step_down.contains("from=Leader"), "{step_down}");
        // Just elected, so nearly the whole timeout is left.
        let remaining: u128 = step_down
            .split("timer_remaining_ms=")
            .nth(1)
            .and_then(|r| r.split_whitespace().next())
            .unwrap()
            .parse()
            .unwrap();
        assert!(remaining > 0 && remaining <= drawn[1], "{step_down}");
    }

    #[test]
    fn an_expired_timer_is_logged_with_its_timeout() {
        let mut node = Node::new_with_timeout(1, vec![1, 2, 3], Duration::from_millis(10));
        std::thread::sleep(Duration::from_millis(15));
        let logs = capture_logs(|| node.tick());
        assert_eq!(node.role(), Role::Candidate);
        let line = logs
            .lines()
            .find(|l| l.contains("Election timeout expired"))
            .expect("expiry not logged");
        assert!(
            line.contains("role=Follower") && line.contains("election_timeout_ms=10"),
            "{line}"
        );
    }

    #[test]
    fn every_election_timer_reset_draws_a_new_random_timeout() {
        let mut node = Node::new(1, vec![1, 2, 3]);
        let mut seen = std::collections::HashSet::new();
        for _ in 0..50 {
            node.reset_election_timeout();
            assert!((300..600).contains(&node.election_timeout.as_millis()));
            seen.insert(node.election_timeout);
        }
        assert!(seen.len() > 1, "timeout never changed");

        let mut fixed = Node::new_with_timeout(1, vec![1, 2, 3], Duration::from_millis(10));
        fixed.reset_election_timeout();
        assert_eq!(fixed.election_timeout, Duration::from_millis(10));
    }

    #[test]
    fn tick_transitions_to_candidate_after_timeout() {
        let nodes = vec![1, 2, 3];
        let mut node = Node::new_with_timeout(1, nodes, Duration::from_millis(10));
        sleep(Duration::from_millis(20));
        node.tick();
        assert_eq!(node.role(), Role::Candidate);
        assert_eq!(node.current_term(), 1);
    }

    #[test]
    fn test_vote_counting() {
        let mut node = Node::new(1, vec![1, 2, 3]);
        node.become_candidate();
        node.record_vote(2, node.current_term());
        assert_eq!(node.role(), Role::Leader);
    }

    #[test]
    fn votes_from_an_old_term_are_ignored() {
        let mut node = Node::new(1, vec![1, 2, 3]);
        node.become_candidate(); // term 1
        node.become_candidate(); // term 2 (split vote, retried)
        node.record_vote(2, 1);
        assert_eq!(node.role(), Role::Candidate);
    }

    #[test]
    fn test_append_entries_success() {
        let mut follower = Node::new(2, vec![1, 2, 3]);
        let req = AppendEntries {
            term: 1,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![entry(1, 1, b"cmd1")],
            leader_commit: 0,
        };

        let resp = follower.handle_append_entries(&req);

        assert!(resp.success);
        assert_eq!(resp.last_log_index, 1);
        assert_eq!(follower.log.last_index(), 1);
    }

    #[test]
    fn test_append_entries_reject_old_term() {
        let mut follower = Node::new(2, vec![1, 2, 3]);
        follower.current_term = 5;

        let req = AppendEntries {
            term: 3,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
        };

        let resp = follower.handle_append_entries(&req);

        assert!(!resp.success);
        assert_eq!(resp.term, 5);
    }

    #[test]
    fn repeated_append_entries_does_not_duplicate() {
        let mut follower = Node::new(2, vec![1, 2, 3]);
        let req = AppendEntries {
            term: 1,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![entry(1, 1, b"a"), entry(1, 2, b"b")],
            leader_commit: 0,
        };
        follower.handle_append_entries(&req);
        follower.handle_append_entries(&req);
        assert_eq!(follower.log.last_index(), 2);
    }

    #[test]
    fn stale_shorter_append_does_not_truncate_matching_entries() {
        let mut follower = Node::new(2, vec![1, 2, 3]);
        let long = AppendEntries {
            term: 1,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![entry(1, 1, b"a"), entry(1, 2, b"b"), entry(1, 3, b"c")],
            leader_commit: 0,
        };
        let short = AppendEntries {
            entries: vec![entry(1, 1, b"a")],
            ..long.clone()
        };
        follower.handle_append_entries(&long);
        follower.handle_append_entries(&short);
        assert_eq!(follower.log.last_index(), 3);
    }

    #[test]
    fn conflicting_entries_are_replaced() {
        let mut follower = Node::new(2, vec![1, 2, 3]);
        follower.log.append(1, b"a".to_vec());
        follower.log.append(1, b"stale".to_vec());
        follower.log.append(1, b"stale".to_vec());

        let req = AppendEntries {
            term: 2,
            leader_id: 3,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: vec![entry(2, 2, b"new")],
            leader_commit: 0,
        };
        assert!(follower.handle_append_entries(&req).success);
        assert_eq!(follower.log.last_index(), 2);
        assert_eq!(follower.log.get(2).unwrap().command, b"new");
    }

    #[test]
    fn follower_commit_is_capped_at_last_entry_confirmed_by_the_rpc() {
        let mut follower = Node::new(2, vec![1, 2, 3]);
        // Index 2 is a stale entry the current leader has not confirmed.
        follower.log.append(1, b"a".to_vec());
        follower.log.append(1, b"stale".to_vec());
        let heartbeat = AppendEntries {
            term: 2,
            leader_id: 3,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: vec![],
            leader_commit: 5,
        };
        assert!(follower.handle_append_entries(&heartbeat).success);
        assert_eq!(follower.commit_index(), 1);
    }

    #[test]
    fn rejection_reports_follower_log_end() {
        let mut follower = Node::new(2, vec![1, 2, 3]);
        follower.log.append(1, b"a".to_vec());
        let req = AppendEntries {
            term: 1,
            leader_id: 1,
            prev_log_index: 50,
            prev_log_term: 1,
            entries: vec![],
            leader_commit: 0,
        };
        let resp = follower.handle_append_entries(&req);
        assert!(!resp.success);
        assert_eq!(resp.last_log_index, 1);
    }

    #[test]
    fn test_build_heartbeat() {
        let mut leader = leader();
        // Follower 2 already has the no-op: the next message is a heartbeat.
        leader.record_append_entries_success(2, 1);
        let hb = leader.build_append_entries_for(2).unwrap();

        assert_eq!(hb.term, 1);
        assert_eq!(hb.leader_id, 1);
        assert_eq!(hb.prev_log_index, 1);
        assert_eq!(hb.prev_log_term, 1);
        assert!(hb.entries.is_empty());
    }

    #[test]
    fn test_build_append_entries_with_entries() {
        let mut leader = leader();
        leader.log.append(1, b"cmd1".to_vec());
        leader.log.append(1, b"cmd2".to_vec());
        leader.log.append(1, b"cmd3".to_vec());

        let ae = leader.build_append_entries_for(2).unwrap();

        assert_eq!(ae.term, 1);
        assert_eq!(ae.leader_id, 1);
        assert_eq!(ae.prev_log_index, 0);
        assert_eq!(ae.prev_log_term, 0);
        assert_eq!(ae.entries.len(), 4); // no-op + 3
        assert_eq!(ae.entries[1].command, b"cmd1");
        assert_eq!(ae.entries[3].command, b"cmd3");
    }

    #[test]
    fn append_entries_batches_are_capped() {
        let mut leader = leader();
        for _ in 0..(MAX_ENTRIES_PER_APPEND + 10) {
            leader.log.append(1, b"x".to_vec());
        }
        let ae = leader.build_append_entries_for(2).unwrap();
        assert_eq!(ae.entries.len() as u64, MAX_ENTRIES_PER_APPEND);
    }

    #[test]
    fn test_different_followers_get_different_entries() {
        let mut leader = leader();
        leader.log.append(1, b"cmd1".to_vec());
        leader.log.append(1, b"cmd2".to_vec());
        leader.log.append(1, b"cmd3".to_vec());

        leader.record_append_entries_success(2, 3);

        let ae2 = leader.build_append_entries_for(2).unwrap();
        assert_eq!(ae2.entries.len(), 1);
        assert_eq!(ae2.entries[0].command, b"cmd3");
        assert_eq!(ae2.prev_log_index, 3);

        let ae3 = leader.build_append_entries_for(3).unwrap();
        assert_eq!(ae3.entries.len(), 4);
        assert_eq!(ae3.prev_log_index, 0);
    }

    #[test]
    fn test_only_leader_can_build_append_entries() {
        let mut node = Node::new(1, vec![1, 2, 3]);
        assert!(node.build_append_entries_for(2).is_none());

        node.become_candidate();
        assert!(node.build_append_entries_for(2).is_none());

        node.become_leader();
        assert!(node.build_append_entries_for(2).is_some());
    }

    #[test]
    fn test_append_entries_includes_leader_commit() {
        let mut leader = leader();
        leader.log.append(1, b"cmd1".to_vec());
        leader.commit_index = 1;

        let ae = leader.build_append_entries_for(2).unwrap();
        assert_eq!(ae.leader_commit, 1);
    }

    #[test]
    fn leader_commits_once_a_majority_acknowledges() {
        let mut leader = leader();
        let (index, _) = leader.propose(b"w".to_vec()).unwrap();
        assert_eq!(leader.commit_index(), 0);

        let req = leader.build_append_entries_for(2).unwrap();
        let resp = AppendEntriesResponse {
            term: 1,
            success: true,
            last_log_index: index,
        };
        leader.handle_append_entries_response(2, &req, &resp);
        assert_eq!(leader.commit_index(), index);
    }

    #[test]
    fn leader_does_not_commit_old_term_entries_by_counting_replicas() {
        // Raft §5.4.2 / Figure 8: an entry from an earlier term is only
        // committed indirectly, once an entry from the current term commits.
        let mut node = Node::new(1, vec![1, 2, 3]);
        node.log.append(1, b"old".to_vec());
        node.current_term = 1;
        node.become_candidate(); // term 2
        node.become_leader(); // no-op at index 2, term 2

        // Follower 2 acknowledged only the old entry.
        node.record_append_entries_success(2, 1);
        node.advance_commit_index();
        assert_eq!(node.commit_index(), 0);

        // Once the term-2 no-op is on a majority, both commit.
        node.record_append_entries_success(2, 2);
        node.advance_commit_index();
        assert_eq!(node.commit_index(), 2);
    }

    #[test]
    fn rejected_append_moves_next_index_back_to_follower_log_end() {
        let mut leader = leader();
        for _ in 0..10 {
            leader.propose(b"w".to_vec());
        }
        leader.record_append_entries_success(2, 11);
        let req = leader.build_append_entries_for(2).unwrap();
        let resp = AppendEntriesResponse {
            term: 1,
            success: false,
            last_log_index: 4,
        };
        leader.handle_append_entries_response(2, &req, &resp);
        assert_eq!(
            leader.build_append_entries_for(2).unwrap().prev_log_index,
            4
        );
    }

    #[test]
    fn higher_term_in_response_makes_leader_step_down() {
        let mut leader = leader();
        let req = leader.build_append_entries_for(2).unwrap();
        let resp = AppendEntriesResponse {
            term: 9,
            success: false,
            last_log_index: 0,
        };
        leader.handle_append_entries_response(2, &req, &resp);
        assert_eq!(leader.role(), Role::Follower);
        assert_eq!(leader.current_term(), 9);
    }

    /// Leader in term 1 of a 3-node cluster with a fixed 200ms election
    /// timeout, which is also its check-quorum window.
    fn leader_with_window() -> Node {
        let mut node = Node::new_with_timeout(1, vec![1, 2, 3], Duration::from_millis(200));
        node.become_candidate();
        node.become_leader();
        node
    }

    fn answer(leader: &mut Node, follower: NodeId, success: bool) {
        let req = leader.build_append_entries_for(follower).unwrap();
        let resp = AppendEntriesResponse {
            term: leader.current_term(),
            success,
            last_log_index: if success { leader.log.last_index() } else { 0 },
        };
        leader.handle_append_entries_response(follower, &req, &resp);
    }

    #[test]
    fn check_quorum_steps_down_a_leader_that_hears_no_majority() {
        let mut leader = leader_with_window();
        leader.tick();
        assert!(leader.is_leader(), "a new leader gets one full window");

        sleep(Duration::from_millis(250));
        leader.tick();
        assert_eq!(leader.role(), Role::Follower);
        assert_eq!(leader.current_term(), 1, "stepping down keeps the term");
        assert_eq!(leader.leader_id, None);
        assert!(leader.propose(b"w".to_vec()).is_none());
    }

    #[test]
    fn check_quorum_keeps_a_leader_that_hears_one_follower_of_two() {
        let mut leader = leader_with_window();
        for _ in 0..4 {
            sleep(Duration::from_millis(80));
            answer(&mut leader, 2, true);
            leader.tick();
            assert!(leader.is_leader());
        }
    }

    #[test]
    fn check_quorum_counts_a_rejected_append_as_heard() {
        // A follower that rejects for a log mismatch is still reachable.
        let mut leader = leader_with_window();
        for _ in 0..4 {
            sleep(Duration::from_millis(80));
            answer(&mut leader, 3, false);
            leader.tick();
            assert!(leader.is_leader());
        }
    }

    #[test]
    fn check_quorum_ignores_replies_to_an_earlier_term() {
        let mut leader = leader_with_window();
        let old_req = leader.build_append_entries_for(2).unwrap();
        leader.become_follower(2);
        leader.become_candidate(); // term 3
        leader.become_leader();
        sleep(Duration::from_millis(250));
        let resp = AppendEntriesResponse {
            term: 3,
            success: true,
            last_log_index: 1,
        };
        leader.handle_append_entries_response(2, &old_req, &resp);
        leader.tick();
        assert_eq!(leader.role(), Role::Follower);
    }

    #[test]
    fn check_quorum_never_steps_down_a_single_node() {
        let mut node = Node::new_with_timeout(1, vec![1], Duration::from_millis(20));
        node.become_candidate();
        assert!(node.is_leader());
        sleep(Duration::from_millis(30));
        node.tick();
        assert!(node.is_leader());
    }

    #[test]
    fn check_quorum_window_is_the_longest_election_timeout() {
        let mut leader = leader();
        sleep(Duration::from_millis(ELECTION_TIMEOUT_MAX_MS - 150));
        leader.tick();
        assert!(
            leader.is_leader(),
            "450ms without replies is within the window"
        );
        sleep(Duration::from_millis(200));
        leader.tick();
        assert_eq!(leader.role(), Role::Follower);
    }

    #[test]
    fn propose_is_refused_by_non_leaders() {
        let mut node = Node::new(2, vec![1, 2, 3]);
        assert!(node.propose(b"x".to_vec()).is_none());
    }

    #[test]
    fn single_node_cluster_commits_immediately() {
        let mut node = Node::new(1, vec![1]);
        node.become_candidate();
        assert!(node.is_leader());
        let (index, _) = node.propose(b"x".to_vec()).unwrap();
        assert_eq!(node.commit_index(), index);
    }

    #[test]
    fn subscribers_are_notified_on_commit() {
        let mut leader = leader();
        let mut rx = leader.subscribe();
        rx.borrow_and_update();
        let (index, _) = leader.propose(b"w".to_vec()).unwrap();
        leader.record_append_entries_success(2, index);
        leader.advance_commit_index();
        assert!(rx.has_changed().unwrap());
    }

    #[test]
    fn same_term_step_down_keeps_vote() {
        let mut node = Node::new(2, vec![1, 2, 3]);
        node.become_candidate(); // term 1, votes for itself
        node.become_follower(1);
        assert_eq!(node.voted_for(), Some(2));
    }

    // Persistence across restarts

    #[test]
    fn fsync_histogram_counts_each_sync_call() {
        let dir = TempDir::new("node-fsync");
        let mut node = Node::open(1, vec![1, 2, 3], dir.path()).unwrap();
        node.handle_request_vote(&RequestVote {
            term: 3,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
        });
        node.handle_append_entries(&AppendEntries {
            term: 3,
            leader_id: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![LogEntry {
                term: 3,
                index: 1,
                command: b"x".to_vec(),
            }],
            leader_commit: 0,
        });
        let h = &node.metrics().unwrap().fsync_seconds;
        let count = |op, call| h.with_label_values(&[op, call]).get_sample_count();
        // A vote in a newer term saves twice: become_follower persists
        // (term 3, no vote), then the vote persists (term 3, voted for 2).
        assert_eq!(count("meta", "sync_all"), 2);
        assert_eq!(count("meta", "dir_sync_all"), 2);
        assert_eq!(count("append", "sync_data"), 1);
        assert_eq!(count("truncate", "sync_all"), 0);
    }

    #[test]
    fn restarted_node_keeps_term_and_vote() {
        let dir = TempDir::new("node-vote");
        {
            let mut node = Node::open(2, vec![1, 2, 3], dir.path()).unwrap();
            let resp = node.handle_request_vote(&RequestVote {
                term: 5,
                candidate_id: 1,
                last_log_index: 0,
                last_log_term: 0,
            });
            assert!(resp.vote_granted);
        } // node dropped: simulates the process dying

        let mut restarted = Node::open(2, vec![1, 2, 3], dir.path()).unwrap();
        assert_eq!(restarted.current_term(), 5);
        assert_eq!(restarted.voted_for(), Some(1));

        // A different candidate in the same term must be refused: the node
        // already voted in term 5, before the restart.
        let resp = restarted.handle_request_vote(&RequestVote {
            term: 5,
            candidate_id: 3,
            last_log_index: 10,
            last_log_term: 5,
        });
        assert!(!resp.vote_granted);

        // The original candidate may still be re-granted (idempotent retry).
        let resp = restarted.handle_request_vote(&RequestVote {
            term: 5,
            candidate_id: 1,
            last_log_index: 0,
            last_log_term: 0,
        });
        assert!(resp.vote_granted);
    }

    #[test]
    fn restarted_candidate_keeps_its_self_vote() {
        let dir = TempDir::new("node-candidate");
        {
            let mut node = Node::open(1, vec![1, 2, 3], dir.path()).unwrap();
            node.become_candidate();
            node.become_candidate();
        }
        let restarted = Node::open(1, vec![1, 2, 3], dir.path()).unwrap();
        assert_eq!(restarted.current_term(), 2);
        assert_eq!(restarted.voted_for(), Some(1));
        // Restarts as a follower; role is not persisted.
        assert_eq!(restarted.role(), Role::Follower);
    }

    #[test]
    fn restarted_follower_keeps_its_log() {
        let dir = TempDir::new("node-log");
        {
            let mut node = Node::open(2, vec![1, 2, 3], dir.path()).unwrap();
            let resp = node.handle_append_entries(&AppendEntries {
                term: 3,
                leader_id: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![entry(3, 1, b"a"), entry(3, 2, b"b")],
                leader_commit: 2,
            });
            assert!(resp.success);
        }
        let restarted = Node::open(2, vec![1, 2, 3], dir.path()).unwrap();
        assert_eq!(restarted.current_term(), 3);
        assert_eq!(restarted.last_log_index(), 2);
        assert_eq!(restarted.last_log_term(), 3);
        // commit_index is volatile; it is re-learned from the leader.
        assert_eq!(restarted.commit_index(), 0);
    }
}
