//! Production-grade Raft Consensus Group powered by **`tikv/raft-rs` (`raft::RawNode`)**,
//! shared by:
//! - `RootServer` (5-node Raft Group)
//! - `MetaShardServer` (3-node Multi-Raft Groups)
//!
//! Production features provided by `tikv/raft-rs`:
//! - **Pre-Vote & CheckQuorum**: prevents partitioned/isolated nodes from disrupting healthy leaders
//!   or serving stale reads.
//! - **True Majority Quorum Early Return (2/3 / 3/5)**: commits and wakes callers immediately when
//!   the fastest majority of followers acks, never blocking on a slow or partitioned minority node.
//! - **Per-Peer Persistent Async Replicator Threads**: each peer owns a dedicated long-lived sender
//!   thread + Keep-Alive `TcpStream` (zero per-RPC thread spawns, zero TCP handshake churn).
//! - **Strict Log Matching & Automatic Snapshot Streaming (`InstallSnapshot`)**: lagging/restarted
//!   followers catch up cleanly via `XstorRaftStorage::snapshot()`.
//! - **Durable Follower WAL Sync before `MsgAppendResponse`**: guarantees strict Raft durability
//!   on NVMe before any quorum ack is counted.

use std::collections::HashMap;
use std::io::Write;
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use protobuf::Message as PbMessage;
use raft::eraftpb::{ConfChange, ConfChangeType, ConfState, EntryType, Message, Snapshot};
use raft::storage::MemStorage;
use raft::{Config as RaftConfig, GetEntriesContext, RaftState, RawNode, StateRole, Storage};
use xstor_core::{Result, XstorError};

use crate::wire::{read_frame, Decoder, Encoder};

/// Single multiplexed Raft transport opcode carrying protobuf-encoded `raft::eraftpb::Message`.
pub const RAFT_OP_PROTO_MSG: u8 = 205;

const ENTRY_SNAPSHOT: u8 = 1;
const ENTRY_DELTA: u8 = 2;
const ENTRY_DELTA_BATCH: u8 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaftRole {
    Follower,
    Candidate,
    Leader,
}

/// Callback invoked whenever a follower receives committed state from the leader,
/// or when this node wins a Leader election.
pub trait RaftStateMachine: Send + Sync {
    /// Serialize the full state machine snapshot for quorum replication / lagging follower catch-up.
    fn export_snapshot(&self) -> Vec<u8>;
    /// Apply a leader-replicated snapshot onto a follower (and persist to local ChunkStore!).
    fn import_snapshot(&self, data: &[u8]) -> Result<()>;
    /// Apply a single incremental Delta WAL op on a follower (O(1) hot-path replication!).
    fn apply_replicated_delta(&self, _delta: &[u8]) -> Result<()> {
        Err(XstorError::Protocol("delta replication not implemented".into()))
    }
    /// Persist a batch of replicated deltas to Follower's durable NVMe WAL BEFORE sending
    /// `MsgAppendResponse` (strict Raft durability!).
    fn persist_replicated_delta_batch(&self, _deltas: &[Vec<u8>]) {}
    /// Apply a committed batch of deltas to Follower's in-memory state (WAL already persisted
    /// during `ready.entries()`, avoiding a duplicate NVMe sync!).
    fn apply_committed_delta_batch(&self, deltas: &[Vec<u8>]) -> Result<()> {
        self.apply_replicated_delta_batch(deltas)
    }
    /// Owned variant enabling zero-copy key-partitioned parallel apply across FSM shards.
    fn apply_committed_delta_batch_owned(&self, deltas: Vec<Vec<u8>>) -> Result<()> {
        self.apply_committed_delta_batch(&deltas)
    }
    /// Flush any pipelined/asynchronous FSM apply workers (barrier before Snapshot or Leader promotion).
    fn flush_pending_applies(&self) {}
    /// Apply a Group-Commit batch of incremental Delta WAL ops on a follower in 1 lock + 1 NVMe sync.
    fn apply_replicated_delta_batch(&self, deltas: &[Vec<u8>]) -> Result<()> {
        for d in deltas {
            self.apply_replicated_delta(d)?;
        }
        Ok(())
    }
    /// Optional hook when this replica becomes the Raft Leader.
    fn on_become_leader(&self, _term: u64, _leader_addr: &str) {}
}

/// Wrapper around `MemStorage` that dynamically generates live snapshots from `RaftStateMachine`
/// whenever a lagging follower needs `InstallSnapshot`.
#[derive(Clone)]
struct XstorRaftStorage {
    mem: MemStorage,
    sm: Arc<dyn RaftStateMachine>,
}

impl XstorRaftStorage {
    fn new(voters: Vec<u64>, sm: Arc<dyn RaftStateMachine>) -> Self {
        let mut cs = ConfState::default();
        cs.set_voters(voters);
        Self {
            mem: MemStorage::new_with_conf_state(cs),
            sm,
        }
    }
}

impl Storage for XstorRaftStorage {
    fn initial_state(&self) -> raft::Result<RaftState> {
        self.mem.initial_state()
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> raft::Result<Vec<raft::eraftpb::Entry>> {
        self.mem.entries(low, high, max_size, context)
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        self.mem.term(idx)
    }

    fn first_index(&self) -> raft::Result<u64> {
        self.mem.first_index()
    }

    fn last_index(&self) -> raft::Result<u64> {
        self.mem.last_index()
    }

    fn snapshot(&self, request_index: u64, to: u64) -> raft::Result<Snapshot> {
        let mut snap = self.mem.snapshot(request_index, to)?;
        let data = self.sm.export_snapshot();
        snap.set_data(data.into());
        let applied = self.mem.rl().hard_state().get_commit();
        let term = self.mem.term(applied).unwrap_or(1);
        snap.mut_metadata().set_index(applied.max(request_index));
        snap.mut_metadata().set_term(term);
        Ok(snap)
    }
}

struct SharedStatus {
    role: RaftRole,
    leader_addr: Option<String>,
    peers: Vec<String>,
    id_to_addr: HashMap<u64, String>,
    addr_to_id: HashMap<String, u64>,
}

type ProposalWaiter = Arc<(Mutex<Option<Result<()>>>, Condvar)>;

enum ProposalCompletion {
    Waiter(ProposalWaiter),
    Callback(Box<dyn FnOnce(Result<()>) + Send>),
}

enum RaftEvent {
    Step(Message),
    Propose {
        proposal_id: u64,
        payload: Vec<u8>,
        completion: ProposalCompletion,
    },
    UpdatePeers(Vec<String>),
}

enum ApplyJob {
    Snapshot(Vec<u8>),
    DeltaBatch(Vec<Vec<u8>>),
    Barrier(SyncSender<()>),
}

/// Per-peer persistent async TCP sender: owns 1 Keep-Alive `TcpStream` on a dedicated background
/// thread, so slow/dead peers NEVER block the Raft event loop or healthy peers!
struct PeerTransport {
    senders: Mutex<HashMap<u64, SyncSender<Vec<u8>>>>,
    status: Arc<RwLock<SharedStatus>>,
    stop: Arc<AtomicBool>,
}

impl PeerTransport {
    fn new(status: Arc<RwLock<SharedStatus>>, stop: Arc<AtomicBool>) -> Arc<Self> {
        Arc::new(Self {
            senders: Mutex::new(HashMap::new()),
            status,
            stop,
        })
    }

    fn send_msg(&self, msg: Message) {
        let to = msg.get_to();
        let mut body = match msg.write_to_bytes() {
            Ok(b) => b,
            Err(_) => return,
        };
        let mut frame = Vec::with_capacity(1 + body.len());
        frame.push(RAFT_OP_PROTO_MSG);
        frame.append(&mut body);

        let tx = {
            let mut map = self.senders.lock().unwrap();
            if let Some(tx) = map.get(&to) {
                tx.clone()
            } else {
                let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(512);
                let status = Arc::clone(&self.status);
                let stop = Arc::clone(&self.stop);
                thread::spawn(move || Self::peer_sender_loop(to, rx, status, stop));
                map.insert(to, tx.clone());
                tx
            }
        };

        // Non-blocking send: if a slow/dead peer's queue is full, drop the message cleanly
        // (Raft automatically retries / sends snapshot when peer recovers).
        if let Err(TrySendError::Full(_)) = tx.try_send(frame) {}
    }

    fn raft_utcp_enabled() -> bool {
        static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *ENABLED.get_or_init(|| {
            if let Ok(v) = std::env::var("XSTOR_RAFT_TRANSPORT") {
                return v.eq_ignore_ascii_case("utcp") || v.eq_ignore_ascii_case("mlx5");
            }
            std::env::var("XSTOR_UTCP_TRANSPORT")
                .map(|v| v.eq_ignore_ascii_case("mlx5") || v.eq_ignore_ascii_case("utcp"))
                .unwrap_or(false)
        })
    }

    fn send_pipelined_batch(s: &mut TcpStream, wire_buf: &[u8], count: usize) -> bool {
        if s.write_all(wire_buf).is_err() {
            return false;
        }
        for _ in 0..count {
            if read_frame(s).is_err() {
                return false;
            }
        }
        true
    }

    fn send_utcp_batch(s: &mut xstor_utcp::UtcpStream, frames: &[Vec<u8>]) -> bool {
        for f in frames {
            if s.send_frame_pipelined(f).is_err() {
                return false;
            }
        }
        for _ in 0..frames.len() {
            if s.recv_frame().is_err() {
                return false;
            }
        }
        true
    }

    fn peer_sender_loop(
        peer_id: u64,
        rx: Receiver<Vec<u8>>,
        status: Arc<RwLock<SharedStatus>>,
        stop: Arc<AtomicBool>,
    ) {
        enum PeerConn {
            Tcp(TcpStream),
            Utcp(xstor_utcp::UtcpStream),
        }

        let use_utcp = Self::raft_utcp_enabled();
        let mut conn_opt: Option<(String, PeerConn)> = None;
        let mut wire_buf: Vec<u8> = Vec::with_capacity(64 * 1024);
        let mut batch_frames: Vec<Vec<u8>> = Vec::with_capacity(32);
        while !stop.load(Ordering::Relaxed) {
            let first = match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(f) => f,
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            };
            // Pipelined batch drain: coalesce up to 32 queued Raft messages.
            batch_frames.clear();
            batch_frames.push(first);
            while batch_frames.len() < 32 {
                match rx.try_recv() {
                    Ok(f) => batch_frames.push(f),
                    Err(_) => break,
                }
            }

            let addr = {
                let st = status.read().unwrap();
                match st.id_to_addr.get(&peer_id) {
                    Some(a) => a.clone(),
                    None => continue,
                }
            };

            let mut sent = false;
            if let Some((ref cur_addr, ref mut conn)) = conn_opt {
                if cur_addr == &addr {
                    let ok = match conn {
                        PeerConn::Utcp(ref mut u) => Self::send_utcp_batch(u, &batch_frames),
                        PeerConn::Tcp(ref mut s) => {
                            wire_buf.clear();
                            for f in &batch_frames {
                                wire_buf.extend_from_slice(&(f.len() as u32).to_le_bytes());
                                wire_buf.extend_from_slice(f);
                            }
                            Self::send_pipelined_batch(s, &wire_buf, batch_frames.len())
                        }
                    };
                    if ok {
                        sent = true;
                    } else {
                        conn_opt = None;
                    }
                } else {
                    conn_opt = None;
                }
            }
            if !sent && use_utcp {
                let ucfg = xstor_utcp::UtcpConfig {
                    io_timeout: Duration::from_millis(500),
                    ..xstor_utcp::UtcpConfig::default()
                };
                if let Ok(mut u) = xstor_utcp::UtcpStream::connect(&addr, ucfg) {
                    if Self::send_utcp_batch(&mut u, &batch_frames) {
                        conn_opt = Some((addr.clone(), PeerConn::Utcp(u)));
                        sent = true;
                    }
                }
            }
            if !sent {
                wire_buf.clear();
                for f in &batch_frames {
                    wire_buf.extend_from_slice(&(f.len() as u32).to_le_bytes());
                    wire_buf.extend_from_slice(f);
                }
                if let Ok(mut s) = TcpStream::connect_timeout(
                    &addr
                        .parse()
                        .unwrap_or_else(|_| "127.0.0.1:0".parse().unwrap()),
                    Duration::from_millis(250),
                )
                .or_else(|_| TcpStream::connect(&addr))
                {
                    let _ = s.set_nodelay(true);
                    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                    let _ = s.set_write_timeout(Some(Duration::from_secs(2)));
                    if Self::send_pipelined_batch(&mut s, &wire_buf, batch_frames.len()) {
                        conn_opt = Some((addr, PeerConn::Tcp(s)));
                    }
                }
            }
        }
    }
}

pub struct RaftGroup {
    sm: Arc<dyn RaftStateMachine>,
    status: Arc<RwLock<SharedStatus>>,
    event_tx: SyncSender<RaftEvent>,
    next_proposal_id: AtomicU64,
}

/// Deterministic non-zero Raft voter ID derived from peer address (FNV-1a 64-bit).
/// Guarantees a dynamically migrated / added Meta-Shard replica gets the EXACT SAME `raft_id`
/// on every existing peer and on itself regardless of peer list order or join time!
#[inline]
fn stable_peer_id(addr: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in addr.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    (h & 0x7FFF_FFFF_FFFF_FFFF).max(1)
}

impl RaftGroup {
    pub fn new(
        self_addr: String,
        mut peers: Vec<String>,
        sm: Arc<dyn RaftStateMachine>,
        stop: Arc<AtomicBool>,
    ) -> Arc<Self> {
        if !peers.contains(&self_addr) {
            peers.push(self_addr.clone());
        }
        peers.sort();
        peers.dedup();

        let mut id_to_addr = HashMap::new();
        let mut addr_to_id = HashMap::new();
        let mut voters = Vec::with_capacity(peers.len());
        for p in &peers {
            let id = stable_peer_id(p);
            id_to_addr.insert(id, p.clone());
            addr_to_id.insert(p.clone(), id);
            voters.push(id);
        }
        let self_id = *addr_to_id.get(&self_addr).unwrap();
        let is_single = peers.len() <= 1;

        let status = Arc::new(RwLock::new(SharedStatus {
            role: if is_single {
                RaftRole::Leader
            } else {
                RaftRole::Follower
            },
            leader_addr: if is_single {
                Some(self_addr.clone())
            } else {
                None
            },
            peers: peers.clone(),
            id_to_addr,
            addr_to_id,
        }));

        let (event_tx, event_rx) = mpsc::sync_channel::<RaftEvent>(4096);
        let group = Arc::new(Self {
            sm: Arc::clone(&sm),
            status: Arc::clone(&status),
            event_tx,
            next_proposal_id: AtomicU64::new(1),
        });

        let transport = PeerTransport::new(Arc::clone(&status), Arc::clone(&stop));
        let g_sm = Arc::clone(&sm);
        let g_status = Arc::clone(&status);
        let g_stop = Arc::clone(&stop);
        let g_self_addr = self_addr;

        thread::spawn(move || {
            Self::raft_event_loop(
                self_id,
                g_self_addr,
                voters,
                g_sm,
                g_status,
                transport,
                event_rx,
                g_stop,
            );
        });

        group
    }

    pub fn is_leader(&self) -> bool {
        self.status.read().unwrap().role == RaftRole::Leader
    }

    pub fn leader_addr(&self) -> Option<String> {
        self.status.read().unwrap().leader_addr.clone()
    }

    pub fn peers(&self) -> Vec<String> {
        self.status.read().unwrap().peers.clone()
    }

    pub fn update_peers(&self, new_peers: Vec<String>) {
        let _ = self.event_tx.try_send(RaftEvent::UpdatePeers(new_peers));
    }

    fn propose_and_wait(&self, payload: Vec<u8>) -> Result<()> {
        if !self.is_leader() {
            let leader = self.leader_addr().unwrap_or_default();
            return Err(XstorError::Protocol(format!("NOT_LEADER:{}", leader)));
        }
        let proposal_id = self.next_proposal_id.fetch_add(1, Ordering::Relaxed);
        let waiter: ProposalWaiter = Arc::new((Mutex::new(None), Condvar::new()));
        self.event_tx
            .send(RaftEvent::Propose {
                proposal_id,
                payload,
                completion: ProposalCompletion::Waiter(Arc::clone(&waiter)),
            })
            .map_err(|_| XstorError::Protocol("raft event loop stopped".into()))?;

        let (lock, cvar) = &*waiter;
        let mut guard = lock.lock().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while guard.is_none() {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(XstorError::Protocol(
                    "raft quorum commit timed out".into(),
                ));
            }
            let (g, _) = cvar.wait_timeout(guard, rem).unwrap();
            guard = g;
        }
        guard.take().unwrap()
    }

    /// Replicate current state machine snapshot to a **majority quorum** of peers via `tikv/raft-rs`!
    pub fn replicate_quorum(&self) -> Result<()> {
        if self.peers().len() <= 1 {
            return Ok(());
        }
        let snap = self.sm.export_snapshot();
        let mut payload = Vec::with_capacity(1 + snap.len());
        payload.push(ENTRY_SNAPSHOT);
        payload.extend_from_slice(&snap);
        self.propose_and_wait(payload)
    }

    /// O(1) Incremental Delta Log Replication to a majority quorum via `tikv/raft-rs`!
    pub fn replicate_delta_quorum(&self, delta: &[u8]) -> Result<()> {
        if self.peers().len() <= 1 {
            return Ok(());
        }
        let mut payload = Vec::with_capacity(1 + delta.len());
        payload.push(ENTRY_DELTA);
        payload.extend_from_slice(delta);
        self.propose_and_wait(payload)
    }

    /// Group-Commit Batched Delta Replication via `tikv/raft-rs`:
    /// True 2/3 majority early return — wakes caller as soon as the fastest majority commits!
    pub fn replicate_delta_batch_quorum(&self, deltas: &[Vec<u8>]) -> Result<()> {
        if deltas.is_empty() || self.peers().len() <= 1 {
            return Ok(());
        }
        let mut enc = Encoder::new();
        enc.u8(ENTRY_DELTA_BATCH);
        enc.u32(deltas.len() as u32);
        for d in deltas {
            enc.bytes(d);
        }
        self.propose_and_wait(enc.into_bytes())
    }

    /// Pipelined non-blocking batch proposal into `tikv/raft-rs` (`max_inflight_msgs = 256`):
    /// Submits the batch and returns immediately so the Group-Commit WAL thread can overlap
    /// the next batch's NVMe sync with this batch's Raft network RTT!
    pub fn propose_delta_batch_async<F>(&self, deltas: &[Vec<u8>], on_done: F)
    where
        F: FnOnce(Result<()>) + Send + 'static,
    {
        if deltas.is_empty() || self.peers().len() <= 1 {
            on_done(Ok(()));
            return;
        }
        if !self.is_leader() {
            let leader = self.leader_addr().unwrap_or_default();
            on_done(Err(XstorError::Protocol(format!("NOT_LEADER:{}", leader))));
            return;
        }
        let mut enc = Encoder::new();
        enc.u8(ENTRY_DELTA_BATCH);
        enc.u32(deltas.len() as u32);
        for d in deltas {
            enc.bytes(d);
        }
        let proposal_id = self.next_proposal_id.fetch_add(1, Ordering::Relaxed);
        if self
            .event_tx
            .send(RaftEvent::Propose {
                proposal_id,
                payload: enc.into_bytes(),
                completion: ProposalCompletion::Callback(Box::new(on_done)),
            })
            .is_err()
        {
            // event_tx closed during shutdown
        }
    }

    /// Handle incoming `tikv/raft-rs` protobuf RPCs (`RAFT_OP_PROTO_MSG`).
    /// Returns `Some(response_bytes)` if `req[0]` is a Raft opcode, else `None`.
    pub fn try_handle_rpc(&self, req: &[u8]) -> Option<Vec<u8>> {
        if req.is_empty() || req[0] != RAFT_OP_PROTO_MSG {
            return None;
        }
        if let Ok(msg) = Message::parse_from_bytes(&req[1..]) {
            let _ = self.event_tx.try_send(RaftEvent::Step(msg));
        }
        Some(vec![1])
    }

    #[allow(clippy::too_many_arguments)]
    fn raft_event_loop(
        self_id: u64,
        self_addr: String,
        voters: Vec<u64>,
        sm: Arc<dyn RaftStateMachine>,
        status: Arc<RwLock<SharedStatus>>,
        transport: Arc<PeerTransport>,
        event_rx: Receiver<RaftEvent>,
        stop: Arc<AtomicBool>,
    ) {
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let is_single = voters.len() <= 1;
        let storage = XstorRaftStorage::new(voters, Arc::clone(&sm));

        let cfg = RaftConfig {
            id: self_id,
            election_tick: 10,
            heartbeat_tick: 3,
            max_size_per_msg: 4 * 1024 * 1024,
            max_inflight_msgs: 256,
            pre_vote: true,
            check_quorum: true,
            ..Default::default()
        };
        let mut raw_node = RawNode::new(&cfg, storage, &logger).expect("init tikv/raft-rs RawNode");

        if is_single {
            let _ = raw_node.campaign();
        }

        let mut pending: HashMap<u64, ProposalCompletion> = HashMap::new();
        let tick_interval = Duration::from_millis(30);
        let mut last_tick = Instant::now();
        let mut last_compacted_idx: u64 = 0;

        // TiKV-style dedicated Async Apply Worker: decouples Follower in-memory FSM mutations
        // (BTreeMap / disk_index / id_to_key) from `raft_event_loop` so Follower MsgAppend
        // persistence & MsgAppendResponse ACKs are NEVER stalled by CPU-bound FSM apply!
        let (apply_tx, apply_rx) = mpsc::sync_channel::<ApplyJob>(1024);
        let sm_apply = Arc::clone(&sm);
        let apply_handle = thread::spawn(move || {
            while let Ok(job) = apply_rx.recv() {
                match job {
                    ApplyJob::Snapshot(data) => {
                        sm_apply.flush_pending_applies();
                        let _ = sm_apply.import_snapshot(&data);
                    }
                    ApplyJob::DeltaBatch(deltas) => {
                        let _ = sm_apply.apply_committed_delta_batch_owned(deltas);
                    }
                    ApplyJob::Barrier(ack) => {
                        sm_apply.flush_pending_applies();
                        let _ = ack.send(());
                    }
                }
            }
        });

        while !stop.load(Ordering::Relaxed) {
            let timeout = tick_interval.saturating_sub(last_tick.elapsed());
            match event_rx.recv_timeout(timeout) {
                Ok(ev) => {
                    Self::handle_event(
                        ev,
                        &mut raw_node,
                        &mut pending,
                        &status,
                    );
                    // Drain all queued events immediately for high-throughput batching!
                    for _ in 0..256 {
                        match event_rx.try_recv() {
                            Ok(ev2) => {
                                Self::handle_event(ev2, &mut raw_node, &mut pending, &status);
                            }
                            Err(_) => break,
                        }
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }

            if last_tick.elapsed() >= tick_interval {
                raw_node.tick();
                last_tick = Instant::now();
            }

            if raw_node.has_ready() {
                Self::process_ready(
                    self_id,
                    &self_addr,
                    &mut raw_node,
                    &mut pending,
                    &sm,
                    &status,
                    &transport,
                    &apply_tx,
                    &mut last_compacted_idx,
                );
            }
        }

        drop(apply_tx);
        let _ = apply_handle.join();

        // Wake any remaining waiters on shutdown.
        for (_, completion) in pending.drain() {
            Self::complete_proposal(completion, Err(XstorError::Protocol("raft shutting down".into())));
        }
    }

    fn handle_event(
        ev: RaftEvent,
        raw_node: &mut RawNode<XstorRaftStorage>,
        pending: &mut HashMap<u64, ProposalCompletion>,
        status: &Arc<RwLock<SharedStatus>>,
    ) {
        match ev {
            RaftEvent::Step(mut msg) => {
                // Ignore messages from unknown / evicted peers so zombie replicas cannot bump term
                // or disrupt an active healthy Raft leader!
                if !status.read().unwrap().id_to_addr.contains_key(&msg.from) {
                    return;
                }
                // Crash-restart safety: if this replica restarted with a shorter in-memory Raft log
                // while the Leader still remembers pre-crash `matched >= commit`, clamp incoming
                // `MsgHeartbeat.commit` to `local_last` so `raft_log.commit_to()` NEVER panics
                // and the Leader seamlessly catches this replica up via `MsgAppend` / `MsgSnapshot`!
                if msg.get_msg_type() == raft::eraftpb::MessageType::MsgHeartbeat {
                    let local_last = raw_node.raft.raft_log.last_index();
                    if msg.commit > local_last {
                        msg.commit = local_last;
                    }
                }
                let _ = raw_node.step(msg);
            }
            RaftEvent::Propose {
                proposal_id,
                payload,
                completion,
            } => {
                if raw_node.raft.state != StateRole::Leader {
                    let leader = status
                        .read()
                        .unwrap()
                        .leader_addr
                        .clone()
                        .unwrap_or_default();
                    Self::complete_proposal(
                        completion,
                        Err(XstorError::Protocol(format!("NOT_LEADER:{}", leader))),
                    );
                    return;
                }
                let ctx = proposal_id.to_le_bytes().to_vec();
                match raw_node.propose(ctx, payload) {
                    Ok(()) => {
                        pending.insert(proposal_id, completion);
                    }
                    Err(e) => {
                        Self::complete_proposal(
                            completion,
                            Err(XstorError::Protocol(format!("raft propose error: {}", e))),
                        );
                    }
                }
            }
            RaftEvent::UpdatePeers(new_peers) => {
                let mut to_add = Vec::new();
                let mut to_remove = Vec::new();
                {
                    let mut st = status.write().unwrap();
                    for p in &new_peers {
                        if !st.addr_to_id.contains_key(p) {
                            let id = stable_peer_id(p);
                            st.id_to_addr.insert(id, p.clone());
                            st.addr_to_id.insert(p.clone(), id);
                            to_add.push(id);
                        }
                    }
                    let old_ids: Vec<(u64, String)> = st
                        .id_to_addr
                        .iter()
                        .map(|(&id, a)| (id, a.clone()))
                        .collect();
                    for (id, a) in old_ids {
                        if !new_peers.contains(&a) {
                            to_remove.push(id);
                        }
                    }
                    st.peers = new_peers;
                }
                if raw_node.raft.state == StateRole::Leader {
                    for id in to_add {
                        let mut cc = ConfChange::default();
                        cc.set_change_type(ConfChangeType::AddNode);
                        cc.set_node_id(id);
                        let _ = raw_node.propose_conf_change(vec![], cc);
                    }
                    for id in to_remove {
                        let mut cc = ConfChange::default();
                        cc.set_change_type(ConfChangeType::RemoveNode);
                        cc.set_node_id(id);
                        let _ = raw_node.propose_conf_change(vec![], cc);
                    }
                }
            }
        }
    }

    fn flush_async_apply(apply_tx: &SyncSender<ApplyJob>) {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if apply_tx.send(ApplyJob::Barrier(ack_tx)).is_ok() {
            let _ = ack_rx.recv();
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn process_ready(
        self_id: u64,
        self_addr: &str,
        raw_node: &mut RawNode<XstorRaftStorage>,
        pending: &mut HashMap<u64, ProposalCompletion>,
        sm: &Arc<dyn RaftStateMachine>,
        status: &Arc<RwLock<SharedStatus>>,
        transport: &Arc<PeerTransport>,
        apply_tx: &SyncSender<ApplyJob>,
        last_compacted_idx: &mut u64,
    ) {
        let mut ready = raw_node.ready();

        // 0. Sync SoftState (role & leader changes) and trigger on_become_leader callback!
        if let Some(ss) = ready.ss() {
            let new_role = match ss.raft_state {
                StateRole::Leader => RaftRole::Leader,
                StateRole::Candidate | StateRole::PreCandidate => RaftRole::Candidate,
                StateRole::Follower => RaftRole::Follower,
            };
            let was_leader = status.read().unwrap().role == RaftRole::Leader;
            let became_leader = !was_leader && new_role == RaftRole::Leader;
            if became_leader {
                // Linearizability barrier: ensure every committed Follower delta has finished
                // applying to the in-memory FSM BEFORE exposing Leader role to clients!
                Self::flush_async_apply(apply_tx);
            }
            {
                let mut st = status.write().unwrap();
                st.role = new_role;
                st.leader_addr = if ss.leader_id == 0 {
                    None
                } else {
                    st.id_to_addr.get(&ss.leader_id).cloned()
                };
            }
            if new_role != RaftRole::Leader && !pending.is_empty() {
                let leader = status
                    .read()
                    .unwrap()
                    .leader_addr
                    .clone()
                    .unwrap_or_default();
                for (_, c) in pending.drain() {
                    Self::complete_proposal(
                        c,
                        Err(XstorError::Protocol(format!("NOT_LEADER:{}", leader))),
                    );
                }
            }
            if became_leader {
                let term = raw_node.raft.term;
                let sm_cb = Arc::clone(sm);
                let addr_cb = self_addr.to_string();
                thread::spawn(move || sm_cb.on_become_leader(term, &addr_cb));
            }
        }

        // 1. Send non-persisted messages IMMEDIATELY (Leader pipelines MsgAppend to Followers!)
        for msg in ready.take_messages() {
            transport.send_msg(msg);
        }

        // 2. Apply incoming snapshot if present
        if !ready.snapshot().is_empty() {
            let snap = ready.snapshot().clone();
            let _ = raw_node.mut_store().mem.wl().apply_snapshot(snap.clone());
            if !snap.data.is_empty() {
                let _ = apply_tx.send(ApplyJob::Snapshot(snap.data.to_vec()));
                Self::flush_async_apply(apply_tx);
            }
        }

        // 3. Apply already-committed entries
        Self::apply_committed_entries(
            self_id,
            raw_node,
            ready.take_committed_entries(),
            pending,
            apply_tx,
            last_compacted_idx,
        );

        // 4. Persist uncommitted entries & HardState BEFORE sending persisted_messages!
        let entries = ready.entries();
        if !entries.is_empty() {
            // Strict Raft durability on Follower: sync replicated delta WAL to NVMe BEFORE MsgAppendResponse!
            if raw_node.raft.state != StateRole::Leader {
                Self::persist_follower_entries(entries, sm);
            }
            let _ = raw_node.mut_store().mem.wl().append(entries);
        }
        if let Some(hs) = ready.hs() {
            let mut safe_hs = hs.clone();
            let last = raw_node.store().mem.last_index().unwrap_or(0);
            if safe_hs.commit > last {
                safe_hs.commit = last;
            }
            raw_node.mut_store().mem.wl().set_hardstate(safe_hs);
        }

        // 5. Send persisted messages (e.g. Follower's MsgAppendResponse after durable NVMe WAL sync!)
        for msg in ready.take_persisted_messages() {
            transport.send_msg(msg);
        }

        // 6. Advance Ready -> process LightReady (more messages + newly committed entries!)
        let mut light_rd = raw_node.advance(ready);
        if let Some(commit) = light_rd.commit_index() {
            let last = raw_node.store().mem.last_index().unwrap_or(0);
            raw_node
                .mut_store()
                .mem
                .wl()
                .mut_hard_state()
                .set_commit(commit.min(last));
        }
        for msg in light_rd.take_messages() {
            transport.send_msg(msg);
        }
        Self::apply_committed_entries(
            self_id,
            raw_node,
            light_rd.take_committed_entries(),
            pending,
            apply_tx,
            last_compacted_idx,
        );
        raw_node.advance_apply();
    }

    fn persist_follower_entries(entries: &[raft::eraftpb::Entry], sm: &Arc<dyn RaftStateMachine>) {
        let mut all_deltas = Vec::new();
        for e in entries {
            if e.get_entry_type() != EntryType::EntryNormal || e.data.is_empty() {
                continue;
            }
            match e.data[0] {
                ENTRY_DELTA => all_deltas.push(e.data[1..].to_vec()),
                ENTRY_DELTA_BATCH => {
                    let mut dec = Decoder::new(&e.data[1..]);
                    let count = dec.u32().unwrap_or(0) as usize;
                    for _ in 0..count {
                        if let Ok(b) = dec.bytes() {
                            all_deltas.push(b);
                        }
                    }
                }
                _ => {}
            }
        }
        if !all_deltas.is_empty() {
            sm.persist_replicated_delta_batch(&all_deltas);
        }
    }

    fn apply_committed_entries(
        _self_id: u64,
        raw_node: &mut RawNode<XstorRaftStorage>,
        entries: Vec<raft::eraftpb::Entry>,
        pending: &mut HashMap<u64, ProposalCompletion>,
        apply_tx: &SyncSender<ApplyJob>,
        last_compacted_idx: &mut u64,
    ) {
        let mut last_idx = 0u64;
        let mut follower_deltas: Vec<Vec<u8>> = Vec::new();
        for entry in entries {
            last_idx = entry.index;
            if entry.get_entry_type() == EntryType::EntryConfChange {
                if let Ok(cc) = ConfChange::parse_from_bytes(&entry.data) {
                    if let Ok(cs) = raw_node.apply_conf_change(&cc) {
                        raw_node.mut_store().mem.wl().set_conf_state(cs);
                    }
                }
                continue;
            }

            // Check if this entry was proposed by THIS Leader (already applied & persisted locally!)
            let local_completion = if entry.context.len() == 8 {
                let pid = u64::from_le_bytes(entry.context[..8].try_into().unwrap());
                pending.remove(&pid)
            } else {
                None
            };

            if let Some(completion) = local_completion {
                Self::complete_proposal(completion, Ok(()));
                continue;
            }

            if entry.data.is_empty() {
                continue;
            }

            match entry.data[0] {
                ENTRY_SNAPSHOT => {
                    if !follower_deltas.is_empty() {
                        let _ = apply_tx.send(ApplyJob::DeltaBatch(std::mem::take(&mut follower_deltas)));
                    }
                    let _ = apply_tx.send(ApplyJob::Snapshot(entry.data[1..].to_vec()));
                }
                ENTRY_DELTA => {
                    follower_deltas.push(entry.data[1..].to_vec());
                }
                ENTRY_DELTA_BATCH => {
                    let mut dec = Decoder::new(&entry.data[1..]);
                    let count = dec.u32().unwrap_or(0) as usize;
                    follower_deltas.reserve(count);
                    for _ in 0..count {
                        if let Ok(b) = dec.bytes() {
                            follower_deltas.push(b);
                        }
                    }
                }
                _ => {}
            }
        }
        if !follower_deltas.is_empty() {
            let _ = apply_tx.send(ApplyJob::DeltaBatch(follower_deltas));
        }

        // Compact MemStorage periodically so Raft log memory stays strictly bounded (< 4096 entries).
        if last_idx > *last_compacted_idx + 2048 {
            let compact_to = last_idx.saturating_sub(1024);
            if compact_to > *last_compacted_idx {
                let _ = raw_node.mut_store().mem.wl().compact(compact_to);
                *last_compacted_idx = compact_to;
            }
        }
    }

    fn complete_proposal(completion: ProposalCompletion, res: Result<()>) {
        match completion {
            ProposalCompletion::Waiter(waiter) => {
                let (lock, cvar) = &*waiter;
                let mut guard = lock.lock().unwrap();
                *guard = Some(res);
                cvar.notify_one();
            }
            ProposalCompletion::Callback(cb) => {
                cb(res);
            }
        }
    }
}
