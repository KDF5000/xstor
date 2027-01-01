//! 5-Node Raft-Replicated Root Control Plane (embedded in `xstor-server`).
//!
//! - Uses `RaftGroup` for real Leader election, heartbeats, and majority quorum replication (3/5).
//! - Persists topology & epoch snapshot into the local `ChunkStore`'s reserved `ROOT_CHUNK_ID = 0`
//!   on EVERY Root replica (breaking the chicken-and-egg bootstrap with ZERO external dependencies!).
//! - `RootClient` supports comma-separated seed/DNS endpoints and automatic Leader redirect/failover.

use std::collections::{HashMap, HashSet};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use xstor_core::{ChunkId, DiskId, DiskRole, Result, XstorError};
use xstor_engine::ChunkStore;

use crate::raft::{RaftGroup, RaftStateMachine};
use crate::types::{
    ClusterView, DiskInfo, MetaReplicaPlacement, MetaShardRoute, NodeId, ReplicaLoc,
};
use crate::wire::{
    load_ab_snapshot, now_ms, persist_ab_snapshot, read_frame, write_frame, Decoder, Encoder,
};

/// Compact per-disk status entry inside a single process-level `NodeHeartbeat` RPC (~23B/disk).
/// Designed for high-density 36–60 disk JBOD/JBOF servers: 60 disks fit inside a single 1500B MTU!
#[derive(Debug, Clone)]
pub struct CompactDiskHeartbeat {
    pub disk_id: DiskId,
    pub profile: String,
    pub role: DiskRole,
    pub capacity_bytes: u64,
    pub free_bytes: u64,
}

fn encode_profile_code(profile: &str) -> u8 {
    let p = profile.trim().to_ascii_lowercase();
    if p.contains("raw-uring") || p.contains("iouring") {
        0
    } else if p.contains("spdk") {
        1
    } else if p.contains("ext4") {
        2
    } else {
        255
    }
}

fn decode_profile_code(code: u8) -> Option<&'static str> {
    match code {
        0 => Some("raw-uring (Path A)"),
        1 => Some("spdk-nvme (Path B)"),
        2 => Some("ext4-direct (Baseline)"),
        _ => None,
    }
}

/// Reserved ChunkIds on Root node's local disk for crash-safe A/B self-bootstrapping Root state.
pub const ROOT_CHUNK_A: ChunkId = 0;
pub const ROOT_CHUNK_B: ChunkId = 1;

#[repr(u8)]
enum RootOp {
    GetClusterView = 1,
    RegisterDisk = 2,
    RegisterMetaShard = 3,
    MarkDiskDead = 4,
    AllocReplicas = 5,
    ReplaceRootMember = 6,
    NextChunkId = 7,
    SetMetaProfile = 8,
    ScheduleMetaShard = 9,
    SetTrashTtl = 10,
    AcquireCustodianLease = 11,
    SplitMetaShard = 12,
    /// Process-level compact batched heartbeat reporting all local disks in 1 tiny RPC (~23B/disk).
    NodeHeartbeat = 14,
    /// Epoch-conditional ClusterView fetch: returns 9 bytes (`not_modified`) if `since_epoch == epoch`!
    GetClusterViewIfChanged = 15,
}

const OK: u8 = 0;
const ERR: u8 = 1;

struct RootState {
    epoch: u64,
    next_chunk_id: ChunkId,
    alloc_cursor: usize,
    root_leader: String,
    root_peers: Vec<String>,
    /// Cluster-wide strict storage engine profile for ALL Meta-Shard replicas
    /// (e.g. `"spdk-nvme"`, `"raw-uring"`, `"ext4-direct"`). Guarantees homogeneous Raft performance!
    meta_storage_profile: String,
    /// Cluster-wide Trash / Recycle Bin TTL in milliseconds (`0` = immediate async GC).
    trash_ttl_ms: u64,
    disks: HashMap<(NodeId, DiskId), DiskInfo>,
    /// Disks explicitly marked DEAD by an operator (`MarkDiskDead`); heartbeat auto-heal will NOT
    /// revive manually fenced disks, whereas transient heartbeat timeouts auto-heal on next heartbeat!
    manual_dead: HashSet<(NodeId, DiskId)>,
    meta_shards: HashMap<u32, MetaShardRoute>,
    /// Active-Standby Custodian HA lease holder & expiration timestamp (ms).
    custodian_holder: String,
    custodian_expire_ms: u64,
}

impl RootState {
    fn to_view(&self) -> ClusterView {
        let mut disks: Vec<DiskInfo> = self.disks.values().cloned().collect();
        disks.sort_by_key(|d| (d.node_id, d.disk_id));
        let mut meta_shards: Vec<MetaShardRoute> = self.meta_shards.values().cloned().collect();
        meta_shards.sort_by_key(|m| m.shard_id);
        ClusterView {
            epoch: self.epoch,
            root_leader: self.root_leader.clone(),
            root_peers: self.root_peers.clone(),
            meta_storage_profile: self.meta_storage_profile.clone(),
            trash_ttl_ms: self.trash_ttl_ms,
            disks,
            meta_shards,
        }
    }

    fn encode_snapshot(&self) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u64(self.next_chunk_id);
        enc.cluster_view(&self.to_view());
        enc.into_bytes()
    }

    fn decode_snapshot(raw: &[u8]) -> Result<Self> {
        let mut dec = Decoder::new(raw);
        let next_chunk_id = dec.u64()?;
        let view = dec.cluster_view()?;
        let mut disks = HashMap::new();
        for d in view.disks {
            disks.insert((d.node_id, d.disk_id), d);
        }
        let mut meta_shards = HashMap::new();
        for m in view.meta_shards {
            meta_shards.insert(m.shard_id, m);
        }
        Ok(Self {
            epoch: view.epoch,
            next_chunk_id,
            alloc_cursor: 0,
            root_leader: view.root_leader,
            root_peers: view.root_peers,
            meta_storage_profile: view.meta_storage_profile,
            trash_ttl_ms: view.trash_ttl_ms,
            disks,
            manual_dead: HashSet::new(),
            meta_shards,
            custodian_holder: String::new(),
            custodian_expire_ms: 0,
        })
    }

    /// Resolve the cluster-wide homogeneous engine for Meta-Shards.
    /// If `meta_storage_profile` is unset, automatically picks the highest-performance engine
    /// (`spdk-nvme` > `raw-uring` > `ext4-direct`) that has >= `need_nodes` distinct healthy nodes!
    fn resolve_homogeneous_meta_profile(&self, need_nodes: usize) -> String {
        let explicit = self.meta_storage_profile.trim().to_ascii_lowercase();
        if !explicit.is_empty() && explicit != "any" {
            return explicit;
        }
        for prof in ["spdk-nvme", "raw-uring", "ext4-direct"] {
            let distinct_nodes: HashSet<NodeId> = self
                .disks
                .values()
                .filter(|d| d.alive && d.profile.to_ascii_lowercase().contains(prof))
                .map(|d| d.node_id)
                .collect();
            if distinct_nodes.len() >= need_nodes {
                return prof.to_string();
            }
        }
        String::new()
    }

    /// Pick `count` strictly homogeneous disks across distinct racks/nodes for a Meta-Shard,
    /// balancing load across disks with the fewest existing Meta-Shard replicas.
    fn pick_meta_placements(
        &self,
        shard_id: u32,
        count: usize,
        exclude_nodes: &HashSet<NodeId>,
        base_port: u16,
    ) -> Result<(String, Vec<MetaReplicaPlacement>)> {
        let prof = self.resolve_homogeneous_meta_profile(count);
        let mut disk_load: HashMap<(NodeId, DiskId), usize> = HashMap::new();
        for m in self.meta_shards.values() {
            for pl in &m.placements {
                *disk_load.entry((pl.node_id, pl.disk_id)).or_insert(0) += 1;
            }
        }
        let mut candidates: Vec<DiskInfo> = self
            .disks
            .values()
            .filter(|d| {
                d.alive
                    && !exclude_nodes.contains(&d.node_id)
                    && (prof.is_empty() || d.profile.to_ascii_lowercase().contains(&prof))
            })
            .cloned()
            .collect();
        // Sort by (role priority: Meta < Any < Data, existing meta load, node_id, disk_id)
        // so dedicated `role=meta` disks are strictly preferred, while still allowing automatic
        // fallback to `Any`/`Data` disks on extreme failover (followed by Custodian background Drain!).
        candidates.sort_by_key(|d| {
            let role_prio: u8 = match d.role {
                crate::types::DiskRole::Meta => 0,
                crate::types::DiskRole::Any => 1,
                crate::types::DiskRole::Data => 2,
            };
            (
                role_prio,
                *disk_load.get(&(d.node_id, d.disk_id)).unwrap_or(&0),
                d.node_id,
                d.disk_id,
            )
        });

        let mut chosen = Vec::with_capacity(count);
        let mut used_nodes = HashSet::new();
        let mut used_racks = HashSet::new();
        for d in &candidates {
            if chosen.len() >= count {
                break;
            }
            if !used_nodes.contains(&d.node_id) && !used_racks.contains(&d.rack) {
                used_nodes.insert(d.node_id);
                used_racks.insert(d.rack.clone());
                chosen.push(d.clone());
            }
        }
        if chosen.len() < count {
            for d in &candidates {
                if chosen.len() >= count {
                    break;
                }
                if used_nodes.insert(d.node_id) {
                    chosen.push(d.clone());
                }
            }
        }
        if chosen.len() < count {
            return Err(XstorError::Protocol(format!(
                "not enough healthy homogeneous nodes for Meta-Shard {} (profile='{}', need={}, found={})",
                shard_id,
                prof,
                count,
                chosen.len()
            )));
        }

        let placements = chosen
            .into_iter()
            .map(|d| {
                let host = d
                    .data_addr
                    .rsplit_once(':')
                    .map(|(h, _)| h)
                    .unwrap_or("127.0.0.1");
                let port = base_port
                    .wrapping_add((shard_id as u16) * 10)
                    .wrapping_add(d.node_id as u16);
                MetaReplicaPlacement {
                    node_id: d.node_id,
                    disk_id: d.disk_id,
                    raft_addr: format!("{}:{}", host, port),
                }
            })
            .collect();
        Ok((prof, placements))
    }
}

struct RootStateMachine {
    state: Arc<RwLock<RootState>>,
    backing_store: Option<Arc<ChunkStore>>,
}

impl RootStateMachine {
    fn persist_bytes(&self, bytes: &[u8], epoch: u64) {
        if let Some(ref store) = self.backing_store {
            let _ = persist_ab_snapshot(store, ROOT_CHUNK_A, ROOT_CHUNK_B, epoch, bytes);
        }
    }
}

impl RaftStateMachine for RootStateMachine {
    fn export_snapshot(&self) -> Vec<u8> {
        self.state.read().unwrap().encode_snapshot()
    }

    fn import_snapshot(&self, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let decoded = RootState::decode_snapshot(data)?;
        let epoch = decoded.epoch;
        *self.state.write().unwrap() = decoded;
        self.persist_bytes(data, epoch);
        Ok(())
    }

    fn on_become_leader(&self, term: u64, leader_addr: &str) {
        let mut st = self.state.write().unwrap();
        st.root_leader = leader_addr.to_string();
        st.epoch += 1;
        println!(
            "[xstor-root] Elected Root Raft LEADER at {} (term={}, peers={})",
            leader_addr,
            term,
            st.root_peers.len()
        );
    }
}

pub struct RootServer {
    listen_addr: String,
    sm: Arc<RootStateMachine>,
    raft: Arc<RaftGroup>,
    stop: Arc<AtomicBool>,
    /// Pre-serialized `ClusterView` payload cached per `(epoch, leader)` so 5,000+ nodes polling
    /// on topology change share one serialized byte buffer with zero redundant disk scans!
    view_cache: RwLock<(u64, String, Arc<Vec<u8>>)>,
}

impl RootServer {
    pub fn new(
        listen_addr: String,
        root_peers: Vec<String>,
        backing_store: Option<Arc<ChunkStore>>,
    ) -> Result<Self> {
        let peers = if root_peers.is_empty() {
            vec![listen_addr.clone()]
        } else {
            root_peers
        };

        let mut init_state = RootState {
            epoch: 1,
            next_chunk_id: 10_000,
            alloc_cursor: 0,
            root_leader: listen_addr.clone(),
            root_peers: peers.clone(),
            meta_storage_profile: String::new(),
            trash_ttl_ms: 0,
            disks: HashMap::new(),
            manual_dead: HashSet::new(),
            meta_shards: HashMap::new(),
            custodian_holder: String::new(),
            custodian_expire_ms: 0,
        };

        // Self-bootstrap from local disk0 crash-safe A/B snapshot slots (ChunkId 0 / 1).
        if let Some(ref store) = backing_store {
            if let Some((_, raw)) = load_ab_snapshot(store, ROOT_CHUNK_A, ROOT_CHUNK_B) {
                if let Ok(mut dec) = RootState::decode_snapshot(&raw) {
                    dec.root_peers = peers.clone();
                    init_state = dec;
                }
            }
        }

        let stop = Arc::new(AtomicBool::new(false));
        let sm = Arc::new(RootStateMachine {
            state: Arc::new(RwLock::new(init_state)),
            backing_store,
        });
        let raft = RaftGroup::new(listen_addr.clone(), peers, sm.clone(), Arc::clone(&stop));

        // Heartbeat watchdog: on the Root Leader, automatically mark any disk DEAD if its
        // D-Server stops heartbeating for > 10 seconds (e.g. process crash / kill -9).
        // CRITICAL: On Follower -> Leader promotion, reset `last_heartbeat_ms = now` for all
        // alive disks (Leader Election Grace Period) because normal heartbeats only update
        // the active Leader's RAM and are not replicated to Followers on every tick!
        {
            let wd_sm = Arc::clone(&sm);
            let wd_raft = Arc::clone(&raft);
            let wd_stop = Arc::clone(&stop);
            thread::spawn(move || {
                let mut was_leader = false;
                while !wd_stop.load(Ordering::Relaxed) {
                    thread::sleep(Duration::from_secs(1));
                    let is_leader = wd_raft.is_leader();
                    if !is_leader {
                        was_leader = false;
                        continue;
                    }
                    let now = now_ms();
                    if !was_leader {
                        was_leader = true;
                        // Freshly elected Root Leader: grant a full heartbeat grace window
                        // to all currently alive disks so stale Follower timestamps NEVER
                        // trigger a false-positive cluster-wide DEAD storm!
                        let mut st = wd_sm.state.write().unwrap();
                        for d in st.disks.values_mut() {
                            if d.alive {
                                d.last_heartbeat_ms = now;
                            }
                        }
                        continue;
                    }
                    let mut changed = false;
                    {
                        let mut st = wd_sm.state.write().unwrap();
                        let mut newly_dead = HashSet::new();
                        for (&key, d) in st.disks.iter_mut() {
                            if d.alive
                                && d.last_heartbeat_ms > 0
                                && now.saturating_sub(d.last_heartbeat_ms) > 10_000
                            {
                                d.alive = false;
                                newly_dead.insert(key);
                                changed = true;
                            }
                        }
                        // Automatic Meta-Shard replica failover: if a scheduled Meta-Shard replica's
                        // disk went DEAD, replace it strictly on another healthy node with the SAME
                        // cluster-wide `meta_storage_profile`!
                        if !newly_dead.is_empty() {
                            let shard_ids: Vec<u32> = st.meta_shards.keys().copied().collect();
                            for sid in shard_ids {
                                let (has_dead, existing_nodes, base_port) = {
                                    let Some(m) = st.meta_shards.get(&sid) else {
                                        continue;
                                    };
                                    let dead = m
                                        .placements
                                        .iter()
                                        .any(|pl| newly_dead.contains(&(pl.node_id, pl.disk_id)));
                                    let nodes: HashSet<NodeId> =
                                        m.placements.iter().map(|pl| pl.node_id).collect();
                                    let bp = m
                                        .placements
                                        .first()
                                        .and_then(|pl| pl.raft_addr.rsplit_once(':'))
                                        .and_then(|(_, p)| p.parse::<u16>().ok())
                                        .map(|p| {
                                            p.saturating_sub((sid as u16) * 10)
                                                .saturating_sub(m.placements[0].node_id as u16)
                                        })
                                        .unwrap_or(19010);
                                    (dead, nodes, bp)
                                };
                                if !has_dead {
                                    continue;
                                }
                                let dead_count = st
                                    .meta_shards
                                    .get(&sid)
                                    .map(|m| {
                                        m.placements
                                            .iter()
                                            .filter(|pl| {
                                                newly_dead.contains(&(pl.node_id, pl.disk_id))
                                            })
                                            .count()
                                    })
                                    .unwrap_or(0);
                                if let Ok((_, replacements)) = st.pick_meta_placements(
                                    sid,
                                    dead_count,
                                    &existing_nodes,
                                    base_port,
                                ) {
                                    if let Some(m) = st.meta_shards.get_mut(&sid) {
                                        m.placements.retain(|pl| {
                                            !newly_dead.contains(&(pl.node_id, pl.disk_id))
                                        });
                                        m.placements.extend(replacements);
                                        m.peer_addrs = m
                                            .placements
                                            .iter()
                                            .map(|pl| pl.raft_addr.clone())
                                            .collect();
                                        m.epoch += 1;
                                        changed = true;
                                    }
                                }
                            }
                        }
                        if changed {
                            st.epoch += 1;
                        }
                    }
                    if changed {
                        let (snap, epoch) = {
                            let st = wd_sm.state.read().unwrap();
                            (st.encode_snapshot(), st.epoch)
                        };
                        wd_sm.persist_bytes(&snap, epoch);
                        let _ = wd_raft.replicate_quorum();
                    }
                }
            });
        }

        Ok(Self {
            listen_addr,
            sm,
            raft,
            stop,
            view_cache: RwLock::new((0, String::new(), Arc::new(Vec::new()))),
        })
    }

    pub fn stop_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stop)
    }

    fn require_leader(&self) -> std::result::Result<(), Vec<u8>> {
        if self.raft.is_leader() {
            Ok(())
        } else {
            let leader = self.raft.leader_addr().unwrap_or_default();
            Err(Self::err(&format!("NOT_LEADER:{}", leader)))
        }
    }

    /// Async `tokio` Root RPC server supporting 10,000+ persistent keep-alive connections from
    /// hyperscale `xstor-server` fleets with zero OS thread-per-connection explosion.
    pub fn serve(self: &Arc<Self>) -> Result<()> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("xstor-root-net")
            .enable_all()
            .build()
            .map_err(|e| XstorError::Protocol(format!("root tokio runtime: {}", e)))?;
        let srv = Arc::clone(self);
        rt.block_on(async move {
            let listener = tokio::net::TcpListener::bind(&srv.listen_addr).await?;
            loop {
                if srv.stop.load(Ordering::Relaxed) {
                    break;
                }
                match tokio::time::timeout(Duration::from_millis(200), listener.accept()).await {
                    Ok(Ok((mut stream, _))) => {
                        let _ = stream.set_nodelay(true);
                        let srv_c = Arc::clone(&srv);
                        tokio::spawn(async move {
                            let mut len_buf = [0u8; 4];
                            let mut req_buf = Vec::with_capacity(2048);
                            while !srv_c.stop.load(Ordering::Relaxed) {
                                // Generous 60s idle read timeout so persistent keep-alive connections
                                // from 2s-5s heartbeat nodes stay open indefinitely without churn.
                                match tokio::time::timeout(
                                    Duration::from_secs(60),
                                    stream.read_exact(&mut len_buf),
                                )
                                .await
                                {
                                    Ok(Ok(_)) => {}
                                    _ => break,
                                }
                                let len = u32::from_le_bytes(len_buf) as usize;
                                if len == 0 || len > 32 * 1024 * 1024 {
                                    break;
                                }
                                req_buf.resize(len, 0);
                                if tokio::time::timeout(
                                    Duration::from_secs(10),
                                    stream.read_exact(&mut req_buf),
                                )
                                .await
                                .map(|r| r.is_ok())
                                .unwrap_or(false)
                                {
                                    let resp = if let Some(raft_resp) =
                                        srv_c.raft.try_handle_rpc(&req_buf)
                                    {
                                        raft_resp
                                    } else {
                                        srv_c.dispatch(&req_buf)
                                    };
                                    let rlen = (resp.len() as u32).to_le_bytes();
                                    if stream.write_all(&rlen).await.is_err()
                                        || stream.write_all(&resp).await.is_err()
                                    {
                                        break;
                                    }
                                } else {
                                    break;
                                }
                            }
                        });
                    }
                    Ok(Err(_)) => break,
                    Err(_) => continue,
                }
            }
            Ok(())
        })
    }

    fn encoded_cluster_view(&self) -> (u64, Arc<Vec<u8>>) {
        let cur_epoch = self.sm.state.read().unwrap().epoch;
        let cur_leader = self.raft.leader_addr().unwrap_or_default();
        {
            let cache = self.view_cache.read().unwrap();
            if cache.0 == cur_epoch && cache.1 == cur_leader && !cache.2.is_empty() {
                return (cur_epoch, Arc::clone(&cache.2));
            }
        }
        let mut view = self.sm.state.read().unwrap().to_view();
        let epoch = view.epoch;
        if !cur_leader.is_empty() {
            view.root_leader = cur_leader.clone();
        }
        view.root_peers = self.raft.peers();
        let mut enc = Encoder::new();
        enc.cluster_view(&view);
        let bytes = Arc::new(enc.into_bytes());
        {
            let mut cache = self.view_cache.write().unwrap();
            *cache = (epoch, cur_leader, Arc::clone(&bytes));
        }
        (epoch, bytes)
    }

    fn persist_and_replicate(&self) -> std::result::Result<(), Vec<u8>> {
        let (snap, epoch) = {
            let st = self.sm.state.read().unwrap();
            (st.encode_snapshot(), st.epoch)
        };
        self.sm.persist_bytes(&snap, epoch);
        if let Err(e) = self.raft.replicate_quorum() {
            return Err(Self::err(&e.to_string()));
        }
        Ok(())
    }

    fn dispatch(&self, req: &[u8]) -> Vec<u8> {
        if req.is_empty() {
            return Self::err("empty root req");
        }
        let op = req[0];
        let mut dec = Decoder::new(&req[1..]);

        match op {
            // Serve ClusterView from the active Root Leader so callers & Ops Console always
            // observe fresh `last_heartbeat_ms` and `free_bytes` (RootClient redirects automatically).
            x if x == RootOp::GetClusterView as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let (_, view_bytes) = self.encoded_cluster_view();
                let mut out = Vec::with_capacity(1 + view_bytes.len());
                out.push(OK);
                out.extend_from_slice(&view_bytes);
                out
            }
            x if x == RootOp::GetClusterViewIfChanged as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let since_epoch = dec.u64().unwrap_or(0);
                let cur_epoch = self.sm.state.read().unwrap().epoch;
                if since_epoch == cur_epoch && since_epoch > 0 {
                    let mut enc = Encoder::new();
                    enc.u8(OK);
                    enc.u8(0); // 0 = Not Modified (9-byte response!)
                    enc.u64(cur_epoch);
                    return enc.into_bytes();
                }
                let (ep, view_bytes) = self.encoded_cluster_view();
                let mut out = Vec::with_capacity(10 + view_bytes.len());
                out.push(OK);
                out.push(1); // 1 = Full View follows
                out.extend_from_slice(&ep.to_le_bytes());
                out.extend_from_slice(&view_bytes);
                out
            }
            x if x == RootOp::NodeHeartbeat as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let (Ok(node_id), Ok(rack), Ok(data_addr), Ok(disk_count)) =
                    (dec.u32(), dec.str(), dec.str(), dec.u32())
                else {
                    return Self::err("bad NodeHeartbeat header");
                };
                let now = now_ms();
                let mut parsed = Vec::with_capacity(disk_count as usize);
                for _ in 0..(disk_count as usize) {
                    let (Ok(disk_id), Ok(pcode), Ok(role_u8), Ok(cap), Ok(free)) =
                        (dec.u32(), dec.u8(), dec.u8(), dec.u64(), dec.u64())
                    else {
                        return Self::err("bad NodeHeartbeat disk entry");
                    };
                    let profile = match decode_profile_code(pcode) {
                        Some(s) => s.to_string(),
                        None => match dec.str() {
                            Ok(s) => s,
                            Err(_) => return Self::err("bad NodeHeartbeat custom profile"),
                        },
                    };
                    parsed.push((disk_id, profile, DiskRole::from_u8(role_u8), cap, free));
                }
                // Single lock acquisition for ALL disks in this process (even 60+ high-density disks!).
                let should_rep = {
                    let mut st = self.sm.state.write().unwrap();
                    let mut topology_changed = false;
                    for (disk_id, profile, role, capacity_bytes, free_bytes) in parsed {
                        let key = (node_id, disk_id);
                        let is_manual_dead = st.manual_dead.contains(&key);
                        let alive = !is_manual_dead;
                        if let Some(existing) = st.disks.get_mut(&key) {
                            let revived = !existing.alive && alive;
                            let meta_changed = existing.role != role
                                || existing.data_addr != data_addr
                                || existing.rack != rack;
                            existing.alive = alive;
                            existing.capacity_bytes = capacity_bytes;
                            existing.free_bytes = free_bytes;
                            existing.last_heartbeat_ms = now;
                            if meta_changed {
                                existing.role = role;
                                existing.data_addr = data_addr.clone();
                                existing.rack = rack.clone();
                                existing.profile = profile;
                            }
                            if revived || meta_changed {
                                topology_changed = true;
                            }
                        } else {
                            st.disks.insert(
                                key,
                                DiskInfo {
                                    node_id,
                                    rack: rack.clone(),
                                    data_addr: data_addr.clone(),
                                    disk_id,
                                    profile,
                                    capacity_bytes,
                                    free_bytes,
                                    alive,
                                    last_heartbeat_ms: now,
                                    role,
                                },
                            );
                            topology_changed = true;
                        }
                    }
                    if topology_changed {
                        st.epoch += 1;
                    }
                    topology_changed
                };
                if should_rep {
                    if let Err(e) = self.persist_and_replicate() {
                        return e;
                    }
                }
                vec![OK]
            }
            x if x == RootOp::RegisterDisk as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let Ok(mut info) = dec.disk_info() else {
                    return Self::err("bad disk_info");
                };
                info.last_heartbeat_ms = now_ms();
                let should_rep = {
                    let mut st = self.sm.state.write().unwrap();
                    let key = (info.node_id, info.disk_id);
                    let is_manual_dead = st.manual_dead.contains(&key);
                    let was_dead = st.disks.get(&key).map(|p| !p.alive).unwrap_or(false);
                    if is_manual_dead {
                        info.alive = false;
                    } else {
                        info.alive = true;
                    }
                    let is_new = !st.disks.contains_key(&key);
                    let role_changed = st
                        .disks
                        .get(&key)
                        .map(|p| p.role != info.role)
                        .unwrap_or(false);
                    let revived = was_dead && info.alive;
                    st.disks.insert(key, info);
                    if is_new || revived || role_changed {
                        st.epoch += 1;
                    }
                    is_new || revived || role_changed
                };
                if should_rep {
                    if let Err(e) = self.persist_and_replicate() {
                        return e;
                    }
                }
                vec![OK]
            }
            x if x == RootOp::RegisterMetaShard as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let Ok(mut route) = dec.meta_route() else {
                    return Self::err("bad meta_route");
                };
                {
                    let mut st = self.sm.state.write().unwrap();
                    if route.placements.is_empty() {
                        if let Some(existing) = st.meta_shards.get(&route.shard_id) {
                            route.placements = existing.placements.clone();
                        }
                    }
                    st.meta_shards.insert(route.shard_id, route);
                    st.epoch += 1;
                }
                if let Err(e) = self.persist_and_replicate() {
                    return e;
                }
                vec![OK]
            }
            x if x == RootOp::MarkDiskDead as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let (Ok(node_id), Ok(disk_id)) = (dec.u32(), dec.u32()) else {
                    return Self::err("bad MarkDiskDead args");
                };
                {
                    let mut st = self.sm.state.write().unwrap();
                    if let Some(d) = st.disks.get_mut(&(node_id, disk_id)) {
                        d.alive = false;
                        st.manual_dead.insert((node_id, disk_id));
                        st.epoch += 1;
                    } else {
                        return Self::err(&format!("disk ({}, {}) not found", node_id, disk_id));
                    }
                }
                if let Err(e) = self.persist_and_replicate() {
                    return e;
                }
                vec![OK]
            }
            x if x == RootOp::AllocReplicas as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let Ok(count) = dec.u32() else {
                    return Self::err("bad count");
                };
                let Ok(n_excl) = dec.u32() else {
                    return Self::err("bad exclude count");
                };
                let mut exclude_nodes = HashSet::new();
                for _ in 0..n_excl {
                    if let Ok(nid) = dec.u32() {
                        exclude_nodes.insert(nid);
                    }
                }
                let storage_profile = dec.str().unwrap_or_default();
                let profile_filter = storage_profile.trim().to_ascii_lowercase();
                let has_profile_filter = !profile_filter.is_empty() && profile_filter != "any";

                let (cid, chosen) = {
                    let mut st = self.sm.state.write().unwrap();
                    let now = now_ms();
                    let meta_disks: HashSet<(NodeId, DiskId)> = st
                        .meta_shards
                        .values()
                        .flat_map(|ms| ms.placements.iter().map(|p| (p.node_id, p.disk_id)))
                        .collect();
                    let mut candidates: Vec<DiskInfo> = st
                        .disks
                        .values()
                        .filter(|d| {
                            d.alive
                                && d.role != crate::types::DiskRole::Meta
                                && !exclude_nodes.contains(&d.node_id)
                                && now.saturating_sub(d.last_heartbeat_ms) <= 6_000
                                && d.free_bytes >= 64 * 1024
                                && (!has_profile_filter
                                    || d.profile.to_ascii_lowercase().contains(&profile_filter))
                        })
                        .cloned()
                        .collect();
                    if !meta_disks.is_empty() {
                        let non_meta: Vec<DiskInfo> = candidates
                            .iter()
                            .filter(|d| !meta_disks.contains(&(d.node_id, d.disk_id)))
                            .cloned()
                            .collect();
                        let distinct_non_meta_nodes: HashSet<NodeId> =
                            non_meta.iter().map(|d| d.node_id).collect();
                        if distinct_non_meta_nodes.len() >= count as usize {
                            candidates = non_meta;
                        }
                    }
                    // Stable order by (node_id, disk_id), then rotate by alloc_cursor so
                    // consecutive 64 MiB stripes spread evenly across ALL racks, nodes, and disks!
                    candidates.sort_by_key(|d| (d.node_id, d.disk_id));
                    if !candidates.is_empty() {
                        let rot = st.alloc_cursor % candidates.len();
                        candidates.rotate_left(rot);
                    }

                    let mut chosen = Vec::new();
                    let mut used_nodes = HashSet::new();
                    let mut used_racks = HashSet::new();

                    // Pass 1: Strict rack diversity (distinct rack AND distinct node).
                    for d in &candidates {
                        if chosen.len() >= count as usize {
                            break;
                        }
                        if !used_nodes.contains(&d.node_id) && !used_racks.contains(&d.rack) {
                            used_nodes.insert(d.node_id);
                            used_racks.insert(d.rack.clone());
                            chosen.push(d.clone());
                        }
                    }
                    // Pass 2: If fewer racks than replicas, allow distinct nodes.
                    if chosen.len() < count as usize {
                        for d in &candidates {
                            if chosen.len() >= count as usize {
                                break;
                            }
                            if used_nodes.insert(d.node_id) {
                                chosen.push(d.clone());
                            }
                        }
                    }
                    if chosen.len() < count as usize {
                        return Self::err(&format!(
                            "not enough healthy distinct nodes: need {}, found {}",
                            count,
                            chosen.len()
                        ));
                    }
                    let cid = st.next_chunk_id;
                    st.next_chunk_id += 1;
                    st.alloc_cursor = st.alloc_cursor.wrapping_add(1);
                    (cid, chosen)
                };
                // Replicate next_chunk_id advancement so a failover never reuses a ChunkId!
                if let Err(e) = self.persist_and_replicate() {
                    return e;
                }

                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.u32(chosen.len() as u32);
                for d in chosen {
                    enc.replica(&ReplicaLoc {
                        node_id: d.node_id,
                        data_addr: d.data_addr,
                        disk_id: d.disk_id,
                        chunk_id: cid,
                        version: 1,
                    });
                }
                enc.into_bytes()
            }
            x if x == RootOp::ReplaceRootMember as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let (Ok(old_addr), Ok(new_addr)) = (dec.str(), dec.str()) else {
                    return Self::err("bad ReplaceRootMember args");
                };
                let updated_peers = {
                    let mut st = self.sm.state.write().unwrap();
                    if let Some(pos) = st.root_peers.iter().position(|p| p == &old_addr) {
                        st.root_peers[pos] = new_addr;
                        st.epoch += 1;
                        st.root_peers.clone()
                    } else {
                        return Self::err(&format!("root peer '{}' not found", old_addr));
                    }
                };
                self.raft.update_peers(updated_peers);
                if let Err(e) = self.persist_and_replicate() {
                    return e;
                }
                vec![OK]
            }
            x if x == RootOp::NextChunkId as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let cid = {
                    let mut st = self.sm.state.write().unwrap();
                    let cid = st.next_chunk_id;
                    st.next_chunk_id += 1;
                    cid
                };
                if let Err(e) = self.persist_and_replicate() {
                    return e;
                }
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.u64(cid);
                enc.into_bytes()
            }
            x if x == RootOp::SetMetaProfile as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let Ok(profile) = dec.str() else {
                    return Self::err("bad SetMetaProfile args");
                };
                {
                    let mut st = self.sm.state.write().unwrap();
                    st.meta_storage_profile = profile.trim().to_ascii_lowercase();
                    st.epoch += 1;
                }
                if let Err(e) = self.persist_and_replicate() {
                    return e;
                }
                vec![OK]
            }
            x if x == RootOp::ScheduleMetaShard as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let (Ok(shard_id), Ok(start_key), Ok(end_key), Ok(replicas), Ok(base_port)) =
                    (dec.u32(), dec.str(), dec.str(), dec.u32(), dec.u32())
                else {
                    return Self::err("bad ScheduleMetaShard args");
                };
                let bp = if base_port == 0 {
                    19010u16
                } else {
                    base_port as u16
                };
                let route = {
                    let mut st = self.sm.state.write().unwrap();
                    let (chosen_prof, placements) = match st.pick_meta_placements(
                        shard_id,
                        replicas.max(1) as usize,
                        &HashSet::new(),
                        bp,
                    ) {
                        Ok(r) => r,
                        Err(e) => return Self::err(&e.to_string()),
                    };
                    if st.meta_storage_profile.is_empty() && !chosen_prof.is_empty() {
                        st.meta_storage_profile = chosen_prof;
                    }
                    let peer_addrs: Vec<String> =
                        placements.iter().map(|p| p.raft_addr.clone()).collect();
                    let leader_addr = peer_addrs.first().cloned().unwrap_or_default();
                    let next_epoch = st
                        .meta_shards
                        .get(&shard_id)
                        .map(|m| m.epoch + 1)
                        .unwrap_or(1);
                    let route = MetaShardRoute {
                        shard_id,
                        start_key,
                        end_key,
                        leader_addr,
                        peer_addrs,
                        placements,
                        epoch: next_epoch,
                    };
                    st.meta_shards.insert(shard_id, route.clone());
                    st.epoch += 1;
                    route
                };
                if let Err(e) = self.persist_and_replicate() {
                    return e;
                }
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.meta_route(&route);
                enc.into_bytes()
            }
            x if x == RootOp::SetTrashTtl as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let Ok(ttl_ms) = dec.u64() else {
                    return Self::err("bad SetTrashTtl args");
                };
                {
                    let mut st = self.sm.state.write().unwrap();
                    st.trash_ttl_ms = ttl_ms;
                    st.epoch += 1;
                }
                if let Err(e) = self.persist_and_replicate() {
                    return e;
                }
                vec![OK]
            }
            x if x == RootOp::AcquireCustodianLease as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let (Ok(holder_id), Ok(ttl_ms)) = (dec.str(), dec.u64()) else {
                    return Self::err("bad AcquireCustodianLease args");
                };
                let now = now_ms();
                let ttl = ttl_ms.clamp(1_000, 60_000);
                let (is_leader, cur_holder) = {
                    let mut st = self.sm.state.write().unwrap();
                    if st.custodian_holder.is_empty()
                        || st.custodian_holder == holder_id
                        || now >= st.custodian_expire_ms
                    {
                        st.custodian_holder = holder_id.clone();
                        st.custodian_expire_ms = now.saturating_add(ttl);
                        (true, holder_id)
                    } else {
                        (false, st.custodian_holder.clone())
                    }
                };
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.bool(is_leader);
                enc.str(&cur_holder);
                enc.into_bytes()
            }
            x if x == RootOp::SplitMetaShard as u8 => {
                if let Err(e) = self.require_leader() {
                    return e;
                }
                let (Ok(old_shard_id), Ok(new_shard_id), Ok(split_key), Ok(replicas), Ok(base_port)) =
                    (dec.u32(), dec.u32(), dec.str(), dec.u32(), dec.u32())
                else {
                    return Self::err("bad SplitMetaShard args");
                };
                if split_key.is_empty() {
                    return Self::err("split_key must not be empty");
                }
                let bp = if base_port == 0 { 19010u16 } else { base_port as u16 };
                let (old_route, new_route) = {
                    let mut st = self.sm.state.write().unwrap();
                    if st.meta_shards.contains_key(&new_shard_id) {
                        return Self::err(&format!("new_shard_id {} already exists", new_shard_id));
                    }
                    let Some(old) = st.meta_shards.get(&old_shard_id).cloned() else {
                        return Self::err(&format!("old_shard_id {} not found", old_shard_id));
                    };
                    if split_key.as_str() <= old.start_key.as_str()
                        || (!old.end_key.is_empty() && split_key.as_str() >= old.end_key.as_str())
                    {
                        return Self::err(&format!(
                            "split_key '{}' outside shard {} range ['{}', '{}')",
                            split_key, old_shard_id, old.start_key, old.end_key
                        ));
                    }
                    let (_, placements) = match st.pick_meta_placements(
                        new_shard_id,
                        replicas.max(1) as usize,
                        &HashSet::new(),
                        bp,
                    ) {
                        Ok(r) => r,
                        Err(e) => return Self::err(&e.to_string()),
                    };
                    let peer_addrs: Vec<String> =
                        placements.iter().map(|p| p.raft_addr.clone()).collect();
                    let leader_addr = peer_addrs.first().cloned().unwrap_or_default();
                    let new_r = MetaShardRoute {
                        shard_id: new_shard_id,
                        start_key: split_key.clone(),
                        end_key: old.end_key.clone(),
                        leader_addr,
                        peer_addrs,
                        placements,
                        epoch: 1,
                    };
                    let mut updated_old = old;
                    updated_old.end_key = split_key;
                    updated_old.epoch += 1;
                    st.meta_shards.insert(old_shard_id, updated_old.clone());
                    st.meta_shards.insert(new_shard_id, new_r.clone());
                    st.epoch += 1;
                    (updated_old, new_r)
                };
                if let Err(e) = self.persist_and_replicate() {
                    return e;
                }
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.meta_route(&old_route);
                enc.meta_route(&new_route);
                enc.into_bytes()
            }
            _ => Self::err("unknown RootOp"),
        }
    }

    fn err(msg: &str) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(ERR);
        enc.str(msg);
        enc.into_bytes()
    }
}

/// Resilient Root Client supporting DNS/comma-separated seeds + active Leader caching +
/// persistent keep-alive TCP connection reuse + automatic Leader redirect & failover!
#[derive(Clone)]
pub struct RootClient {
    seeds: Arc<RwLock<Vec<String>>>,
    /// Persistent keep-alive TCP connection reused across heartbeats & topology polls
    /// (zero per-heartbeat TCP handshake / zero TIME_WAIT churn at 5,000+ node scale!).
    conn: Arc<Mutex<Option<(String, TcpStream)>>>,
}

impl RootClient {
    /// Accepts a single address/DNS name OR comma-separated Root peer addresses.
    pub fn new(addr: impl Into<String>) -> Self {
        let raw = addr.into();
        let seeds: Vec<String> = raw
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        Self {
            seeds: Arc::new(RwLock::new(seeds)),
            conn: Arc::new(Mutex::new(None)),
        }
    }

    fn send_on_persistent(&self, target: &str, req: &[u8]) -> Result<Vec<u8>> {
        let mut guard = self.conn.lock().unwrap();
        // Fast path: reuse existing persistent TCP connection to `target`.
        if let Some((ref cur_target, ref mut stream)) = *guard {
            if cur_target == target {
                if write_frame(stream, req).is_ok() {
                    if let Ok(resp) = read_frame(stream) {
                        return Ok(resp);
                    }
                }
            }
            *guard = None;
        }
        // Connect fresh keep-alive socket and cache it for subsequent RPCs.
        let mut stream = TcpStream::connect(target)?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
        write_frame(&mut stream, req)?;
        let resp = read_frame(&mut stream)?;
        *guard = Some((target.to_string(), stream));
        Ok(resp)
    }

    fn promote_leader(&self, leader: &str) {
        if leader.is_empty() {
            return;
        }
        if self.seeds.read().unwrap().first().map(|s| s.as_str()) == Some(leader) {
            return;
        }
        let mut w = self.seeds.write().unwrap();
        if let Some(pos) = w.iter().position(|p| p == leader) {
            if pos != 0 {
                let a = w.remove(pos);
                w.insert(0, a);
            }
        } else {
            w.insert(0, leader.to_string());
        }
    }

    fn call(&self, req: &[u8]) -> Result<Vec<u8>> {
        let mut candidates = self.seeds.read().unwrap().clone();
        let mut last_err = XstorError::Protocol("no root peers configured".into());

        // Try up to 4 rounds across peers with exponential backoff, following NOT_LEADER:<leader>
        // redirects immediately and promoting the active Leader to index 0!
        for round in 0..4 {
            let mut idx = 0;
            while idx < candidates.len() {
                let target = candidates[idx].clone();
                match self.send_on_persistent(&target, req) {
                    Ok(resp) if !resp.is_empty() => {
                        if resp[0] == OK {
                            self.promote_leader(&target);
                            return Ok(resp[1..].to_vec());
                        }
                        let mut dec = Decoder::new(&resp[1..]);
                        let msg = dec.str().unwrap_or_else(|_| "root error".into());
                        if let Some(leader) = msg.strip_prefix("NOT_LEADER:") {
                            if !leader.is_empty() {
                                self.promote_leader(leader);
                                if !candidates.contains(&leader.to_string()) {
                                    candidates.insert(idx + 1, leader.to_string());
                                } else if leader != target {
                                    if let Ok(r2) = self.send_on_persistent(leader, req) {
                                        if !r2.is_empty() && r2[0] == OK {
                                            return Ok(r2[1..].to_vec());
                                        }
                                    }
                                }
                            }
                            last_err = XstorError::Protocol(msg);
                        } else {
                            return Err(XstorError::Protocol(msg));
                        }
                    }
                    Ok(_) => last_err = XstorError::Protocol("empty root response".into()),
                    Err(e) => last_err = e,
                }
                idx += 1;
            }
            thread::sleep(Duration::from_millis(50u64 << round.min(2)));
        }
        Err(last_err)
    }

    pub fn get_cluster_view(&self) -> Result<ClusterView> {
        let resp = self.call(&[RootOp::GetClusterView as u8])?;
        Decoder::new(&resp).cluster_view()
    }

    /// Epoch-conditional ClusterView fetch: returns `Ok(None)` in 9 bytes when topology `epoch`
    /// has not changed since `since_epoch`, avoiding redundant full-cluster serialization!
    pub fn get_cluster_view_if_changed(&self, since_epoch: u64) -> Result<Option<ClusterView>> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::GetClusterViewIfChanged as u8);
        enc.u64(since_epoch);
        let resp = self.call(&enc.into_bytes())?;
        let mut dec = Decoder::new(&resp);
        let modified = dec.u8()?;
        let _epoch = dec.u64()?;
        if modified == 0 {
            return Ok(None);
        }
        Ok(Some(dec.cluster_view()?))
    }

    /// Process-level compact batched heartbeat reporting ALL local disks in ONE tiny RPC (~23B/disk)
    /// over a persistent reused TCP connection!
    pub fn node_heartbeat(
        &self,
        node_id: NodeId,
        rack: &str,
        data_addr: &str,
        disks: &[CompactDiskHeartbeat],
    ) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::NodeHeartbeat as u8);
        enc.u32(node_id);
        enc.str(rack);
        enc.str(data_addr);
        enc.u32(disks.len() as u32);
        for d in disks {
            let pcode = encode_profile_code(&d.profile);
            enc.u32(d.disk_id);
            enc.u8(pcode);
            enc.u8(d.role as u8);
            enc.u64(d.capacity_bytes);
            enc.u64(d.free_bytes);
            if pcode == 255 {
                enc.str(&d.profile);
            }
        }
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn register_disk(&self, info: &DiskInfo) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::RegisterDisk as u8);
        enc.disk_info(info);
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn register_meta_shard(&self, route: &MetaShardRoute) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::RegisterMetaShard as u8);
        enc.meta_route(route);
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn mark_disk_dead(&self, node_id: NodeId, disk_id: DiskId) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::MarkDiskDead as u8);
        enc.u32(node_id);
        enc.u32(disk_id);
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn alloc_replicas(
        &self,
        count: u32,
        exclude_nodes: &[NodeId],
        storage_profile: &str,
    ) -> Result<Vec<ReplicaLoc>> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::AllocReplicas as u8);
        enc.u32(count);
        enc.u32(exclude_nodes.len() as u32);
        for &n in exclude_nodes {
            enc.u32(n);
        }
        enc.str(storage_profile);
        let resp = self.call(&enc.into_bytes())?;
        let mut dec = Decoder::new(&resp);
        let n = dec.u32()? as usize;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(dec.replica()?);
        }
        Ok(out)
    }

    pub fn replace_root_member(&self, old_addr: &str, new_addr: &str) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::ReplaceRootMember as u8);
        enc.str(old_addr);
        enc.str(new_addr);
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn set_meta_profile(&self, profile: &str) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::SetMetaProfile as u8);
        enc.str(profile);
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn set_trash_ttl(&self, ttl_ms: u64) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::SetTrashTtl as u8);
        enc.u64(ttl_ms);
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn schedule_meta_shard(
        &self,
        shard_id: u32,
        start_key: &str,
        end_key: &str,
        replicas: u32,
        base_port: u16,
    ) -> Result<MetaShardRoute> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::ScheduleMetaShard as u8);
        enc.u32(shard_id);
        enc.str(start_key);
        enc.str(end_key);
        enc.u32(replicas);
        enc.u32(base_port as u32);
        let resp = self.call(&enc.into_bytes())?;
        Decoder::new(&resp).meta_route()
    }

    pub fn next_chunk_id(&self) -> Result<ChunkId> {
        let resp = self.call(&[RootOp::NextChunkId as u8])?;
        Decoder::new(&resp).u64()
    }

    /// Active-Standby HA lease acquisition for `Custodian` processes.
    /// Returns `(is_active_leader, current_leader_holder_id)`.
    pub fn acquire_custodian_lease(&self, holder_id: &str, ttl_ms: u64) -> Result<(bool, String)> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::AcquireCustodianLease as u8);
        enc.str(holder_id);
        enc.u64(ttl_ms);
        let resp = self.call(&enc.into_bytes())?;
        let mut dec = Decoder::new(&resp);
        Ok((dec.bool()?, dec.str()?))
    }

    /// Online dynamic Meta-Shard Split: splits `old_shard_id` `[start, end)` at `split_key` into
    /// `[start, split_key)` (old) + `[split_key, end)` (`new_shard_id`), scheduled via Root Raft!
    pub fn split_meta_shard(
        &self,
        old_shard_id: u32,
        new_shard_id: u32,
        split_key: &str,
        replicas: u32,
        base_port: u16,
    ) -> Result<(MetaShardRoute, MetaShardRoute)> {
        let mut enc = Encoder::new();
        enc.u8(RootOp::SplitMetaShard as u8);
        enc.u32(old_shard_id);
        enc.u32(new_shard_id);
        enc.str(split_key);
        enc.u32(replicas);
        enc.u32(base_port as u32);
        let resp = self.call(&enc.into_bytes())?;
        let mut dec = Decoder::new(&resp);
        Ok((dec.meta_route()?, dec.meta_route()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hyperscale_node_heartbeat_60_disks_and_epoch_view_cache() {
        let port = 29400 + (std::process::id() % 1000) as u16;
        let addr = format!("127.0.0.1:{}", port);
        let srv = Arc::new(RootServer::new(addr.clone(), vec![addr.clone()], None).unwrap());
        let stop = srv.stop_handle();
        let sc = Arc::clone(&srv);
        let h = thread::spawn(move || {
            let _ = sc.serve();
        });
        thread::sleep(Duration::from_millis(80));

        let cli = RootClient::new(&addr);
        // Simulate a 60-disk high-density JBOD/JBOF node sending ONE batched heartbeat RPC!
        let mut disks = Vec::with_capacity(60);
        for d in 0..60u32 {
            disks.push(CompactDiskHeartbeat {
                disk_id: d,
                profile: if d == 0 {
                    "spdk-nvme (Path B)".into()
                } else {
                    "raw-uring (Path A)".into()
                },
                role: if d == 0 { DiskRole::Meta } else { DiskRole::Data },
                capacity_bytes: 7_680_000_000_000,
                free_bytes: 7_000_000_000_000,
            });
        }
        cli.node_heartbeat(1, "rack-1", "127.0.0.1:19101", &disks)
            .expect("first batched heartbeat");

        let v1 = cli
            .get_cluster_view_if_changed(0)
            .expect("view fetch")
            .expect("initial view must be returned");
        assert_eq!(v1.disks.len(), 60);
        let ep1 = v1.epoch;

        // Second steady-state heartbeat over the SAME reused persistent TCP connection:
        // must NOT bump epoch and must return `Ok(None)` (9-byte NotModified) on view poll!
        cli.node_heartbeat(1, "rack-1", "127.0.0.1:19101", &disks)
            .expect("second batched heartbeat on reused conn");
        assert!(
            cli.get_cluster_view_if_changed(ep1)
                .expect("conditional view")
                .is_none(),
            "unchanged epoch must return 9-byte NotModified (None)"
        );

        stop.store(true, Ordering::Relaxed);
        let _ = h.join();
    }
}
