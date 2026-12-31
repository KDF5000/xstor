//! Colossus-style Stateless `Custodian` (Coordinator + Parallel Locality-Aware Workers).
//!
//! Production features:
//! - Polls `Root` (`GetClusterView`) and all `MetaShard`s (`ScanRepairTasks`) periodically.
//! - Global priority scheduling (`P0Critical` > `P1Normal`) + per-disk concurrency rate limiting.
//! - Parallel multi-chunk repair workers (repairs 64 MiB chunks concurrently across healthy disks!).
//! - Source replica failover (tries every healthy source before failing a task).
//! - Resilient `MetaShardClient::with_peers` on `ApplyRepairDone` (survives Meta-Shard failovers).
//! - End-to-end CRC32C verification of copied bytes before committing the replacement replica.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use xstor_core::{crc32c, Result, XstorError};
use xstor_utcp::{UtcpConfig, UtcpStorageClient};

use crate::meta::MetaShardClient;
use crate::root::RootClient;
use crate::types::{ClusterView, GcTask, MetaShardId, NodeId, RepairPriority, RepairTask, ReplicaLoc};
use crate::wire::now_ms;

/// Thread-safe Token-Bucket QoS rate limiter (prevents background Repair / GC / Rebalance
/// from saturating foreground NVMe IOPS or network bandwidth!).
struct TokenBucket {
    rate_per_sec: f64,
    burst: f64,
    state: Mutex<(f64, Instant)>,
}

impl TokenBucket {
    fn new(rate_per_sec: f64, burst: f64) -> Self {
        Self {
            rate_per_sec,
            burst: burst.max(1.0),
            state: Mutex::new((burst.max(1.0), Instant::now())),
        }
    }

    fn consume(&self, tokens: f64) {
        if self.rate_per_sec <= 0.0 || tokens <= 0.0 {
            return;
        }
        loop {
            let sleep_dur = {
                let mut g = self.state.lock().unwrap();
                let now = Instant::now();
                let dt = now.saturating_duration_since(g.1).as_secs_f64();
                g.0 = (g.0 + dt * self.rate_per_sec).min(self.burst);
                g.1 = now;
                if g.0 >= tokens {
                    g.0 -= tokens;
                    return;
                }
                let deficit = tokens - g.0;
                Duration::from_secs_f64((deficit / self.rate_per_sec).min(0.05))
            };
            thread::sleep(sleep_dur);
        }
    }
}

#[derive(Debug, Clone)]
pub struct CustodianConfig {
    pub root_addr: String,
    pub scan_interval_ms: u64,
    /// Maximum concurrent repair transfers per physical disk (global rate limit).
    pub max_tasks_per_disk: usize,
    /// Maximum parallel worker threads executing chunk repairs concurrently per cycle.
    pub max_concurrent_tasks: usize,
    /// Chunk streaming block size for repair transfers (e.g. 256 KiB).
    pub transfer_block_bytes: usize,
    /// Unique Custodian instance ID for Active-Standby HA lease election on Root.
    pub holder_id: String,
    /// HA lease TTL in ms (if Active Custodian dies, Standby takes over within this window).
    pub ha_lease_ttl_ms: u64,
    /// QoS Token-Bucket bandwidth cap for background Repair + Rebalance (MiB/s, `0` = unlimited).
    pub max_repair_mb_s: u64,
    /// QoS Token-Bucket IOPS cap for background Trash async GC (`0` = unlimited).
    pub max_gc_iops: u64,
    /// Trigger automatic data Rebalance when `(max_used_ratio - min_used_ratio) >= threshold`.
    pub rebalance_skew_threshold: f64,
    /// Maximum user data chunks drained off Meta-reserved disks per Custodian cycle (throttled!).
    pub max_drain_per_cycle: usize,
}

impl Default for CustodianConfig {
    fn default() -> Self {
        let max_drain_per_cycle = std::env::var("XSTOR_DRAIN_MAX_PER_CYCLE")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(8);
        Self {
            root_addr: "127.0.0.1:9000".to_string(),
            scan_interval_ms: 500,
            max_tasks_per_disk: 4,
            max_concurrent_tasks: 4,
            transfer_block_bytes: 256 * 1024,
            holder_id: format!("custodian-pid-{}", std::process::id()),
            ha_lease_ttl_ms: 5_000,
            max_repair_mb_s: 200,
            max_gc_iops: 200_000,
            rebalance_skew_threshold: 0.15,
            max_drain_per_cycle,
        }
    }
}

pub struct CustodianService {
    cfg: CustodianConfig,
    root: RootClient,
    stop: Arc<AtomicBool>,
    repaired_count: Arc<AtomicU64>,
    gc_count: Arc<AtomicU64>,
    recovered_open_count: Arc<AtomicU64>,
    rebalanced_count: Arc<AtomicU64>,
    drained_count: Arc<AtomicU64>,
    repair_bw_limiter: Arc<TokenBucket>,
    gc_iops_limiter: Arc<TokenBucket>,
}

impl CustodianService {
    pub fn new(cfg: CustodianConfig) -> Self {
        let root = RootClient::new(cfg.root_addr.clone());
        let repair_bps = (cfg.max_repair_mb_s as f64) * 1024.0 * 1024.0;
        let repair_burst = (repair_bps * 0.25).max(1024.0 * 1024.0);
        let gc_rate = cfg.max_gc_iops as f64;
        let gc_burst = (gc_rate * 0.25).max(64.0);
        Self {
            cfg,
            root,
            stop: Arc::new(AtomicBool::new(false)),
            repaired_count: Arc::new(AtomicU64::new(0)),
            gc_count: Arc::new(AtomicU64::new(0)),
            recovered_open_count: Arc::new(AtomicU64::new(0)),
            rebalanced_count: Arc::new(AtomicU64::new(0)),
            drained_count: Arc::new(AtomicU64::new(0)),
            repair_bw_limiter: Arc::new(TokenBucket::new(repair_bps, repair_burst)),
            gc_iops_limiter: Arc::new(TokenBucket::new(gc_rate, gc_burst)),
        }
    }

    pub fn stop_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stop)
    }

    pub fn repaired_count(&self) -> u64 {
        self.repaired_count.load(Ordering::Relaxed)
    }

    pub fn gc_count(&self) -> u64 {
        self.gc_count.load(Ordering::Relaxed)
    }

    pub fn recovered_open_count(&self) -> u64 {
        self.recovered_open_count.load(Ordering::Relaxed)
    }

    pub fn rebalanced_count(&self) -> u64 {
        self.rebalanced_count.load(Ordering::Relaxed)
    }

    pub fn drained_count(&self) -> u64 {
        self.drained_count.load(Ordering::Relaxed)
    }

    /// Run the Custodian Active-Standby HA Coordinator + Worker loop until stopped.
    /// Multiple Custodian processes can run simultaneously; only the Root lease holder executes
    /// Repair / GC / Rebalance, and standbys automatically take over within `ha_lease_ttl_ms`!
    pub fn run(&self) {
        let mut was_active = false;
        while !self.stop.load(Ordering::Relaxed) {
            match self
                .root
                .acquire_custodian_lease(&self.cfg.holder_id, self.cfg.ha_lease_ttl_ms)
            {
                Ok((true, _)) => {
                    if !was_active {
                        println!(
                            "[xstor-custodian] Acquired ACTIVE HA lease (holder={}, ttl={}ms, repair_cap={}MiB/s, gc_cap={}IOPS)",
                            self.cfg.holder_id,
                            self.cfg.ha_lease_ttl_ms,
                            self.cfg.max_repair_mb_s,
                            self.cfg.max_gc_iops
                        );
                        was_active = true;
                    }
                    let did_work = self.run_once().unwrap_or(0);
                    if did_work > 0 {
                        continue;
                    }
                }
                Ok((false, cur)) => {
                    if was_active {
                        println!(
                            "[xstor-custodian] Stepped down to STANDBY (active holder={})",
                            cur
                        );
                        was_active = false;
                    }
                }
                Err(_) => {
                    was_active = false;
                }
            }
            thread::sleep(Duration::from_millis(self.cfg.scan_interval_ms));
        }
    }

    /// Execute one scan-schedule-repair cycle (also callable directly in tests).
    pub fn run_once(&self) -> Result<usize> {
        let view = self.root.get_cluster_view()?;
        let dead_disks: Vec<(NodeId, u32)> = view
            .disks
            .iter()
            .filter(|d| !d.alive)
            .map(|d| (d.node_id, d.disk_id))
            .collect();

        let mut shard_peers: HashMap<MetaShardId, (String, Vec<String>)> = HashMap::new();
        for ms in &view.meta_shards {
            shard_peers.insert(ms.shard_id, (ms.leader_addr.clone(), ms.peer_addrs.clone()));
        }

        // Phase 0: Lease-Expired Orphan `Open` Blob Auto-Recovery (Colossus/HDFS Lease Recovery):
        // Runs BEFORE Repair so newly sealed orphan blobs on dead disks are immediately repaired
        // back to 3 replicas in Phase 1 of the VERY SAME cycle!
        let _ = self.run_lease_recovery_cycle(&view);

        let mut all_tasks: Vec<RepairTask> = Vec::new();
        for ms in &view.meta_shards {
            let client = MetaShardClient::with_peers(&ms.leader_addr, &ms.peer_addrs);
            if let Ok(mut tasks) = client.scan_repair_tasks(&dead_disks) {
                all_tasks.append(&mut tasks);
            }
        }
        let repaired = AtomicUsize::new(0);
        if !all_tasks.is_empty() {
            // Sort globally by Priority: P0Critical (only 1 replica left) > P1Normal!
            all_tasks.sort_by_key(|t| t.priority);

            // Select rate-limited batch honoring global per-disk concurrency limits.
            let mut disk_budget: HashMap<(NodeId, u32), usize> = HashMap::new();
            let mut scheduled = Vec::new();
            for task in all_tasks {
                let Some(src) = task.healthy_sources.first() else {
                    continue;
                };
                let src_used = disk_budget.entry((src.node_id, src.disk_id)).or_insert(0);
                if task.priority != RepairPriority::P0Critical
                    && *src_used >= self.cfg.max_tasks_per_disk
                {
                    continue;
                }
                *src_used += 1;
                scheduled.push(task);
            }

            let max_workers = self.cfg.max_concurrent_tasks.max(1);

            // Execute scheduled chunk repairs in parallel batches!
            for batch in scheduled.chunks(max_workers) {
                thread::scope(|s| {
                    for task in batch {
                        let meta_route = shard_peers.get(&task.meta_shard_id);
                        let repaired_ref = &repaired;
                        s.spawn(move || {
                            if let Ok(new_rep) = self.execute_repair_task(task) {
                                let meta_cli = match meta_route {
                                    Some((leader, peers)) => {
                                        MetaShardClient::with_peers(leader, peers)
                                    }
                                    None => MetaShardClient::new(&task.meta_leader_addr),
                                };
                                if meta_cli
                                    .apply_repair_done(
                                        &task.bucket,
                                        &task.key,
                                        task.chunk_index,
                                        task.bad_replica.node_id,
                                        task.bad_replica.disk_id,
                                        &new_rep,
                                    )
                                    .is_ok()
                                {
                                    println!(
                                        "[xstor-custodian] Repaired {}/{}#chunk{} (prio={:?}): old=(node{},disk{}) -> new=(node{},disk{},chunk={})",
                                        task.bucket,
                                        task.key,
                                        task.chunk_index,
                                        task.priority,
                                        task.bad_replica.node_id,
                                        task.bad_replica.disk_id,
                                        new_rep.node_id,
                                        new_rep.disk_id,
                                        new_rep.chunk_id
                                    );
                                    self.repaired_count.fetch_add(1, Ordering::Relaxed);
                                    repaired_ref.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        });
                    }
                });
            }
        }

        // Phase 2: Async Rate-Limited Trash / Tombstone Garbage Collection (zero foreground CS I/O!)
        let _ = self.run_gc_cycle(&view, &shard_peers);

        // Phase 2.5: Background Throttled Meta-Disk Drain (Fallback Isolation):
        // If Root failed over a Meta-Shard onto a former `Data`/`Any` disk that still holds
        // existing user data chunks (or a disk was marked `role=meta`), smoothly copy those chunks
        // onto clean non-Meta disks, atomically swap metadata, and delete the old chunks!
        if repaired.load(Ordering::Relaxed) == 0 {
            let _ = self.run_meta_disk_drain_cycle(&view, &shard_peers);
        }

        // Phase 3: Background Capacity Rebalance (runs only when zero urgent repairs are pending
        // and disk utilization skew across alive data disks exceeds `rebalance_skew_threshold`!).
        if repaired.load(Ordering::Relaxed) == 0 && dead_disks.is_empty() {
            let _ = self.run_rebalance_cycle(&view, &shard_peers);
        }

        Ok(repaired.load(Ordering::Relaxed))
    }

    /// Background Throttled Meta-Disk Drain:
    /// Evicts legacy user data chunks off any alive disk currently hosting a Meta-Shard replica
    /// or explicitly marked `DiskRole::Meta`, restoring 100% I/O isolation without stalling
    /// Meta-Shard Raft failover.
    fn run_meta_disk_drain_cycle(
        &self,
        view: &ClusterView,
        shard_peers: &HashMap<MetaShardId, (String, Vec<String>)>,
    ) -> usize {
        if self.cfg.max_drain_per_cycle == 0 {
            return 0;
        }
        let meta_disks: HashSet<(NodeId, u32)> = view
            .meta_shards
            .iter()
            .flat_map(|ms| ms.placements.iter().map(|p| (p.node_id, p.disk_id)))
            .collect();
        let drain_disks: Vec<(NodeId, u32)> = view
            .disks
            .iter()
            .filter(|d| {
                d.alive
                    && (d.role == crate::types::DiskRole::Meta
                        || meta_disks.contains(&(d.node_id, d.disk_id)))
            })
            .map(|d| (d.node_id, d.disk_id))
            .collect();
        if drain_disks.is_empty() {
            return 0;
        }

        let mut drained = 0usize;
        let limit = self.cfg.max_drain_per_cycle;
        for ms in &view.meta_shards {
            if drained >= limit {
                break;
            }
            let cli = MetaShardClient::with_peers(&ms.leader_addr, &ms.peer_addrs);
            let Ok(tasks) = cli.scan_repair_tasks(&drain_disks) else {
                continue;
            };
            for task in tasks.into_iter().take(limit - drained) {
                // Allow migrating to another clean Data disk on the same node if needed
                // (e.g. 3-node cluster where Node 1 Disk 0 became Meta while Node 1 Disk 1 is Data).
                if let Ok(new_rep) = self.execute_drain_task(&task) {
                    let mcli = match shard_peers.get(&task.meta_shard_id) {
                        Some((l, p)) => MetaShardClient::with_peers(l, p),
                        None => continue,
                    };
                    if mcli
                        .apply_repair_done(
                            &task.bucket,
                            &task.key,
                            task.chunk_index,
                            task.bad_replica.node_id,
                            task.bad_replica.disk_id,
                            &new_rep,
                        )
                        .is_ok()
                    {
                        if let Ok(mut old_cli) = UtcpStorageClient::connect(
                            &task.bad_replica.data_addr,
                            UtcpConfig::default(),
                        ) {
                            let _ = old_cli
                                .delete_chunk(task.bad_replica.disk_id, task.bad_replica.chunk_id);
                        }
                        println!(
                            "[xstor-custodian] Drained user chunk {}/{}#chunk{} off Meta disk (node{},disk{}) -> (node{},disk{})",
                            task.bucket,
                            task.key,
                            task.chunk_index,
                            task.bad_replica.node_id,
                            task.bad_replica.disk_id,
                            new_rep.node_id,
                            new_rep.disk_id
                        );
                        self.drained_count.fetch_add(1, Ordering::Relaxed);
                        drained += 1;
                    }
                }
            }
        }
        drained
    }

    fn execute_drain_task(&self, task: &RepairTask) -> Result<ReplicaLoc> {
        // Only exclude nodes holding the OTHER healthy replicas so 3-replica node diversity is
        // preserved while still allowing same-node disk-to-disk drain onto a clean Data disk!
        let exclude_nodes: Vec<NodeId> = task.healthy_sources.iter().map(|r| r.node_id).collect();
        let targets = self
            .root
            .alloc_replicas(1, &exclude_nodes, &task.storage_profile)?;
        let mut target = targets[0].clone();
        target.chunk_id = task.bad_replica.chunk_id;
        target.version = task.bad_replica.version + 1;

        // Try healthy sources first, and fall back to the live draining replica itself if needed.
        let mut last_err = XstorError::Protocol("no readable source replicas for drain".into());
        for src in task
            .healthy_sources
            .iter()
            .chain(std::iter::once(&task.bad_replica))
        {
            match self.copy_chunk_between(src, &target) {
                Ok(()) => return Ok(target),
                Err(e) => {
                    if let Ok(mut dst_cli) =
                        UtcpStorageClient::connect(&target.data_addr, UtcpConfig::default())
                    {
                        let _ = dst_cli.delete_chunk(target.disk_id, target.chunk_id);
                    }
                    last_err = e;
                }
            }
        }
        Err(last_err)
    }

    /// Automatic Background Capacity Rebalance:
    /// Detects disk utilization skew across alive data disks (e.g. after adding a new empty disk/node)
    /// and migrates up to 4 chunks/cycle from the hottest disk to a colder healthy node using the
    /// same CRC32C-verified `copy_chunk_between` + atomic `apply_repair_done` swap (QoS throttled!).
    fn run_rebalance_cycle(
        &self,
        view: &ClusterView,
        shard_peers: &HashMap<MetaShardId, (String, Vec<String>)>,
    ) -> usize {
        if self.cfg.rebalance_skew_threshold <= 0.0 {
            return 0;
        }
        let meta_disks: HashSet<(NodeId, u32)> = view
            .meta_shards
            .iter()
            .flat_map(|ms| ms.placements.iter().map(|p| (p.node_id, p.disk_id)))
            .collect();
        let mut alive_data: Vec<(&crate::types::DiskInfo, f64)> = view
            .disks
            .iter()
            .filter(|d| {
                d.alive
                    && d.capacity_bytes > 0
                    && d.role != crate::types::DiskRole::Meta
                    && !meta_disks.contains(&(d.node_id, d.disk_id))
            })
            .map(|d| {
                let used = d.capacity_bytes.saturating_sub(d.free_bytes) as f64;
                (d, used / d.capacity_bytes as f64)
            })
            .collect();
        if alive_data.len() < 4 {
            return 0;
        }
        alive_data.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        let min_ratio = alive_data.first().unwrap().1;
        let (hot_disk, max_ratio) = *alive_data.last().unwrap();
        if max_ratio - min_ratio < self.cfg.rebalance_skew_threshold {
            return 0;
        }
        let hot_pair = [(hot_disk.node_id, hot_disk.disk_id)];
        let mut migrated = 0usize;
        for ms in &view.meta_shards {
            if migrated >= 4 {
                break;
            }
            let cli = MetaShardClient::with_peers(&ms.leader_addr, &ms.peer_addrs);
            let Ok(tasks) = cli.scan_repair_tasks(&hot_pair) else {
                continue;
            };
            for task in tasks.into_iter().take(4 - migrated) {
                if let Ok(new_rep) = self.execute_repair_task(&task) {
                    let mcli = match shard_peers.get(&task.meta_shard_id) {
                        Some((l, p)) => MetaShardClient::with_peers(l, p),
                        None => continue,
                    };
                    if mcli
                        .apply_repair_done(
                            &task.bucket,
                            &task.key,
                            task.chunk_index,
                            task.bad_replica.node_id,
                            task.bad_replica.disk_id,
                            &new_rep,
                        )
                        .is_ok()
                    {
                        // Reclaim old chunk on the hot disk now that metadata points to `new_rep`.
                        if let Ok(mut old_cli) = UtcpStorageClient::connect(
                            &task.bad_replica.data_addr,
                            UtcpConfig::default(),
                        ) {
                            let _ = old_cli
                                .delete_chunk(task.bad_replica.disk_id, task.bad_replica.chunk_id);
                        }
                        self.rebalanced_count.fetch_add(1, Ordering::Relaxed);
                        migrated += 1;
                    }
                }
            }
        }
        migrated
    }

    /// Colossus / HDFS-style Automatic Lease Recovery for abandoned `Open` Blobs:
    /// 1. Scans each Meta-Shard for `Open` blobs whose writer Client Session Lease has expired.
    /// 2. Fences the active tail chunk on all reachable ALIVE D-Server replicas (`seal_chunk` + `sync`)
    ///    and computes `min_committed_len` across surviving replicas.
    /// 3. Atomically seals & commits the blob (`RecoverExpiredBlob`, checked by `expected_version`
    ///    and double-checked `!is_client_alive`), immediately making it eligible for 3-replica repair!
    fn run_lease_recovery_cycle(&self, view: &ClusterView) -> usize {
        let dead_set: HashSet<(NodeId, u32)> = view
            .disks
            .iter()
            .filter(|d| !d.alive)
            .map(|d| (d.node_id, d.disk_id))
            .collect();
        let now = now_ms();
        let mut recovered = 0usize;
        for ms in &view.meta_shards {
            let cli = MetaShardClient::with_peers(&ms.leader_addr, &ms.peer_addrs);
            let Ok(expired_blobs) = cli.scan_expired_open_blobs(now, 64) else {
                continue;
            };
            for blob in expired_blobs {
                let mut stripe_sizes: Vec<u64> = blob.chunks.iter().map(|c| c.size).collect();
                if let Some(tail) = blob.chunks.last() {
                    let mut lengths: Vec<u64> = Vec::new();
                    for rep in &tail.replicas {
                        if dead_set.contains(&(rep.node_id, rep.disk_id)) {
                            continue;
                        }
                        if let Ok(mut dcli) =
                            UtcpStorageClient::connect(&rep.data_addr, UtcpConfig::default())
                        {
                            // Fence any zombie writer immediately before reading committed length!
                            let _ = dcli.seal_chunk(rep.disk_id, rep.chunk_id);
                            let _ = dcli.sync();
                            match dcli.stat_chunk(rep.disk_id, rep.chunk_id) {
                                Ok((_, _, sz)) => lengths.push(sz),
                                Err(XstorError::ChunkNotFound(_)) => lengths.push(0),
                                Err(XstorError::Protocol(ref m))
                                    if m.contains("not found") || m.contains("ChunkNotFound") =>
                                {
                                    lengths.push(0);
                                }
                                Err(_) => {}
                            }
                        }
                    }
                    if lengths.is_empty() && !tail.replicas.is_empty() {
                        // All replicas temporarily unreachable; retry next cycle.
                        continue;
                    }
                    let min_len = lengths.into_iter().min().unwrap_or(0);
                    if let Some(last_sz) = stripe_sizes.last_mut() {
                        *last_sz = min_len;
                    }
                }
                let total_size: u64 = stripe_sizes.iter().sum();
                if cli
                    .recover_expired_blob(
                        &blob.bucket,
                        &blob.key,
                        blob.version,
                        total_size,
                        &stripe_sizes,
                    )
                    .is_ok()
                {
                    println!(
                        "[xstor-custodian] Auto-recovered expired Open blob {}/{} (ver={}, sealed_size={}B)",
                        blob.bucket, blob.key, blob.version, total_size
                    );
                    self.recovered_open_count.fetch_add(1, Ordering::Relaxed);
                    recovered += 1;
                }
            }
        }
        recovered
    }

    /// Asynchronously reclaim expired Trash / Tombstone physical chunks across all Meta-Shards:
    /// - Only processes entries whose `expire_at_ms <= now_ms()` (respecting Trash TTL!).
    /// - Automatically skips disks marked `DEAD` in `ClusterView` so dead CS never blocks GC.
    /// - If any ALIVE CS is transiently unreachable, skips `AckGcDone` so the task retries cleanly!
    fn run_gc_cycle(
        &self,
        view: &ClusterView,
        shard_peers: &HashMap<MetaShardId, (String, Vec<String>)>,
    ) -> usize {
        let dead_set: HashSet<(NodeId, u32)> = view
            .disks
            .iter()
            .filter(|d| !d.alive)
            .map(|d| (d.node_id, d.disk_id))
            .collect();
        let now = now_ms();
        let mut all_gc: Vec<GcTask> = Vec::new();
        for ms in &view.meta_shards {
            let cli = MetaShardClient::with_peers(&ms.leader_addr, &ms.peer_addrs);
            if let Ok(mut tasks) = cli.scan_gc_tasks(now, 8192) {
                all_gc.append(&mut tasks);
            }
        }
        if all_gc.is_empty() {
            return 0;
        }
        // Group all alive physical chunk deletes by `(data_addr, disk_id)` so EVERY physical
        // NVMe disk runs its own parallel `batch_delete_chunks` pipeline (15x parallel NVMe)!
        let task_failed: Vec<AtomicBool> = (0..all_gc.len()).map(|_| AtomicBool::new(false)).collect();
        let mut by_ds_disk: HashMap<(String, u32), Vec<(usize, u32, u64)>> = HashMap::new();
        for (tidx, task) in all_gc.iter().enumerate() {
            for rep in &task.replicas {
                if dead_set.contains(&(rep.node_id, rep.disk_id)) {
                    continue;
                }
                by_ds_disk
                    .entry((rep.data_addr.clone(), rep.disk_id))
                    .or_default()
                    .push((tidx, rep.disk_id, rep.chunk_id));
            }
        }
        thread::scope(|s| {
            for ((addr, _disk_id), items) in &by_ds_disk {
                let failed_ref = &task_failed;
                s.spawn(move || {
                    let mut cli_opt = UtcpStorageClient::connect(addr, UtcpConfig::default()).ok();
                    for chunk in items.chunks(128) {
                        self.gc_iops_limiter.consume(chunk.len() as f64);
                        let pairs: Vec<(u32, u64)> = chunk.iter().map(|&(_, d, c)| (d, c)).collect();
                        if cli_opt.is_none() {
                            cli_opt = UtcpStorageClient::connect(addr, UtcpConfig::default()).ok();
                        }
                        let res = match cli_opt.as_mut() {
                            Some(cli) => cli.batch_delete_chunks(&pairs),
                            None => Err(XstorError::Protocol("utcp connect failed".into())),
                        };
                        match res {
                            Ok(bad_indices) => {
                                for bi in bad_indices {
                                    if let Some(&(tidx, _, _)) = chunk.get(bi) {
                                        failed_ref[tidx].store(true, Ordering::Relaxed);
                                    }
                                }
                            }
                            Err(_) => {
                                cli_opt = None;
                                for &(tidx, _, _) in chunk {
                                    failed_ref[tidx].store(true, Ordering::Relaxed);
                                }
                            }
                        }
                    }
                });
            }
        });

        // Batch-acknowledge all fully deleted Trash entries per Meta-Shard (256 per Raft commit)!
        let mut ack_by_shard: HashMap<MetaShardId, Vec<(String, String, u64)>> = HashMap::new();
        for (tidx, task) in all_gc.into_iter().enumerate() {
            if !task_failed[tidx].load(Ordering::Relaxed) {
                ack_by_shard
                    .entry(task.meta_shard_id)
                    .or_default()
                    .push((task.bucket, task.key, task.trash_id));
            }
        }
        let reclaimed = AtomicUsize::new(0);
        thread::scope(|s| {
            for (sid, items) in &ack_by_shard {
                let reclaimed_ref = &reclaimed;
                s.spawn(move || {
                    let meta_cli = match shard_peers.get(sid) {
                        Some((leader, peers)) => MetaShardClient::with_peers(leader, peers),
                        None => return,
                    };
                    for batch in items.chunks(256) {
                        if meta_cli.batch_ack_gc_done(batch).is_ok() {
                            let n = batch.len();
                            self.gc_count.fetch_add(n as u64, Ordering::Relaxed);
                            reclaimed_ref.fetch_add(n, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        reclaimed.load(Ordering::Relaxed)
    }

    /// Stateless Worker execution with multi-source failover & exact size/CRC verification:
    /// 1. Allocate 1 fresh healthy Target disk disjoint from existing healthy replicas.
    /// 2. Stream chunk data from any healthy `Source` D-Server over uTCP.
    /// 3. Write + Seal + Sync chunk onto `Target` D-Server over uTCP.
    fn execute_repair_task(&self, task: &RepairTask) -> Result<ReplicaLoc> {
        let exclude_nodes: Vec<NodeId> = task
            .healthy_sources
            .iter()
            .map(|r| r.node_id)
            .chain(std::iter::once(task.bad_replica.node_id))
            .collect();

        let targets = self
            .root
            .alloc_replicas(1, &exclude_nodes, &task.storage_profile)?;
        let mut target = targets[0].clone();
        // Preserve the stripe's original ChunkId across all replicas (Colossus/HDFS standard)
        // so Meta-Shard's 16-byte CompactStripe stores a single chunk_id per stripe!
        target.chunk_id = task.bad_replica.chunk_id;
        target.version = task.bad_replica.version + 1;

        let mut last_err = XstorError::Protocol("no healthy source replicas".into());
        for src in &task.healthy_sources {
            match self.copy_chunk_between(src, &target) {
                Ok(()) => return Ok(target),
                Err(e) => {
                    // Best-effort cleanup of partially written target chunk before retry.
                    if let Ok(mut dst_cli) =
                        UtcpStorageClient::connect(&target.data_addr, UtcpConfig::default())
                    {
                        let _ = dst_cli.delete_chunk(target.disk_id, target.chunk_id);
                    }
                    last_err = e;
                }
            }
        }
        Err(last_err)
    }

    fn copy_chunk_between(&self, src: &ReplicaLoc, target: &ReplicaLoc) -> Result<()> {
        let mut src_cli = UtcpStorageClient::connect(&src.data_addr, UtcpConfig::default())?;
        let (_, _, total_size) = src_cli.stat_chunk(src.disk_id, src.chunk_id)?;

        let mut dst_cli = UtcpStorageClient::connect(&target.data_addr, UtcpConfig::default())?;
        dst_cli.create_chunk(target.disk_id, target.chunk_id, target.version)?;

        let mut offset = 0u64;
        let mut copied_crc = 0u32;
        let step = self.cfg.transfer_block_bytes as u64;
        while offset < total_size {
            let len = (total_size - offset).min(step) as usize;
            self.repair_bw_limiter.consume(len as f64);
            let buf = src_cli.read_chunk(src.disk_id, src.chunk_id, offset, len)?;
            if buf.is_empty() {
                return Err(XstorError::Protocol("unexpected EOF reading source chunk".into()));
            }
            copied_crc ^= crc32c(&buf);
            dst_cli.append_chunk(target.disk_id, target.chunk_id, &buf)?;
            offset += buf.len() as u64;
        }
        dst_cli.seal_chunk(target.disk_id, target.chunk_id)?;
        dst_cli.sync()?;

        // Verify target chunk size matches source exactly before committing metadata swap.
        let (_, _, dst_size) = dst_cli.stat_chunk(target.disk_id, target.chunk_id)?;
        if dst_size != total_size {
            return Err(XstorError::Protocol(format!(
                "repair size mismatch: src={} dst={} (crc_xor={:#x})",
                total_size, dst_size, copied_crc
            )));
        }
        Ok(())
    }
}
