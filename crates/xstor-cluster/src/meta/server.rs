use super::*;

#[derive(Default)]
struct MetaMetricsCounters {
    read_ops: AtomicU64,
    write_ops: AtomicU64,
    list_ops: AtomicU64,
    delete_ops: AtomicU64,
    err_ops: AtomicU64,
    raft_commit_batches: AtomicU64,
    raft_commit_us_sum: AtomicU64,
    create_ops: AtomicU64,
    create_us_sum: AtomicU64,
    commit_ops: AtomicU64,
    commit_us_sum: AtomicU64,
    get_ops: AtomicU64,
    get_us_sum: AtomicU64,
    del_ops: AtomicU64,
    del_us_sum: AtomicU64,
    rename_ops: AtomicU64,
    rename_us_sum: AtomicU64,
    restore_ops: AtomicU64,
    restore_us_sum: AtomicU64,
    list_lat_ops: AtomicU64,
    list_us_sum: AtomicU64,
}

impl MetaMetricsCounters {
    #[inline]
    fn record_op_latency(&self, op: u8, elapsed_us: u64) {
        match op {
            x if x == MetaOp::CreateBlob as u8 => {
                self.create_ops.fetch_add(1, Ordering::Relaxed);
                self.create_us_sum.fetch_add(elapsed_us, Ordering::Relaxed);
            }
            x if x == MetaOp::CommitBlob as u8 => {
                self.commit_ops.fetch_add(1, Ordering::Relaxed);
                self.commit_us_sum.fetch_add(elapsed_us, Ordering::Relaxed);
            }
            x if x == MetaOp::GetBlob as u8 => {
                self.get_ops.fetch_add(1, Ordering::Relaxed);
                self.get_us_sum.fetch_add(elapsed_us, Ordering::Relaxed);
            }
            x if x == MetaOp::DeleteBlob as u8 => {
                self.del_ops.fetch_add(1, Ordering::Relaxed);
                self.del_us_sum.fetch_add(elapsed_us, Ordering::Relaxed);
            }
            x if x == MetaOp::RenameBlob as u8 => {
                self.rename_ops.fetch_add(1, Ordering::Relaxed);
                self.rename_us_sum.fetch_add(elapsed_us, Ordering::Relaxed);
            }
            x if x == MetaOp::RestoreTrash as u8 => {
                self.restore_ops.fetch_add(1, Ordering::Relaxed);
                self.restore_us_sum.fetch_add(elapsed_us, Ordering::Relaxed);
            }
            x if x == MetaOp::ListPrefix as u8 => {
                self.list_lat_ops.fetch_add(1, Ordering::Relaxed);
                self.list_us_sum.fetch_add(elapsed_us, Ordering::Relaxed);
            }
            _ => {}
        }
    }
}

/// Pre-computed placement view refreshed every 500ms off the hot path:
/// Eliminates per-`CreateBlob` `HashSet` builds, full `Vec<DiskInfo>` clones, and sorts!
struct CachedPlacement {
    view: ClusterView,
    /// Pre-filtered (`alive && free >= 64KiB`), Meta-WAL-isolated, sorted candidate disks
    /// for default (`profile == ""`) replica placement.
    default_candidates: Vec<DiskInfo>,
    default_distinct_nodes: usize,
}

impl CachedPlacement {
    fn from_view(view: ClusterView) -> Self {
        let meta_disks: HashSet<(NodeId, DiskId)> = view
            .meta_shards
            .iter()
            .flat_map(|ms| ms.placements.iter().map(|p| (p.node_id, p.disk_id)))
            .collect();
        let all_alive: Vec<DiskInfo> = view
            .disks
            .iter()
            .filter(|d| {
                d.alive && d.free_bytes >= 64 * 1024 && d.role != crate::types::DiskRole::Meta
            })
            .cloned()
            .collect();
        let non_meta: Vec<DiskInfo> = if !meta_disks.is_empty() {
            all_alive
                .iter()
                .filter(|d| !meta_disks.contains(&(d.node_id, d.disk_id)))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        let non_meta_nodes: HashSet<NodeId> = non_meta.iter().map(|d| d.node_id).collect();
        let mut default_candidates = if non_meta_nodes.len() >= 3 {
            non_meta
        } else {
            all_alive
        };
        default_candidates.sort_by_key(|d| (d.node_id, d.disk_id));
        let default_distinct_nodes = default_candidates
            .iter()
            .map(|d| d.node_id)
            .collect::<HashSet<_>>()
            .len();
        Self {
            view,
            default_candidates,
            default_distinct_nodes,
        }
    }
}

pub struct MetaShardServer {
    shard_id: MetaShardId,
    listen_addr: String,
    root: RootClient,
    sm: Arc<MetaStateMachine>,
    raft: Arc<RaftGroup>,
    group_commit: Arc<GroupCommitBatcher>,
    reactors: Arc<Vec<ReactorInbox>>,
    cached_view: Arc<RwLock<Option<CachedPlacement>>>,
    metrics: Arc<MetaMetricsCounters>,
    alloc_cursor: AtomicUsize,
    next_task_id: AtomicU64,
    stop: Arc<AtomicBool>,
}

impl MetaShardServer {
    pub fn new(
        shard_id: MetaShardId,
        listen_addr: String,
        start_key: String,
        end_key: String,
        peer_addrs: Vec<String>,
        root_addr: String,
        backing_store: Option<Arc<ChunkStore>>,
    ) -> Result<Self> {
        let st = match &backing_store {
            Some(store) => MetaStateMachine::recover_from_store(store, shard_id),
            None => MetaState::new(),
        };

        let peers = if peer_addrs.is_empty() {
            vec![listen_addr.clone()]
        } else {
            peer_addrs
        };

        let root = RootClient::new(root_addr);
        let stop = Arc::new(AtomicBool::new(false));
        let sm = Arc::new(MetaStateMachine {
            shard_id,
            start_key,
            end_key,
            peer_addrs: peers.clone(),
            root: root.clone(),
            state: Arc::new(st),
            backing_store,
            wal_ops_since_ckpt: AtomicU64::new(0),
            wal_lock: Mutex::new(()),
            manifest_lock: Mutex::new(()),
        });
        let raft = RaftGroup::new(listen_addr.clone(), peers, sm.clone(), Arc::clone(&stop));

        if raft.is_leader() {
            sm.on_become_leader(1, &listen_addr);
        }

        let num_reactors = configured_reactors();
        let reactors: Arc<Vec<ReactorInbox>> =
            Arc::new((0..num_reactors).map(|_| ReactorInbox::new()).collect());

        // Adaptive Pipelined Async Group-Commit Worker:
        // - `inflight == 0` (low concurrency / 1T): flushes immediately with 0µs wait (P50 ~0.19ms).
        // - `inflight > 0` (high concurrency): coalesces up to 512 concurrent deltas into 1 mega-batch
        //   while bounding `inflight <= 2`.
        // - Fires `propose_delta_batch_async` BEFORE Leader NVMe `persist_delta_batch` so both run
        //   100% IN PARALLEL; when both complete, delivers responses directly to the <= 8 epoll
        //   Reactors via `eventfd` (32x-64x fewer kernel wakeups than per-thread Condvars!).
        let group_commit = GroupCommitBatcher::new();
        let metrics = Arc::new(MetaMetricsCounters::default());
        {
            let gc = Arc::clone(&group_commit);
            let gc_sm = Arc::clone(&sm);
            let gc_raft = Arc::clone(&raft);
            let gc_reactors = Arc::clone(&reactors);
            let gc_metrics = Arc::clone(&metrics);
            let gc_stop = Arc::clone(&stop);
            let inflight = Arc::new(AtomicUsize::new(0));
            // Adaptive AIMD latency-target Group-Commit controller:
            // - Target batch commit latency: 800µs (override via XSTOR_GC_TARGET_US)
            // - Dynamically adjusts `adaptive_max_batch` in [32, 512]:
            //   * If EWMA commit latency > target -> shrinks batch (3/4) to cap tail latency
            //   * If EWMA commit latency < 0.75 * target and batch was saturated -> grows batch (+32)
            let target_us: u64 = std::env::var("XSTOR_GC_TARGET_US")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(800)
                .clamp(200, 5000);
            let adaptive_max_batch = Arc::new(AtomicUsize::new(128));
            let ema_commit_us = Arc::new(AtomicU64::new(target_us / 2));
            thread::spawn(move || {
                while !gc_stop.load(Ordering::Relaxed) {
                    let cur_cap = adaptive_max_batch.load(Ordering::Relaxed).clamp(32, 512);
                    let batch = {
                        let mut q = gc.queue.lock().unwrap();
                        loop {
                            if gc_stop.load(Ordering::Relaxed) {
                                break;
                            }
                            let cur_inf = inflight.load(Ordering::Acquire);
                            if !q.is_empty() && (cur_inf == 0 || (cur_inf < 4 && q.len() >= cur_cap)) {
                                break;
                            }
                            let wait = if q.is_empty() {
                                Duration::from_millis(50)
                            } else {
                                Duration::from_micros(100)
                            };
                            let (guard, timeout_res) = gc.notify.wait_timeout(q, wait).unwrap();
                            q = guard;
                            if timeout_res.timed_out()
                                && !q.is_empty()
                                && inflight.load(Ordering::Acquire) < 4
                            {
                                break;
                            }
                        }
                        if q.is_empty() {
                            break;
                        }
                        let n = q.len().min(cur_cap);
                        q.drain(..n).collect::<Vec<_>>()
                    };
                    let batch_was_full = batch.len() >= cur_cap;

                    struct BatchBarrier {
                        sm: Arc<MetaStateMachine>,
                        items: Mutex<Vec<LeaderCommitItem>>,
                        raft_err: Mutex<Option<String>>,
                        remaining: AtomicUsize,
                        inflight: Arc<AtomicUsize>,
                        gc_notify: Arc<GroupCommitBatcher>,
                        reactors: Arc<Vec<ReactorInbox>>,
                        metrics: Arc<MetaMetricsCounters>,
                        adaptive_max_batch: Arc<AtomicUsize>,
                        ema_commit_us: Arc<AtomicU64>,
                        target_us: u64,
                        batch_was_full: bool,
                        t0: std::time::Instant,
                    }

                    impl BatchBarrier {
                        fn arrive(&self, err: Option<String>) {
                            if let Some(m) = err {
                                *self.raft_err.lock().unwrap() = Some(m);
                            }
                            if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
                                self.inflight.fetch_sub(1, Ordering::AcqRel);
                                self.gc_notify.notify.notify_one();
                                let elapsed_us = self.t0.elapsed().as_micros() as u64;
                                self.metrics.raft_commit_batches.fetch_add(1, Ordering::Relaxed);
                                self.metrics.raft_commit_us_sum.fetch_add(elapsed_us, Ordering::Relaxed);
                                // AIMD adaptive batch size update based on EWMA commit latency
                                let prev_ema = self.ema_commit_us.load(Ordering::Relaxed);
                                let new_ema = (prev_ema.saturating_mul(7).saturating_add(elapsed_us)) >> 3;
                                self.ema_commit_us.store(new_ema, Ordering::Relaxed);
                                let cur_b = self.adaptive_max_batch.load(Ordering::Relaxed);
                                if new_ema > self.target_us {
                                    let next_b = (cur_b * 3 / 4).max(32);
                                    self.adaptive_max_batch.store(next_b, Ordering::Relaxed);
                                } else if self.batch_was_full && new_ema < (self.target_us * 3 / 4) {
                                    let next_b = (cur_b + 32).min(512);
                                    self.adaptive_max_batch.store(next_b, Ordering::Relaxed);
                                }
                                let err_resp = self
                                    .raft_err
                                    .lock()
                                    .unwrap()
                                    .as_deref()
                                    .map(MetaShardServer::err);
                                let items = std::mem::take(&mut *self.items.lock().unwrap());
                                let reactors = Arc::clone(&self.reactors);
                                // Strict Commit-Before-Apply + Zero-Deserialization Leader Apply +
                                // RAII KeyLatchGuard release:
                                // - On Raft error: drop all `KeyLatchGuard`s WITHOUT touching FSM!
                                // - On Raft commit: apply `LeaderApplyOp`s (inline for <= 16, or
                                //   16-way per-shard direct wakeup for > 16), release latches,
                                //   and wake epoll Reactors!
                                if let Some(err_bytes) = err_resp {
                                    self.metrics.err_ops.fetch_add(items.len() as u64, Ordering::Relaxed);
                                    let err_targets: Vec<(ReplyTarget, Vec<u8>)> = items
                                        .into_iter()
                                        .map(|it| {
                                            drop(it.idemp_guard);
                                            drop(it.latch);
                                            (it.reply, err_bytes.clone())
                                        })
                                        .collect();
                                    deliver_replies(err_targets, &reactors);
                                } else {
                                    let now_done = std::time::Instant::now();
                                    for it in &items {
                                        let us = now_done.saturating_duration_since(it.started_at).as_micros() as u64;
                                        self.metrics.record_op_latency(it.op, us);
                                    }
                                    ApplyShardPool::global().apply_leader_direct(
                                        &self.sm.state,
                                        items,
                                        reactors,
                                    );
                                }
                            }
                        }
                    }

                    let mut deltas = Vec::with_capacity(batch.len());
                    let mut items = Vec::with_capacity(batch.len());
                    for item in batch {
                        deltas.push(item.delta);
                        items.push(LeaderCommitItem {
                            apply_op: item.apply_op,
                            latch: item.latch,
                            idemp_guard: item.idemp_guard,
                            reply: item.reply,
                            ok_resp: item.ok_resp,
                            op: item.op,
                            started_at: item.started_at,
                        });
                    }

                    inflight.fetch_add(1, Ordering::AcqRel);
                    // Kick off Follower Raft replication FIRST (non-blocking) ...
                    let barrier = Arc::new(BatchBarrier {
                        sm: Arc::clone(&gc_sm),
                        items: Mutex::new(items),
                        raft_err: Mutex::new(None),
                        remaining: AtomicUsize::new(2),
                        inflight: Arc::clone(&inflight),
                        gc_notify: Arc::clone(&gc),
                        reactors: Arc::clone(&gc_reactors),
                        metrics: Arc::clone(&gc_metrics),
                        adaptive_max_batch: Arc::clone(&adaptive_max_batch),
                        ema_commit_us: Arc::clone(&ema_commit_us),
                        target_us,
                        batch_was_full,
                        t0: std::time::Instant::now(),
                    });

                    // ... and execute Leader NVMe WAL sync IN PARALLEL with Raft network RTT!
                    let b_raft = Arc::clone(&barrier);
                    gc_raft.propose_delta_batch_async(&deltas, move |res| {
                        b_raft.arrive(res.err().map(|e| e.to_string()));
                    });
                    gc_sm.persist_delta_batch(&deltas);
                    barrier.arrive(None);
                }
            });
        }

        // Background ClusterView refresher (every 500ms) for 0-Root-RPC local replica placement
        // AND keeping PlacementDict::node_addrs warm across ALL replicas (Leader + Followers)!
        let cached_view: Arc<RwLock<Option<CachedPlacement>>> = Arc::new(RwLock::new(None));
        {
            let cv = Arc::clone(&cached_view);
            let cv_sm = Arc::clone(&sm);
            let cv_root = root.clone();
            let cv_stop = Arc::clone(&stop);
            thread::spawn(move || {
                while !cv_stop.load(Ordering::Relaxed) {
                    if let Ok(view) = cv_root.get_cluster_view() {
                        cv_sm.state.sync_node_addrs(&view.disks);
                        *cv.write().unwrap() = Some(CachedPlacement::from_view(view));
                    }
                    thread::sleep(Duration::from_millis(500));
                }
            });
        }

        // Background Client Session Lease Watchdog: unlocks expired Open writers cleanly.
        {
            let wd_sm = Arc::clone(&sm);
            let wd_raft = Arc::clone(&raft);
            let wd_stop = Arc::clone(&stop);
            thread::spawn(move || {
                while !wd_stop.load(Ordering::Relaxed) {
                    thread::sleep(Duration::from_secs(2));
                    if !wd_raft.is_leader() {
                        continue;
                    }
                    let now = now_ms();
                    let mut expired_clients = HashSet::new();
                    for ls in &wd_sm.state.leases {
                        let mut map = ls.write().unwrap();
                        map.retain(|&cid, &mut exp| {
                            if exp <= now {
                                expired_clients.insert(cid);
                                false
                            } else {
                                true
                            }
                        });
                    }
                    if !expired_clients.is_empty() {
                        for bkt in &wd_sm.state.buckets {
                            let mut guard = bkt.write().unwrap();
                            for b in guard.blobs.values_mut() {
                                if b.state == BlobState::Open
                                    && expired_clients.contains(&b.owner_client_id)
                                {
                                    b.owner_client_id = 0;
                                }
                            }
                        }
                    }
                }
            });
        }

        // Decoupled Background LSM Flush & Compaction Threads:
        // - Flush thread streams dirty MemTable deltas into L0 SSTable Chunks and immediately
        //   commits the tiny A/B Manifest + resets Delta WAL without waiting for compaction.
        // - Compaction thread wakes via Condvar when L0 >= 4, executes rate-limited range-overlap
        //   K-way compaction (L0 + overlapping L1 only), and atomically updates the A/B Manifest!
        {
            let compact_notify = Arc::new((Mutex::new(false), Condvar::new()));

            let ck_sm = Arc::clone(&sm);
            let ck_stop = Arc::clone(&stop);
            let ck_notify = Arc::clone(&compact_notify);
            let flush_ops = std::env::var("XSTOR_META_FLUSH_OPS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(CHECKPOINT_INTERVAL);
            thread::spawn(move || {
                while !ck_stop.load(Ordering::Relaxed) {
                    thread::sleep(Duration::from_secs(1));
                    let wal_ops = ck_sm.wal_ops_since_ckpt.load(Ordering::Relaxed);
                    let mem_entries = ck_sm.state.active_memtable_entries();
                    if wal_ops >= flush_ops || mem_entries > ck_sm.state.memtable_max_entries {
                        ck_sm.persist_lsm_checkpoint_with_compact(false);
                        if ck_sm.state.lsm.l0_len() >= L0_COMPACTION_TRIGGER {
                            let (lock, cv) = &*ck_notify;
                            *lock.lock().unwrap() = true;
                            cv.notify_one();
                        }
                    }
                }
                let (lock, cv) = &*ck_notify;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            });

            let cmp_sm = Arc::clone(&sm);
            let cmp_stop = Arc::clone(&stop);
            thread::spawn(move || {
                let (lock, cv) = &*compact_notify;
                while !cmp_stop.load(Ordering::Relaxed) {
                    let triggered = lock.lock().unwrap();
                    let (mut g, _) = cv
                        .wait_timeout_while(triggered, Duration::from_secs(2), |&mut f| {
                            !f && !cmp_stop.load(Ordering::Relaxed)
                        })
                        .unwrap();
                    *g = false;
                    drop(g);
                    if cmp_stop.load(Ordering::Relaxed) {
                        break;
                    }
                    if cmp_sm.state.lsm.l0_len() >= L0_COMPACTION_TRIGGER {
                        cmp_sm.run_background_compaction();
                    }
                }
            });
        }

        Ok(Self {
            shard_id,
            listen_addr,
            root,
            sm,
            raft,
            group_commit,
            reactors,
            cached_view,
            metrics,
            alloc_cursor: AtomicUsize::new(0),
            next_task_id: AtomicU64::new(1),
            stop,
        })
    }

    pub fn stop_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stop)
    }

    pub fn update_peers(&self, new_peers: Vec<String>) {
        self.raft.update_peers(new_peers);
    }

    /// Inspect deduplicated ReplicaSet dictionary size (for diagnostics & unit tests).
    pub fn replica_set_count(&self) -> usize {
        self.sm.state.placement.read().unwrap().replica_sets.len()
    }

    /// Local Rack-Aware + Round-Robin Replica Placement using cached `ClusterView` + shard-partitioned
    /// `ChunkId` (`((shard_id + 1) << 48) | local_seq`). Zero Root RPCs on the write hot path!
    fn pick_replicas_from_view(
        &self,
        view: &ClusterView,
        count: u32,
        exclude_nodes: &[NodeId],
        storage_profile: &str,
    ) -> Option<Vec<DiskInfo>> {
        let profile_filter = storage_profile.trim().to_ascii_lowercase();
        let has_profile_filter = !profile_filter.is_empty() && profile_filter != "any";

        // Production Meta-WAL / User-Data Physical Disk Isolation:
        // Collect disks actively hosting Meta-Shard Raft WALs so when the user didn't explicitly
        // pin that profile and enough non-meta disks exist, user data chunks NEVER contend with
        // Meta-Shard Raft WAL NVMe FUA!
        let meta_disks: HashSet<(NodeId, DiskId)> = if !has_profile_filter {
            view.meta_shards
                .iter()
                .flat_map(|ms| ms.placements.iter().map(|p| (p.node_id, p.disk_id)))
                .collect()
        } else {
            HashSet::new()
        };

        let mut candidates: Vec<DiskInfo> = view
            .disks
            .iter()
            .filter(|d| {
                d.alive
                    && d.role != crate::types::DiskRole::Meta
                    && !exclude_nodes.contains(&d.node_id)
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

        if candidates.is_empty() {
            return None;
        }
        candidates.sort_by_key(|d| (d.node_id, d.disk_id));
        let cursor = self.alloc_cursor.fetch_add(1, Ordering::Relaxed);
        let rot = cursor % candidates.len();
        candidates.rotate_left(rot);

        let mut chosen = Vec::with_capacity(count as usize);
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
        // Pass 2: Fallback to distinct nodes when cluster has fewer racks than replicas.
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
        if chosen.len() >= count as usize {
            Some(chosen)
        } else {
            None
        }
    }

    /// Zero-allocation fast path for default (`profile == ""`, `exclude_nodes.is_empty()`) replica
    /// placement using the pre-computed Meta-WAL-isolated sorted candidate list!
    fn pick_replicas_fast(
        &self,
        cp: &CachedPlacement,
        count: u32,
        exclude_nodes: &[NodeId],
        storage_profile: &str,
    ) -> Option<Vec<DiskInfo>> {
        let profile_filter = storage_profile.trim();
        let is_default = (profile_filter.is_empty() || profile_filter.eq_ignore_ascii_case("any"))
            && exclude_nodes.is_empty();
        if !is_default || cp.default_distinct_nodes < count as usize || cp.default_candidates.is_empty() {
            return self.pick_replicas_from_view(&cp.view, count, exclude_nodes, storage_profile);
        }
        let cands = &cp.default_candidates;
        let len = cands.len();
        let rot = self.alloc_cursor.fetch_add(1, Ordering::Relaxed) % len;
        let need = count as usize;
        let mut chosen: Vec<DiskInfo> = Vec::with_capacity(need);
        // Pass 1: Strict rack & node diversity (zero HashSet heap alloc — linear scan on <= 3 items!).
        for step in 0..len {
            if chosen.len() >= need {
                break;
            }
            let d = &cands[(rot + step) % len];
            if !chosen.iter().any(|x| x.node_id == d.node_id || x.rack == d.rack) {
                chosen.push(d.clone());
            }
        }
        // Pass 2: Fallback to distinct-node if fewer distinct racks than `count`.
        if chosen.len() < need {
            for step in 0..len {
                if chosen.len() >= need {
                    break;
                }
                let d = &cands[(rot + step) % len];
                if !chosen.iter().any(|x| x.node_id == d.node_id) {
                    chosen.push(d.clone());
                }
            }
        }
        if chosen.len() >= need {
            Some(chosen)
        } else {
            None
        }
    }

    fn alloc_replicas_local(
        &self,
        count: u32,
        exclude_nodes: &[NodeId],
        storage_profile: &str,
    ) -> Result<Vec<ReplicaLoc>> {
        let chosen = {
            let guard = self.cached_view.read().unwrap();
            guard
                .as_ref()
                .and_then(|cp| self.pick_replicas_fast(cp, count, exclude_nodes, storage_profile))
        };

        let chosen = match chosen {
            Some(c) => c,
            None => {
                // On-demand refresh if cache is cold or topology just changed (e.g. fresh startup/test).
                let view = self.root.get_cluster_view()?;
                let cp = CachedPlacement::from_view(view);
                let picked = self
                    .pick_replicas_fast(&cp, count, exclude_nodes, storage_profile)
                    .ok_or_else(|| {
                        XstorError::Protocol(format!(
                            "not enough healthy distinct nodes for {} replicas (profile='{}')",
                            count, storage_profile
                        ))
                    })?;
                *self.cached_view.write().unwrap() = Some(cp);
                picked
            }
        };

        let seq = self
            .sm
            .state
            .next_local_chunk_seq
            .fetch_add(1, Ordering::Relaxed);
        let cid = (((self.shard_id as u64) + 1) << 48) | (seq & 0x0000_FFFF_FFFF_FFFF);
        Ok(chosen
            .into_iter()
            .map(|d| ReplicaLoc {
                node_id: d.node_id,
                data_addr: d.data_addr,
                disk_id: d.disk_id,
                chunk_id: cid,
                version: 1,
            })
            .collect())
    }

    fn require_leader(&self) -> std::result::Result<(), Vec<u8>> {
        if self.raft.is_leader() {
            Ok(())
        } else {
            let leader = self.raft.leader_addr().unwrap_or_default();
            Err(Self::err(&format!("NOT_LEADER:{}", leader)))
        }
    }

    /// Production **Thread-Per-Core `tokio` Async RPC Server with Deterministic Round-Robin Accept**:
    /// - Spawns `XSTOR_META_REACTORS` (default 16) isolated `tokio` `current_thread` runtimes.
    /// - Deterministic round-robin accept guarantees **exact 1:1 connection-to-core balance**
    ///   (avoiding `SO_REUSEPORT` hash-collision skew where some cores idle while others overload!).
    /// - Every connection uses lock-free `stream.into_split()` (`OwnedReadHalf` + `OwnedWriteHalf`,
    ///   zero `BiLock` mutex!) with `BytesMut` zero-copy framing & 64-frame `write_all` coalescing!
    pub fn serve(self: &Arc<Self>) -> Result<()> {
        let listener = TcpListener::bind(&self.listen_addr)?;
        unsafe {
            libc::listen(listener.as_raw_fd(), 4096);
        }
        listener.set_nonblocking(true)?;

        // Also bind a uTCP (UDP / mlx5 bifurcated) Raft peer listener on the same port so
        // Meta-Shard Raft replication can bypass kernel TCP when XSTOR_RAFT_TRANSPORT=utcp / mlx5!
        let _utcp_raft_handle = {
            let addr = self.listen_addr.clone();
            let raft = Arc::clone(&self.raft);
            let stop = Arc::clone(&self.stop);
            thread::spawn(move || {
                let Ok(utcp_ln) =
                    xstor_utcp::UtcpListener::bind(&addr, xstor_utcp::UtcpConfig::default())
                else {
                    return;
                };
                let utcp_ln = Arc::new(utcp_ln);
                while !stop.load(Ordering::Relaxed) {
                    let (client_addr, conn_id) = match utcp_ln.try_recv_syn() {
                        Ok(Some(pair)) => pair,
                        Ok(None) | Err(_) => continue,
                    };
                    let raft_c = Arc::clone(&raft);
                    let stop_c = Arc::clone(&stop);
                    let ln_c = Arc::clone(&utcp_ln);
                    thread::spawn(move || {
                        let Ok(mut stream) = ln_c.complete_accept(client_addr, conn_id) else {
                            return;
                        };
                        while !stop_c.load(Ordering::Relaxed) {
                            let req = match stream.recv_frame() {
                                Ok(f) => f,
                                Err(_) => break,
                            };
                            let resp = raft_c.try_handle_rpc(&req).unwrap_or_else(|| vec![0]);
                            if stream.send_frame_pipelined(&resp).is_err() {
                                break;
                            }
                        }
                    });
                }
            })
        };

        let num_reactors = self.reactors.len();
        let mut conn_txs = Vec::with_capacity(num_reactors);
        let mut handles = Vec::with_capacity(num_reactors);
        for _ in 0..num_reactors {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<TcpStream>();
            conn_txs.push(tx);
            let srv = Arc::clone(self);
            handles.push(thread::spawn(move || {
                srv.tokio_reactor_loop(rx);
            }));
        }

        let mut rr: usize = 0;
        while !self.stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => {
                    let _ = stream.set_nonblocking(true);
                    let _ = stream.set_nodelay(true);
                    let ridx = rr % num_reactors;
                    rr = rr.wrapping_add(1);
                    let _ = conn_txs[ridx].send(stream);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(1));
                }
                Err(_) => break,
            }
        }
        drop(conn_txs);
        for h in handles {
            let _ = h.join();
        }
        Ok(())
    }

    fn tokio_reactor_loop(
        self: Arc<Self>,
        mut conn_rx: tokio::sync::mpsc::UnboundedReceiver<TcpStream>,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .expect("build tokio current_thread reactor");
        let local = tokio::task::LocalSet::new();
        let srv = self;
        rt.block_on(local.run_until(async move {
            while !srv.stop.load(Ordering::Relaxed) {
                match tokio::time::timeout(Duration::from_millis(50), conn_rx.recv()).await {
                    Ok(Some(std_stream)) => {
                        if let Ok(stream) = tokio::net::TcpStream::from_std(std_stream) {
                            let srv_conn = Arc::clone(&srv);
                            tokio::task::spawn_local(async move {
                                srv_conn.handle_tokio_conn(stream).await;
                            });
                        }
                    }
                    Ok(None) => break,
                    Err(_) => continue,
                }
            }
        }));
    }

    async fn handle_tokio_conn(self: Arc<Self>, mut stream: tokio::net::TcpStream) {
        let (reply_tx, mut reply_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();

        let mut rbuf = BytesMut::with_capacity(64 * 1024);
        let mut wbuf: Vec<u8> = Vec::with_capacity(64 * 1024);

        // Helper closure-style flush: try non-blocking `try_write` first (zero-await fast path!),
        // fall back to `write_all().await` only on partial write / WouldBlock.
        async fn flush_wbuf(stream: &mut tokio::net::TcpStream, wbuf: &mut Vec<u8>) -> bool {
            let mut off = 0usize;
            while off < wbuf.len() {
                match stream.try_write(&wbuf[off..]) {
                    Ok(0) => {
                        wbuf.clear();
                        return false;
                    }
                    Ok(n) => off += n,
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        if stream.write_all(&wbuf[off..]).await.is_err() {
                            wbuf.clear();
                            return false;
                        }
                        break;
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => {
                        wbuf.clear();
                        return false;
                    }
                }
            }
            wbuf.clear();
            true
        }

        while !self.stop.load(Ordering::Relaxed) {
            tokio::select! {
                biased;
                maybe_reply = reply_rx.recv() => {
                    let Some(first) = maybe_reply else { break };
                    wbuf.extend_from_slice(&first);
                    let mut cnt = 1usize;
                    while cnt < 64 {
                        match reply_rx.try_recv() {
                            Ok(chunk) => {
                                wbuf.extend_from_slice(&chunk);
                                cnt += 1;
                            }
                            Err(_) => break,
                        }
                    }
                    if !flush_wbuf(&mut stream, &mut wbuf).await {
                        break;
                    }
                }
                read_res = stream.read_buf(&mut rbuf) => {
                    match read_res {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                    let mut closed = false;
                    loop {
                        if rbuf.len() < 4 {
                            break;
                        }
                        let frame_len = u32::from_le_bytes(rbuf[..4].try_into().unwrap()) as usize;
                        if frame_len > 64 * 1024 * 1024 {
                            closed = true;
                            break;
                        }
                        if rbuf.len() < 4 + frame_len {
                            break;
                        }
                        let frame = &rbuf[4..4 + frame_len];
                        if let Some(raft_resp) = self.raft.try_handle_rpc(frame) {
                            wbuf.extend_from_slice(&(raft_resp.len() as u32).to_le_bytes());
                            wbuf.extend_from_slice(&raft_resp);
                        } else {
                            let (mux_req_id, after_mux) = if frame.len() >= 9 && frame[0] == MUX_OP {
                                let rid = u64::from_le_bytes(frame[1..9].try_into().unwrap());
                                (Some(rid), &frame[9..])
                            } else {
                                (None, frame)
                            };
                            let (idemp_key, inner) =
                                if after_mux.len() >= 17 && after_mux[0] == IDEMP_OP {
                                    let cid =
                                        u64::from_le_bytes(after_mux[1..9].try_into().unwrap());
                                    let seq =
                                        u64::from_le_bytes(after_mux[9..17].try_into().unwrap());
                                    (Some((cid, seq)), &after_mux[17..])
                                } else {
                                    (None, after_mux)
                                };
                            let mut idemp_guard: Option<IdempGuard> = None;
                            let mut cached_resp: Option<Vec<u8>> = None;
                            if let Some((cid, seq)) = idemp_key {
                                match self.sm.state.idemp.begin(cid, seq) {
                                    IdempBegin::Hit(resp) => cached_resp = Some(resp),
                                    IdempBegin::Proceed(g) => idemp_guard = Some(g),
                                }
                            }
                            if let Some(resp) = cached_resp {
                                match mux_req_id {
                                    Some(rid) => {
                                        let total = (9 + resp.len()) as u32;
                                        wbuf.extend_from_slice(&total.to_le_bytes());
                                        wbuf.push(MUX_OP);
                                        wbuf.extend_from_slice(&rid.to_le_bytes());
                                        wbuf.extend_from_slice(&resp);
                                    }
                                    None => {
                                        wbuf.extend_from_slice(&(resp.len() as u32).to_le_bytes());
                                        wbuf.extend_from_slice(&resp);
                                    }
                                }
                            } else {
                                let req_op = inner.first().copied().unwrap_or(0);
                                let req_t0 = std::time::Instant::now();
                                match self.dispatch_async(inner) {
                                    DispatchResult::Immediate(resp) => {
                                        if resp.first().copied() == Some(ERR) {
                                            self.metrics.err_ops.fetch_add(1, Ordering::Relaxed);
                                        } else {
                                            self.metrics.record_op_latency(
                                                req_op,
                                                req_t0.elapsed().as_micros() as u64,
                                            );
                                        }
                                        // Only cache non-retryable OK immediate responses; drop guard on errors
                                        // (e.g. NOT_LEADER) so client can safely retry to the new Leader!
                                        if let Some(g) = idemp_guard {
                                            if resp.first().copied() == Some(OK) {
                                                g.commit(resp.clone());
                                            }
                                        }
                                        match mux_req_id {
                                            Some(rid) => {
                                                let total = (9 + resp.len()) as u32;
                                                wbuf.extend_from_slice(&total.to_le_bytes());
                                                wbuf.push(MUX_OP);
                                                wbuf.extend_from_slice(&rid.to_le_bytes());
                                                wbuf.extend_from_slice(&resp);
                                            }
                                            None => {
                                                wbuf.extend_from_slice(
                                                    &(resp.len() as u32).to_le_bytes(),
                                                );
                                                wbuf.extend_from_slice(&resp);
                                            }
                                        }
                                    }
                                    DispatchResult::AsyncCommit {
                                        delta,
                                        apply_op,
                                        latch,
                                        ok_resp,
                                    } => {
                                        let wire_delta = if let Some((cid, seq)) = idemp_key {
                                            encode_delta_idemp_wrap(cid, seq, &ok_resp, &delta)
                                        } else {
                                            delta
                                        };
                                        self.group_commit.enqueue(
                                            wire_delta,
                                            apply_op,
                                            latch,
                                            idemp_guard,
                                            ok_resp,
                                            ReplyTarget::Tokio {
                                                tx: reply_tx.clone(),
                                                mux_req_id,
                                            },
                                            req_op,
                                            req_t0,
                                        );
                                    }
                                }
                            }
                        }
                        rbuf.advance(4 + frame_len);
                    }
                    // Also piggyback any ready async commit replies into the same TCP write!
                    let mut cnt = 0usize;
                    while cnt < 64 {
                        match reply_rx.try_recv() {
                            Ok(chunk) => {
                                wbuf.extend_from_slice(&chunk);
                                cnt += 1;
                            }
                            Err(_) => break,
                        }
                    }
                    if !wbuf.is_empty() && !flush_wbuf(&mut stream, &mut wbuf).await {
                        break;
                    }
                    if closed {
                        break;
                    }
                }
            }
        }
    }

    #[allow(dead_code)]
    fn reactor_loop(self: &Arc<Self>, ridx: usize) {
        struct ConnState {
            stream: TcpStream,
            cgen: u64,
            read_buf: Vec<u8>,
            read_pos: usize,
            write_buf: Vec<u8>,
            write_pos: usize,
            epoll_out_armed: bool,
        }

        impl ConnState {
            fn push_frame(&mut self, resp: &[u8]) {
                self.write_buf
                    .extend_from_slice(&(resp.len() as u32).to_le_bytes());
                self.write_buf.extend_from_slice(resp);
            }

            #[inline]
            fn push_mux_frame(&mut self, mux_req_id: Option<u64>, resp: &[u8]) {
                match mux_req_id {
                    Some(rid) => {
                        let total = (9 + resp.len()) as u32;
                        self.write_buf.extend_from_slice(&total.to_le_bytes());
                        self.write_buf.push(MUX_OP);
                        self.write_buf.extend_from_slice(&rid.to_le_bytes());
                        self.write_buf.extend_from_slice(resp);
                    }
                    None => self.push_frame(resp),
                }
            }

            fn flush(&mut self, epfd: RawFd, fd: RawFd) -> bool {
                while self.write_pos < self.write_buf.len() {
                    match self.stream.write(&self.write_buf[self.write_pos..]) {
                        Ok(0) => return false,
                        Ok(n) => self.write_pos += n,
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            if !self.epoll_out_armed {
                                let mut ev = libc::epoll_event {
                                    events: (libc::EPOLLIN | libc::EPOLLOUT) as u32,
                                    u64: fd as u64,
                                };
                                unsafe {
                                    libc::epoll_ctl(epfd, libc::EPOLL_CTL_MOD, fd, &mut ev);
                                }
                                self.epoll_out_armed = true;
                            }
                            return true;
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(_) => return false,
                    }
                }
                self.write_buf.clear();
                self.write_pos = 0;
                if self.epoll_out_armed {
                    let mut ev = libc::epoll_event {
                        events: libc::EPOLLIN as u32,
                        u64: fd as u64,
                    };
                    unsafe {
                        libc::epoll_ctl(epfd, libc::EPOLL_CTL_MOD, fd, &mut ev);
                    }
                    self.epoll_out_armed = false;
                }
                true
            }
        }

        let epfd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if epfd < 0 {
            return;
        }
        let inbox = &self.reactors[ridx];
        let efd = inbox.event_fd;
        let mut ev_wake = libc::epoll_event {
            events: libc::EPOLLIN as u32,
            u64: efd as u64,
        };
        unsafe {
            libc::epoll_ctl(epfd, libc::EPOLL_CTL_ADD, efd, &mut ev_wake);
        }

        let mut conns: HashMap<RawFd, ConnState> = HashMap::with_capacity(128);
        let mut events = vec![libc::epoll_event { events: 0, u64: 0 }; 256];
        let mut tmp_buf = [0u8; 64 * 1024];

        while !self.stop.load(Ordering::Relaxed) {
            let n = unsafe {
                libc::epoll_wait(epfd, events.as_mut_ptr(), events.len() as i32, 20)
            };
            if n < 0 {
                continue;
            }
            for i in 0..(n as usize) {
                let fd = events[i].u64 as RawFd;
                let ev_mask = events[i].events;

                if fd == efd {
                    inbox.drain_wake();
                    // 1. Register newly accepted connections
                    let new_list = {
                        let mut q = inbox.new_conns.lock().unwrap();
                        if q.is_empty() {
                            Vec::new()
                        } else {
                            std::mem::take(&mut *q)
                        }
                    };
                    for (stream, cgen) in new_list {
                        let cfd = stream.as_raw_fd();
                        let mut cev = libc::epoll_event {
                            events: libc::EPOLLIN as u32,
                            u64: cfd as u64,
                        };
                        unsafe {
                            libc::epoll_ctl(epfd, libc::EPOLL_CTL_ADD, cfd, &mut cev);
                        }
                        conns.insert(
                            cfd,
                            ConnState {
                                stream,
                                cgen,
                                read_buf: Vec::with_capacity(4096),
                                read_pos: 0,
                                write_buf: Vec::with_capacity(4096),
                                write_pos: 0,
                                epoll_out_armed: false,
                            },
                        );
                    }
                    // 2. Deliver batched async commit responses from GroupCommitBatcher!
                    let ready_list = {
                        let mut q = inbox.ready_resps.lock().unwrap();
                        if q.is_empty() {
                            Vec::new()
                        } else {
                            std::mem::take(&mut *q)
                        }
                    };
                    let mut touched_fds = Vec::with_capacity(ready_list.len());
                    for (cfd, cgen, resp) in ready_list {
                        if let Some(conn) = conns.get_mut(&cfd) {
                            if conn.cgen == cgen {
                                conn.push_frame(&resp);
                                touched_fds.push(cfd);
                            }
                        }
                    }
                    for cfd in touched_fds {
                        let alive = conns
                            .get_mut(&cfd)
                            .map(|c| c.flush(epfd, cfd))
                            .unwrap_or(true);
                        if !alive {
                            unsafe {
                                libc::epoll_ctl(epfd, libc::EPOLL_CTL_DEL, cfd, std::ptr::null_mut());
                            }
                            conns.remove(&cfd);
                        }
                    }
                    continue;
                }

                // Client socket event
                let mut alive = true;
                if (ev_mask & (libc::EPOLLERR | libc::EPOLLHUP) as u32) != 0 {
                    alive = false;
                }
                if alive && (ev_mask & libc::EPOLLIN as u32) != 0 {
                    if let Some(conn) = conns.get_mut(&fd) {
                        loop {
                            match conn.stream.read(&mut tmp_buf) {
                                Ok(0) => {
                                    alive = false;
                                    break;
                                }
                                Ok(nr) => conn.read_buf.extend_from_slice(&tmp_buf[..nr]),
                                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                                Err(_) => {
                                    alive = false;
                                    break;
                                }
                            }
                        }
                        // Parse & dispatch all complete length-prefixed frames in read_buf
                        while alive {
                            let avail = conn.read_buf.len() - conn.read_pos;
                            if avail < 4 {
                                break;
                            }
                            let frame_len = u32::from_le_bytes(
                                conn.read_buf[conn.read_pos..conn.read_pos + 4]
                                    .try_into()
                                    .unwrap(),
                            ) as usize;
                            if frame_len > 64 * 1024 * 1024 {
                                alive = false;
                                break;
                            }
                            if avail < 4 + frame_len {
                                break;
                            }
                            let start = conn.read_pos + 4;
                            let end = start + frame_len;
                            let cgen = conn.cgen;
                            let frame = &conn.read_buf[start..end];
                            if let Some(raft_resp) = self.raft.try_handle_rpc(frame) {
                                conn.push_frame(&raft_resp);
                            } else {
                                // Unwrap multiplexed pipelined envelope `[0xFE][req_id:8][payload]` if present.
                                let (mux_req_id, inner) = if frame.len() >= 9 && frame[0] == MUX_OP {
                                    let rid = u64::from_le_bytes(frame[1..9].try_into().unwrap());
                                    (Some(rid), &frame[9..])
                                } else {
                                    (None, frame)
                                };
                                match self.dispatch_async(inner) {
                                    DispatchResult::Immediate(resp) => {
                                        conn.push_mux_frame(mux_req_id, &resp);
                                    }
                                    DispatchResult::AsyncCommit {
                                        delta,
                                        apply_op,
                                        latch,
                                        ok_resp,
                                    } => {
                                        self.group_commit.enqueue(
                                            delta,
                                            apply_op,
                                            latch,
                                            None,
                                            ok_resp,
                                            ReplyTarget::Tcp {
                                                reactor_idx: ridx,
                                                conn_fd: fd,
                                                conn_gen: cgen,
                                                mux_req_id,
                                            },
                                            inner.first().copied().unwrap_or(0),
                                            std::time::Instant::now(),
                                        );
                                    }
                                }
                            }
                            conn.read_pos = end;
                        }
                        if conn.read_pos == conn.read_buf.len() {
                            conn.read_buf.clear();
                            conn.read_pos = 0;
                        } else if conn.read_pos >= 64 * 1024 {
                            conn.read_buf.drain(..conn.read_pos);
                            conn.read_pos = 0;
                        }
                        if alive && !conn.write_buf.is_empty() {
                            alive = conn.flush(epfd, fd);
                        }
                    }
                }
                if alive && (ev_mask & libc::EPOLLOUT as u32) != 0 {
                    if let Some(conn) = conns.get_mut(&fd) {
                        alive = conn.flush(epfd, fd);
                    }
                }
                if !alive {
                    unsafe {
                        libc::epoll_ctl(epfd, libc::EPOLL_CTL_DEL, fd, std::ptr::null_mut());
                    }
                    conns.remove(&fd);
                }
            }
        }
        unsafe {
            libc::close(epfd);
        }
    }

    /// Ultra-low-overhead `SO_REUSEPORT` batched `recvmmsg(64)` / `sendmmsg(64)` uTCP Reactor:
    /// - Zero TCP state machine, zero `epoll_wait`, zero acceptor lock!
    /// - Kernel RSS spreads incoming uTCP RPC datagrams across all `R` Reactor cores.
    /// - Receives up to 64 requests in ONE `recvmmsg` syscall, verifies CRC32C, executes zero-alloc
    ///   `dispatch_async`, and flushes all immediate responses in ONE `sendmmsg` syscall!
    #[allow(dead_code)]
    fn utcp_reactor_loop(&self) {
        let fd = match bind_reuseport_udp(&self.listen_addr) {
            Ok(f) => f,
            Err(_) => return,
        };

        let mut rx_bufs: Vec<Vec<u8>> = (0..UTCP_BATCH_MAX).map(|_| vec![0u8; 4096]).collect();
        let mut rx_iovs: Vec<libc::iovec> = rx_bufs
            .iter_mut()
            .map(|b| libc::iovec {
                iov_base: b.as_mut_ptr() as *mut libc::c_void,
                iov_len: b.len(),
            })
            .collect();
        let mut rx_addrs: Vec<libc::sockaddr_storage> =
            vec![unsafe { std::mem::zeroed() }; UTCP_BATCH_MAX];
        let mut rx_msgs: Vec<libc::mmsghdr> = vec![unsafe { std::mem::zeroed() }; UTCP_BATCH_MAX];

        let mut tx_bufs: Vec<Vec<u8>> = (0..UTCP_BATCH_MAX)
            .map(|_| Vec::with_capacity(512))
            .collect();
        let mut tx_iovs: Vec<libc::iovec> = vec![unsafe { std::mem::zeroed() }; UTCP_BATCH_MAX];
        let mut tx_addrs: Vec<libc::sockaddr_storage> =
            vec![unsafe { std::mem::zeroed() }; UTCP_BATCH_MAX];
        let mut tx_msgs: Vec<libc::mmsghdr> = vec![unsafe { std::mem::zeroed() }; UTCP_BATCH_MAX];

        while !self.stop.load(Ordering::Relaxed) {
            for i in 0..UTCP_BATCH_MAX {
                rx_msgs[i].msg_hdr.msg_name =
                    &mut rx_addrs[i] as *mut libc::sockaddr_storage as *mut libc::c_void;
                rx_msgs[i].msg_hdr.msg_namelen =
                    std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
                rx_msgs[i].msg_hdr.msg_iov = &mut rx_iovs[i];
                rx_msgs[i].msg_hdr.msg_iovlen = 1;
                rx_msgs[i].msg_len = 0;
            }
            let n = unsafe {
                libc::recvmmsg(
                    fd,
                    rx_msgs.as_mut_ptr(),
                    UTCP_BATCH_MAX as libc::c_uint,
                    libc::MSG_WAITFORONE,
                    std::ptr::null_mut(),
                )
            };
            if n <= 0 {
                continue;
            }
            let mut n_tx = 0usize;
            for i in 0..(n as usize) {
                let len = rx_msgs[i].msg_len as usize;
                if len < UTCP_META_HDR_LEN {
                    continue;
                }
                let pkt = &rx_bufs[i][..len];
                if pkt[..4] != UTCP_META_MAGIC {
                    continue;
                }
                let req_id = u64::from_le_bytes(pkt[4..12].try_into().unwrap());
                let expected_crc = u32::from_le_bytes(pkt[12..16].try_into().unwrap());
                let payload = &pkt[16..];
                if crc32c(payload) != expected_crc {
                    continue;
                }
                let peer = rx_addrs[i];
                let peer_len = rx_msgs[i].msg_hdr.msg_namelen;
                match self.dispatch_async(payload) {
                    DispatchResult::Immediate(resp) => {
                        if resp.len() + UTCP_META_HDR_LEN <= 60_000 {
                            encode_utcp_meta_pkt(req_id, &resp, &mut tx_bufs[n_tx]);
                            tx_addrs[n_tx] = peer;
                            tx_iovs[n_tx] = libc::iovec {
                                iov_base: tx_bufs[n_tx].as_mut_ptr() as *mut libc::c_void,
                                iov_len: tx_bufs[n_tx].len(),
                            };
                            tx_msgs[n_tx].msg_hdr.msg_name =
                                &mut tx_addrs[n_tx] as *mut libc::sockaddr_storage
                                    as *mut libc::c_void;
                            tx_msgs[n_tx].msg_hdr.msg_namelen = peer_len;
                            tx_msgs[n_tx].msg_hdr.msg_iov = &mut tx_iovs[n_tx];
                            tx_msgs[n_tx].msg_hdr.msg_iovlen = 1;
                            tx_msgs[n_tx].msg_len = 0;
                            n_tx += 1;
                        }
                    }
                    DispatchResult::AsyncCommit {
                        delta,
                        apply_op,
                        latch,
                        ok_resp,
                    } => {
                        self.group_commit.enqueue(
                            delta,
                            apply_op,
                            latch,
                            None,
                            ok_resp,
                            ReplyTarget::Utcp {
                                sock_fd: fd,
                                peer,
                                peer_len,
                                req_id,
                            },
                            payload.first().copied().unwrap_or(0),
                            std::time::Instant::now(),
                        );
                    }
                }
            }
            if n_tx > 0 {
                unsafe {
                    libc::sendmmsg(fd, tx_msgs.as_mut_ptr(), n_tx as libc::c_uint, 0);
                }
            }
        }
        unsafe {
            libc::close(fd);
        }
    }

    fn dispatch_async(&self, req: &[u8]) -> DispatchResult {
        if req.is_empty() {
            return DispatchResult::Immediate(Self::err("empty meta req"));
        }
        let op = req[0];
        // Lock-free relaxed atomic metrics accounting (zero contention on hot path!)
        match op {
            x if x == MetaOp::GetBlob as u8 => {
                self.metrics.read_ops.fetch_add(1, Ordering::Relaxed);
            }
            x if x == MetaOp::ListPrefix as u8 || x == MetaOp::ListTrash as u8 => {
                self.metrics.list_ops.fetch_add(1, Ordering::Relaxed);
            }
            x if x == MetaOp::DeleteBlob as u8 => {
                self.metrics.delete_ops.fetch_add(1, Ordering::Relaxed);
            }
            x if x == MetaOp::CreateBlob as u8
                || x == MetaOp::CommitBlob as u8
                || x == MetaOp::AllocateStripe as u8
                || x == MetaOp::ReplaceLastStripe as u8
                || x == MetaOp::UpdateBlobSize as u8
                || x == MetaOp::ReopenBlob as u8
                || x == MetaOp::RenameBlob as u8
                || x == MetaOp::RestoreTrash as u8 =>
            {
                self.metrics.write_ops.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        let mut dec = Decoder::new(&req[1..]);

        match op {
            x if x == MetaOp::RenewClientLease as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(client_id), Ok(ttl_ms)) = (dec.u64(), dec.u64()) else {
                    return DispatchResult::Immediate(Self::err("bad RenewClientLease args"));
                };
                self.sm.state.renew_client_lease(client_id, ttl_ms);
                DispatchResult::Immediate(vec![OK])
            }
            x if x == MetaOp::CreateBlob as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (
                    Ok(bucket),
                    Ok(key),
                    Ok(rep_cnt),
                    Ok(chunk_size_arg),
                    Ok(client_id),
                    Ok(ttl_ms),
                    Ok(storage_profile),
                ) = (
                    dec.str(),
                    dec.str(),
                    dec.u32(),
                    dec.u64(),
                    dec.u64(),
                    dec.u64(),
                    dec.str(),
                )
                else {
                    return DispatchResult::Immediate(Self::err("bad CreateBlob args"));
                };
                let chunk_size = if chunk_size_arg == 0 {
                    DEFAULT_CHUNK_SIZE
                } else {
                    chunk_size_arg
                };
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);

                // Local 0-Root-RPC replica placement BEFORE acquiring the single FSM bucket lock!
                let replicas =
                    match self.alloc_replicas_local(rep_cnt.max(1), &[], &storage_profile) {
                        Ok(r) => r,
                        Err(e) => return DispatchResult::Immediate(Self::err(&e.to_string())),
                    };
                let (cid, pid) = self.sm.state.intern_replicas(&replicas);

                // Strict Commit-Before-Apply + InflightKeyLatch + Zero-Deserialization LeaderApplyOp
                // + Lock-Free Placement Snapshot + Zero-Alloc Direct Wire Encoding!
                let latch = self.sm.state.inflight_latch.acquire_one(fk.clone());
                let (ok_resp, delta, apply_op) = {
                    let now = now_ms();
                    let next_ver = {
                        let bkt = self.sm.state.buckets[bidx].read().unwrap();
                        if let Some(existing) = bkt.blobs.get(&fk) {
                            if existing.state == BlobState::Open
                                && existing.owner_client_id != client_id
                                && self.sm.state.is_client_alive(existing.owner_client_id, now)
                            {
                                return DispatchResult::Immediate(Self::err(&format!(
                                    "LEASE_CONFLICT: {}/{} is actively written by client {}",
                                    bucket, key, existing.owner_client_id
                                )));
                            }
                            existing.version + 1
                        } else {
                            1
                        }
                    };
                    self.sm.state.renew_client_lease(client_id, ttl_ms);
                    let ep = self.sm.state.bump_epoch();
                    let blob_id = self.sm.state.alloc_blob_id();
                    let cb = CompactBlob {
                        blob_id,
                        last_epoch: ep,
                        bucket,
                        key,
                        state: BlobState::Open,
                        owner_client_id: client_id,
                        size: 0,
                        version: next_ver,
                        chunk_size,
                        storage_profile,
                        chunks: vec![CompactStripe {
                            chunk_id: cid,
                            placement_id: pid,
                            size: 0,
                        }],
                    };
                    let (resp_bytes, d) = self.sm.state.with_placement_dict(|dict| {
                        let d = self.sm.state.encode_delta_compact(ep, &cb, dict);
                        let mut enc = Encoder::new();
                        enc.u8(OK);
                        dict.encode_compact_blob_direct(&mut enc, &cb);
                        (enc.into_bytes(), d)
                    });
                    let op = LeaderApplyOp::Upsert { fk, bidx, blob: cb };
                    (resp_bytes, d, op)
                };

                DispatchResult::AsyncCommit {
                    delta,
                    apply_op,
                    latch,
                    ok_resp,
                }
            }
            x if x == MetaOp::AllocateStripe as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(bucket), Ok(key), Ok(client_id), Ok(rep_cnt), Ok(prev_chunk_size), Ok(n_excl)) = (
                    dec.str(),
                    dec.str(),
                    dec.u64(),
                    dec.u32(),
                    dec.u64(),
                    dec.u32(),
                ) else {
                    return DispatchResult::Immediate(Self::err("bad AllocateStripe args"));
                };
                let mut exclude_nodes = Vec::with_capacity(n_excl as usize);
                for _ in 0..n_excl {
                    if let Ok(nid) = dec.u32() {
                        exclude_nodes.push(nid);
                    }
                }
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let profile = {
                    let bkt = self.sm.state.buckets[bidx].read().unwrap();
                    let Some(b) = bkt.blobs.get(&fk) else {
                        return DispatchResult::Immediate(Self::err(
                            "STALE_LEASE: blob not found for AllocateStripe",
                        ));
                    };
                    if b.state != BlobState::Open || b.owner_client_id != client_id {
                        return DispatchResult::Immediate(Self::err(
                            "STALE_LEASE: client does not own write lease",
                        ));
                    }
                    b.storage_profile.clone()
                };
                let replicas =
                    match self.alloc_replicas_local(rep_cnt.max(1), &exclude_nodes, &profile) {
                        Ok(r) => r,
                        Err(e) => return DispatchResult::Immediate(Self::err(&e.to_string())),
                    };
                let (cid, pid) = self.sm.state.intern_replicas(&replicas);
                let latch = self.sm.state.inflight_latch.acquire_one(fk.clone());
                let (stripe, delta) = {
                    let dict = self.sm.state.placement.read().unwrap();
                    let bkt = self.sm.state.buckets[bidx].read().unwrap();
                    let Some(old_b) = bkt.blobs.get(&fk) else {
                        return DispatchResult::Immediate(Self::err("STALE_LEASE: blob missing"));
                    };
                    if old_b.state != BlobState::Open || old_b.owner_client_id != client_id {
                        return DispatchResult::Immediate(Self::err(
                            "STALE_LEASE: client does not own write lease",
                        ));
                    }
                    let ep = self.sm.state.bump_epoch();
                    let mut off: u64 = old_b.chunks.iter().map(|c| c.size as u64).sum();
                    if let Some(prev) = old_b.chunks.last() {
                        if prev_chunk_size > 0 {
                            off = off - prev.size as u64 + prev_chunk_size;
                        }
                    }
                    let idx = old_b.chunks.len() as u32;
                    let ver = old_b.version;
                    let cs = CompactStripe {
                        chunk_id: cid,
                        placement_id: pid,
                        size: 0,
                    };
                    let slots = dict
                        .replica_sets
                        .get(pid as usize)
                        .map(|v| v.as_slice())
                        .unwrap_or(&[]);
                    // O(1) incremental AppendStripe delta (~50B regardless of blob chunk count!)
                    let d = self.sm.state.encode_delta_append_stripe(
                        ep,
                        &fk,
                        idx,
                        prev_chunk_size as u32,
                        cid,
                        slots,
                        false,
                        client_id,
                    );
                    let mat = dict.materialize_stripe(idx, off, &cs, ver);
                    (mat, d)
                };
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.chunk_stripe(&stripe);
                let apply_op = LeaderApplyOp::Delta {
                    bidx: Some(bidx),
                    raw: delta.clone(),
                };
                DispatchResult::AsyncCommit {
                    delta,
                    apply_op,
                    latch,
                    ok_resp: enc.into_bytes(),
                }
            }
            x if x == MetaOp::ReopenBlob as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (
                    Ok(bucket),
                    Ok(key),
                    Ok(client_id),
                    Ok(ttl_ms),
                    Ok(force),
                    Ok(prev_chunk_size),
                    Ok(rep_cnt),
                ) = (
                    dec.str(),
                    dec.str(),
                    dec.u64(),
                    dec.u64(),
                    dec.bool(),
                    dec.u64(),
                    dec.u32(),
                )
                else {
                    return DispatchResult::Immediate(Self::err("bad ReopenBlob args"));
                };
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let profile = {
                    let now = now_ms();
                    let bkt = self.sm.state.buckets[bidx].read().unwrap();
                    let Some(existing) = bkt.blobs.get(&fk) else {
                        return DispatchResult::Immediate(Self::err("blob not found for ReopenBlob"));
                    };
                    if existing.state == BlobState::Open
                        && existing.owner_client_id != client_id
                        && self.sm.state.is_client_alive(existing.owner_client_id, now)
                        && !force
                    {
                        return DispatchResult::Immediate(Self::err(&format!(
                            "LEASE_CONFLICT: {}/{} is actively written by client {} (use force_open to take over)",
                            bucket, key, existing.owner_client_id
                        )));
                    }
                    let prof = existing.storage_profile.clone();
                    self.sm.state.renew_client_lease(client_id, ttl_ms);
                    prof
                };
                let replicas = match self.alloc_replicas_local(rep_cnt.max(1), &[], &profile) {
                    Ok(r) => r,
                    Err(e) => return DispatchResult::Immediate(Self::err(&e.to_string())),
                };
                let (cid, pid) = self.sm.state.intern_replicas(&replicas);
                let latch = self.sm.state.inflight_latch.acquire_one(fk.clone());
                let (meta, delta) = {
                    let now = now_ms();
                    let dict = self.sm.state.placement.read().unwrap();
                    let bkt = self.sm.state.buckets[bidx].read().unwrap();
                    let Some(old_b) = bkt.blobs.get(&fk).cloned() else {
                        return DispatchResult::Immediate(Self::err(
                            "blob disappeared during ReopenBlob",
                        ));
                    };
                    if old_b.state == BlobState::Open
                        && old_b.owner_client_id != client_id
                        && self.sm.state.is_client_alive(old_b.owner_client_id, now)
                        && !force
                    {
                        return DispatchResult::Immediate(Self::err(&format!(
                            "LEASE_CONFLICT: {}/{} is actively written by client {} (use force_open to take over)",
                            bucket, key, old_b.owner_client_id
                        )));
                    }
                    let ep = self.sm.state.bump_epoch();
                    let idx = old_b.chunks.len() as u32;
                    let mut b = old_b;
                    b.last_epoch = ep;
                    if b.state == BlobState::Open {
                        if let Some(prev) = b.chunks.last_mut() {
                            prev.size = prev_chunk_size as u32;
                        }
                    }
                    b.size = b.chunks.iter().map(|c| c.size as u64).sum();
                    b.state = BlobState::Open;
                    b.owner_client_id = client_id;
                    b.version += 1;
                    b.chunks.push(CompactStripe {
                        chunk_id: cid,
                        placement_id: pid,
                        size: 0,
                    });
                    let slots = dict
                        .replica_sets
                        .get(pid as usize)
                        .map(|v| v.as_slice())
                        .unwrap_or(&[]);
                    // O(1) incremental AppendStripe (is_reopen=true) delta (~50B!)
                    let d = self.sm.state.encode_delta_append_stripe(
                        ep,
                        &fk,
                        idx,
                        prev_chunk_size as u32,
                        cid,
                        slots,
                        true,
                        client_id,
                    );
                    let mat = dict.materialize_blob(&b);
                    (mat, d)
                };
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.blob_meta(&meta);
                let apply_op = LeaderApplyOp::Delta {
                    bidx: Some(bidx),
                    raw: delta.clone(),
                };
                DispatchResult::AsyncCommit {
                    delta,
                    apply_op,
                    latch,
                    ok_resp: enc.into_bytes(),
                }
            }
            x if x == MetaOp::ReplaceLastStripe as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(bucket), Ok(key), Ok(client_id), Ok(rep_cnt), Ok(n_excl)) =
                    (dec.str(), dec.str(), dec.u64(), dec.u32(), dec.u32())
                else {
                    return DispatchResult::Immediate(Self::err("bad ReplaceLastStripe args"));
                };
                let mut exclude_nodes = Vec::with_capacity(n_excl as usize);
                for _ in 0..n_excl {
                    if let Ok(nid) = dec.u32() {
                        exclude_nodes.push(nid);
                    }
                }
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let profile = {
                    let bkt = self.sm.state.buckets[bidx].read().unwrap();
                    let Some(b) = bkt.blobs.get(&fk) else {
                        return DispatchResult::Immediate(Self::err("STALE_LEASE: blob not found"));
                    };
                    if b.state != BlobState::Open || b.owner_client_id != client_id {
                        return DispatchResult::Immediate(Self::err(
                            "STALE_LEASE: client does not own write lease",
                        ));
                    }
                    b.storage_profile.clone()
                };
                let replicas =
                    match self.alloc_replicas_local(rep_cnt.max(1), &exclude_nodes, &profile) {
                        Ok(r) => r,
                        Err(e) => return DispatchResult::Immediate(Self::err(&e.to_string())),
                    };
                let (cid, pid) = self.sm.state.intern_replicas(&replicas);
                let latch = self.sm.state.inflight_latch.acquire_one(fk.clone());
                let (stripe, delta) = {
                    let dict = self.sm.state.placement.read().unwrap();
                    let bkt = self.sm.state.buckets[bidx].read().unwrap();
                    let Some(old_b) = bkt.blobs.get(&fk) else {
                        return DispatchResult::Immediate(Self::err("STALE_LEASE: blob missing"));
                    };
                    if old_b.state != BlobState::Open || old_b.owner_client_id != client_id {
                        return DispatchResult::Immediate(Self::err(
                            "STALE_LEASE: client does not own write lease",
                        ));
                    }
                    let ep = self.sm.state.bump_epoch();
                    let ver = old_b.version;
                    let cs = CompactStripe {
                        chunk_id: cid,
                        placement_id: pid,
                        size: 0,
                    };
                    let idx = old_b.chunks.len().saturating_sub(1) as u32;
                    let off: u64 = old_b.chunks[..idx as usize]
                        .iter()
                        .map(|c| c.size as u64)
                        .sum();
                    let slots = dict
                        .replica_sets
                        .get(pid as usize)
                        .map(|v| v.as_slice())
                        .unwrap_or(&[]);
                    // O(1) incremental ReplaceLastStripe delta (~45B!)
                    let d = self
                        .sm
                        .state
                        .encode_delta_replace_last_stripe(ep, &fk, idx, cid, slots);
                    let mat = dict.materialize_stripe(idx, off, &cs, ver);
                    (mat, d)
                };
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.chunk_stripe(&stripe);
                let apply_op = LeaderApplyOp::Delta {
                    bidx: Some(bidx),
                    raw: delta.clone(),
                };
                DispatchResult::AsyncCommit {
                    delta,
                    apply_op,
                    latch,
                    ok_resp: enc.into_bytes(),
                }
            }
            x if x == MetaOp::UpdateBlobSize as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(bucket), Ok(key), Ok(client_id), Ok(size), Ok(n_stripes)) =
                    (dec.str(), dec.str(), dec.u64(), dec.u64(), dec.u32())
                else {
                    return DispatchResult::Immediate(Self::err("bad UpdateBlobSize args"));
                };
                let mut stripe_sizes = Vec::with_capacity(n_stripes as usize);
                for _ in 0..n_stripes {
                    match dec.u64() {
                        Ok(sz) => stripe_sizes.push(sz),
                        Err(_) => {
                            return DispatchResult::Immediate(Self::err(
                                "bad UpdateBlobSize stripe sizes",
                            ))
                        }
                    }
                }
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let latch = self.sm.state.inflight_latch.acquire_one(fk.clone());
                let stripe_sizes_u32: Vec<u32> = stripe_sizes.iter().map(|&s| s as u32).collect();
                let (delta, apply_op) = {
                    let bkt = self.sm.state.buckets[bidx].read().unwrap();
                    let Some(existing) = bkt.blobs.get(&fk) else {
                        return DispatchResult::Immediate(Self::err("STALE_LEASE: blob not found"));
                    };
                    if existing.state != BlobState::Open || existing.owner_client_id != client_id {
                        return DispatchResult::Immediate(Self::err(
                            "STALE_LEASE: client does not own write lease",
                        ));
                    }
                    let ep = self.sm.state.bump_epoch();
                    // O(1) incremental SealBlob(commit=false) delta (~25B!) + zero-deser LeaderApplyOp
                    let d = self.sm.state.encode_delta_seal_blob(
                        ep,
                        &fk,
                        false,
                        size,
                        &stripe_sizes_u32,
                    );
                    let op = LeaderApplyOp::Seal {
                        fk,
                        bidx,
                        ep,
                        commit: false,
                        size,
                        stripe_sizes: stripe_sizes_u32,
                    };
                    (d, op)
                };
                DispatchResult::AsyncCommit {
                    delta,
                    apply_op,
                    latch,
                    ok_resp: vec![OK],
                }
            }
            x if x == MetaOp::CommitBlob as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(bucket), Ok(key), Ok(client_id), Ok(size), Ok(n_stripes)) =
                    (dec.str(), dec.str(), dec.u64(), dec.u64(), dec.u32())
                else {
                    return DispatchResult::Immediate(Self::err("bad CommitBlob args"));
                };
                let mut stripe_sizes = Vec::with_capacity(n_stripes as usize);
                for _ in 0..n_stripes {
                    match dec.u64() {
                        Ok(sz) => stripe_sizes.push(sz),
                        Err(_) => {
                            return DispatchResult::Immediate(Self::err(
                                "bad CommitBlob stripe sizes",
                            ))
                        }
                    }
                }
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let latch = self.sm.state.inflight_latch.acquire_one(fk.clone());
                let stripe_sizes_u32: Vec<u32> = stripe_sizes.iter().map(|&s| s as u32).collect();
                let (delta, apply_op) = {
                    let bkt = self.sm.state.buckets[bidx].read().unwrap();
                    let Some(existing) = bkt.blobs.get(&fk) else {
                        return DispatchResult::Immediate(Self::err(
                            "STALE_LEASE: blob not found or lease expired",
                        ));
                    };
                    if existing.state != BlobState::Open || existing.owner_client_id != client_id {
                        return DispatchResult::Immediate(Self::err(
                            "STALE_LEASE: client does not own write lease",
                        ));
                    }
                    let ep = self.sm.state.bump_epoch();
                    // O(1) incremental SealBlob(commit=true) delta (~25B!) + zero-deser LeaderApplyOp
                    let d = self.sm.state.encode_delta_seal_blob(
                        ep,
                        &fk,
                        true,
                        size,
                        &stripe_sizes_u32,
                    );
                    let op = LeaderApplyOp::Seal {
                        fk,
                        bidx,
                        ep,
                        commit: true,
                        size,
                        stripe_sizes: stripe_sizes_u32,
                    };
                    (d, op)
                };
                DispatchResult::AsyncCommit {
                    delta,
                    apply_op,
                    latch,
                    ok_resp: vec![OK],
                }
            }
            x if x == MetaOp::GetBlob as u8 => {
                // Zero-allocation Read Hot Path:
                // 1. Borrow `bucket` & `key` directly from RPC frame (`dec.str_ref()`).
                // 2. Format `{bucket}/{key}` on a 256B stack buffer (0 heap allocs for normal keys!).
                // 3. Read `PlacementDict` via lock-free thread-local snapshot (0 MESI cache-line bouncing!).
                // 4. Encode `CompactBlob` directly to wire bytes (0 intermediate `BlobMeta` allocs!).
                let (Ok(bucket), Ok(key)) = (dec.str_ref(), dec.str_ref()) else {
                    return DispatchResult::Immediate(Self::err("bad GetBlob args"));
                };
                let mut stack_buf = [0u8; 256];
                let need = bucket.len() + 1 + key.len();
                let owned_fk;
                let fk: &str = if need <= stack_buf.len() {
                    stack_buf[..bucket.len()].copy_from_slice(bucket.as_bytes());
                    stack_buf[bucket.len()] = b'/';
                    stack_buf[bucket.len() + 1..need].copy_from_slice(key.as_bytes());
                    unsafe { std::str::from_utf8_unchecked(&stack_buf[..need]) }
                } else {
                    owned_fk = BlobMeta::full_key(bucket, key);
                    &owned_fk
                };
                let bidx = fsm_bucket_idx(fk);
                let bkt = self.sm.state.buckets[bidx].read().unwrap();
                match bkt.blobs.get(fk) {
                    Some(b) => {
                        let resp = self.sm.state.with_placement_dict(|dict| {
                            let mut enc = Encoder::new();
                            enc.u8(OK);
                            dict.encode_compact_blob_direct(&mut enc, b);
                            enc.into_bytes()
                        });
                        DispatchResult::Immediate(resp)
                    }
                    None => {
                        let check_lsm = !bkt.tombstones.contains(fk)
                            && self.sm.state.has_cold_sst_entries.load(Ordering::Acquire);
                        drop(bkt);
                        if check_lsm {
                            if let Some(b) = self.sm.state.lsm_get_blob(fk) {
                                let resp = self.sm.state.with_placement_dict(|dict| {
                                    let mut enc = Encoder::new();
                                    enc.u8(OK);
                                    dict.encode_compact_blob_direct(&mut enc, &b);
                                    enc.into_bytes()
                                });
                                return DispatchResult::Immediate(resp);
                            }
                        }
                        DispatchResult::Immediate(Self::err("blob not found"))
                    }
                }
            }
            x if x == MetaOp::ListPrefix as u8 => {
                let (Ok(bucket), Ok(prefix), Ok(limit)) = (dec.str(), dec.str(), dec.u32()) else {
                    return DispatchResult::Immediate(Self::err("bad ListPrefix args"));
                };
                let full_prefix = BlobMeta::full_key(&bucket, &prefix);
                let lim = limit as usize;
                let has_cold = self.sm.state.has_cold_sst_entries.load(Ordering::Acquire);
                let dict = self.sm.state.placement.read().unwrap();
                let mut matched = Vec::with_capacity(lim.min(256));
                if !has_cold {
                    let mut candidates: Vec<(String, usize)> = Vec::with_capacity(lim * 4);
                    for (bidx, bkt_lock) in self.sm.state.buckets.iter().enumerate() {
                        let bkt = bkt_lock.read().unwrap();
                        let mut count = 0usize;
                        for k in bkt.blobs.range(full_prefix.clone()..).map(|(k, _)| k) {
                            if !k.starts_with(&full_prefix) {
                                break;
                            }
                            candidates.push((k.clone(), bidx));
                            count += 1;
                            if count >= lim {
                                break;
                            }
                        }
                    }
                    candidates.sort_by(|a, b| a.0.cmp(&b.0));
                    if candidates.len() > lim {
                        candidates.truncate(lim);
                    }
                    for (fk, bidx) in candidates {
                        let bkt = self.sm.state.buckets[bidx].read().unwrap();
                        if let Some(v) = bkt.blobs.get(&fk) {
                            matched.push(dict.materialize_blob(v));
                        }
                    }
                } else {
                    // Merge active MemTable + tombstones with LSM SSTable range scan.
                    let mut merged: BTreeMap<String, Option<CompactBlob>> = BTreeMap::new();
                    if let Some(ref store) = self.sm.state.backing_store {
                        let ep = self.sm.state.epoch.load(Ordering::Relaxed);
                        if let Ok(sst_items) =
                            self.sm.state.lsm.scan_prefix(store, &full_prefix, "", lim * 2)
                        {
                            for (k, v) in sst_items {
                                match v {
                                    LsmValue::Put(raw) => {
                                        if let Ok(cb) = MetaState::decode_compact_blob_entry(&raw, ep)
                                        {
                                            merged.insert(k, Some(cb));
                                        }
                                    }
                                    LsmValue::Tombstone => {
                                        merged.insert(k, None);
                                    }
                                }
                            }
                        }
                    }
                    for bkt_lock in &self.sm.state.buckets {
                        let bkt = bkt_lock.read().unwrap();
                        for (k, v) in bkt.blobs.range(full_prefix.clone()..) {
                            if !k.starts_with(&full_prefix) {
                                break;
                            }
                            merged.insert(k.clone(), Some(v.clone()));
                        }
                        for tk in &bkt.tombstones {
                            if tk.starts_with(&full_prefix) {
                                merged.insert(tk.clone(), None);
                            }
                        }
                    }
                    for (_, opt_b) in merged {
                        if let Some(cb) = opt_b {
                            matched.push(dict.materialize_blob(&cb));
                            if matched.len() >= lim {
                                break;
                            }
                        }
                    }
                }
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.u32(matched.len() as u32);
                for b in matched {
                    enc.blob_meta(&b);
                }
                DispatchResult::Immediate(enc.into_bytes())
            }
            x if x == MetaOp::DeleteBlob as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(bucket), Ok(key)) = (dec.str(), dec.str()) else {
                    return DispatchResult::Immediate(Self::err("bad DeleteBlob args"));
                };
                let skip_trash = dec.bool().unwrap_or(false);
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let latch = self.sm.state.inflight_latch.acquire_one(fk.clone());
                let trash_ttl_ms = if skip_trash {
                    0
                } else {
                    self.cached_view
                        .read()
                        .unwrap()
                        .as_ref()
                        .map(|cp| cp.view.trash_ttl_ms)
                        .unwrap_or(0)
                };
                let delta = {
                    let bkt = self.sm.state.buckets[bidx].read().unwrap();
                    if let Some(existing) = bkt.blobs.get(&fk) {
                        let ep = self.sm.state.bump_epoch();
                        let deleted_at = now_ms();
                        let expire_at = deleted_at.saturating_add(trash_ttl_ms);
                        let trash_id = existing.blob_id;
                        Some(self.sm.state.encode_delta_delete(
                            ep, &fk, trash_id, deleted_at, expire_at,
                        ))
                    } else {
                        None
                    }
                };
                match delta {
                    Some(d) => {
                        let apply_op = LeaderApplyOp::Delta {
                            bidx: Some(bidx),
                            raw: d.clone(),
                        };
                        DispatchResult::AsyncCommit {
                            delta: d,
                            apply_op,
                            latch,
                            ok_resp: vec![OK],
                        }
                    }
                    None => DispatchResult::Immediate(Self::err("blob not found")),
                }
            }
            x if x == MetaOp::ListTrash as u8 => {
                let (Ok(bucket), Ok(prefix), Ok(limit)) = (dec.str(), dec.str(), dec.u32()) else {
                    return DispatchResult::Immediate(Self::err("bad ListTrash args"));
                };
                let lim = (limit as usize).min(2000).max(1);
                let mut out: Vec<TrashBlobInfo> = Vec::new();
                for bkt_lock in &self.sm.state.buckets {
                    let bkt = bkt_lock.read().unwrap();
                    for tr in bkt.trash.values() {
                        if (!bucket.is_empty() && tr.blob.bucket != bucket)
                            || (!prefix.is_empty() && !tr.blob.key.starts_with(&prefix))
                        {
                            continue;
                        }
                        out.push(TrashBlobInfo {
                            trash_id: tr.trash_id,
                            bucket: tr.blob.bucket.clone(),
                            key: tr.blob.key.clone(),
                            size: tr.blob.size,
                            deleted_at_ms: tr.deleted_at_ms,
                            expire_at_ms: tr.expire_at_ms,
                            storage_profile: tr.blob.storage_profile.clone(),
                            num_chunks: tr.blob.chunks.len() as u32,
                        });
                    }
                }
                out.sort_by(|a, b| b.deleted_at_ms.cmp(&a.deleted_at_ms));
                out.truncate(lim);
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.u32(out.len() as u32);
                for t in &out {
                    enc.trash_blob_info(t);
                }
                DispatchResult::Immediate(enc.into_bytes())
            }
            x if x == MetaOp::RestoreTrash as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(bucket), Ok(key), Ok(req_trash_id), Ok(overwrite)) =
                    (dec.str(), dec.str(), dec.u64(), dec.bool())
                else {
                    return DispatchResult::Immediate(Self::err("bad RestoreTrash args"));
                };
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let latch = self.sm.state.inflight_latch.acquire_one(fk.clone());
                let res = {
                    let found_restored = {
                        let bkt = self.sm.state.buckets[bidx].read().unwrap();
                        if bkt.blobs.contains_key(&fk) && !overwrite {
                            Err(format!("ALREADY_EXISTS: active blob {}/{} exists (use overwrite=true)", bucket, key))
                        } else {
                            let found = if req_trash_id != 0 {
                                bkt.trash.get(&req_trash_id).filter(|tr| {
                                    tr.blob.bucket == bucket && tr.blob.key == key
                                })
                            } else {
                                // O(1) lookup via `trash_by_key` secondary index (fallback to linear scan
                                // only if an older same-key entry remains after the latest was restored/purged).
                                bkt.trash_by_key
                                    .get(&fk)
                                    .and_then(|tid| bkt.trash.get(tid))
                                    .or_else(|| {
                                        bkt.trash
                                            .values()
                                            .filter(|tr| tr.blob.bucket == bucket && tr.blob.key == key)
                                            .max_by_key(|tr| (tr.deleted_at_ms, tr.trash_id))
                                    })
                            };
                            match found {
                                Some(tr) => Ok((tr.trash_id, tr.blob.clone())),
                                None => Err("trash entry not found (may have expired and been GC'd)".into()),
                            }
                        }
                    };
                    match found_restored {
                        Ok((tid, mut restored)) => {
                            let ep = self.sm.state.bump_epoch();
                            restored.state = BlobState::Committed;
                            restored.version += 1;
                            restored.last_epoch = ep;
                            let mat = self.sm.state.with_placement_dict(|d| {
                                d.materialize_blob(&restored)
                            });
                            let delta = self.sm.state.encode_delta_restore_trash(
                                ep, &fk, tid, overwrite,
                            );
                            Ok((delta, mat))
                        }
                        Err(e) => Err(e),
                    }
                };
                match res {
                    Ok((d, mat)) => {
                        let mut enc = Encoder::new();
                        enc.u8(OK);
                        enc.blob_meta(&mat);
                        let apply_op = LeaderApplyOp::Delta {
                            bidx: Some(bidx),
                            raw: d.clone(),
                        };
                        DispatchResult::AsyncCommit {
                            delta: d,
                            apply_op,
                            latch,
                            ok_resp: enc.into_bytes(),
                        }
                    }
                    Err(msg) => DispatchResult::Immediate(Self::err(&msg)),
                }
            }
            x if x == MetaOp::ScanGcTasks as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(now), Ok(limit)) = (dec.u64(), dec.u32()) else {
                    return DispatchResult::Immediate(Self::err("bad ScanGcTasks args"));
                };
                let lim = (limit as usize).min(8192).max(1);
                let mut tasks: Vec<GcTask> = Vec::new();
                let dict = self.sm.state.placement.read().unwrap();
                'outer: for bkt_lock in &self.sm.state.buckets {
                    let bkt = bkt_lock.read().unwrap();
                    for tr in bkt.trash.values() {
                        if tr.expire_at_ms > now {
                            continue;
                        }
                        let mat = dict.materialize_blob(&tr.blob);
                        let mut replicas = Vec::new();
                        for st in mat.chunks {
                            replicas.extend(st.replicas);
                        }
                        tasks.push(GcTask {
                            trash_id: tr.trash_id,
                            meta_shard_id: self.shard_id,
                            bucket: tr.blob.bucket.clone(),
                            key: tr.blob.key.clone(),
                            expire_at_ms: tr.expire_at_ms,
                            replicas,
                        });
                        if tasks.len() >= lim {
                            break 'outer;
                        }
                    }
                }
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.u32(tasks.len() as u32);
                for g in &tasks {
                    enc.gc_task(g);
                }
                DispatchResult::Immediate(enc.into_bytes())
            }
            x if x == MetaOp::AckGcDone as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(bucket), Ok(key), Ok(trash_id)) = (dec.str(), dec.str(), dec.u64()) else {
                    return DispatchResult::Immediate(Self::err("bad AckGcDone args"));
                };
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let latch = self.sm.state.inflight_latch.acquire_one(fk.clone());
                let exists = self.sm.state.buckets[bidx]
                    .read()
                    .unwrap()
                    .trash
                    .contains_key(&trash_id);
                if !exists {
                    return DispatchResult::Immediate(vec![OK]);
                }
                let ep = self.sm.state.bump_epoch();
                let d = self.sm.state.encode_delta_purge_trash(ep, &fk, trash_id);
                let apply_op = LeaderApplyOp::Delta {
                    bidx: Some(bidx),
                    raw: d.clone(),
                };
                DispatchResult::AsyncCommit {
                    delta: d,
                    apply_op,
                    latch,
                    ok_resp: vec![OK],
                }
            }
            x if x == MetaOp::BatchAckGcDone as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let Ok(n) = dec.u32() else {
                    return DispatchResult::Immediate(Self::err("bad BatchAckGcDone args"));
                };
                let mut items: Vec<(String, u64)> = Vec::with_capacity((n as usize).min(512));
                for _ in 0..n {
                    let (Ok(bucket), Ok(key), Ok(trash_id)) = (dec.str(), dec.str(), dec.u64()) else {
                        return DispatchResult::Immediate(Self::err("bad BatchAckGcDone item"));
                    };
                    let fk = BlobMeta::full_key(&bucket, &key);
                    let bidx = fsm_bucket_idx(&fk);
                    if self.sm.state.buckets[bidx]
                        .read()
                        .unwrap()
                        .trash
                        .contains_key(&trash_id)
                    {
                        items.push((fk, trash_id));
                    }
                }
                if items.is_empty() {
                    return DispatchResult::Immediate(vec![OK]);
                }
                let ep = self.sm.state.bump_epoch();
                let d = self.sm.state.encode_delta_purge_trash_batch(ep, &items);
                let latch = KeyLatchGuard {
                    latch: Arc::clone(&self.sm.state.inflight_latch),
                    first: None,
                    second: None,
                };
                let apply_op = LeaderApplyOp::Delta {
                    bidx: None,
                    raw: d.clone(),
                };
                DispatchResult::AsyncCommit {
                    delta: d,
                    apply_op,
                    latch,
                    ok_resp: vec![OK],
                }
            }
            x if x == MetaOp::ScanExpiredOpenBlobs as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(now), Ok(limit)) = (dec.u64(), dec.u32()) else {
                    return DispatchResult::Immediate(Self::err("bad ScanExpiredOpenBlobs args"));
                };
                let lim = (limit as usize).min(500).max(1);
                let mut expired: Vec<BlobMeta> = Vec::new();
                let dict = self.sm.state.placement.read().unwrap();
                'outer_open: for bkt_lock in &self.sm.state.buckets {
                    let bkt = bkt_lock.read().unwrap();
                    for cb in bkt.blobs.values() {
                        if cb.state == BlobState::Open
                            && !self.sm.state.is_client_alive(cb.owner_client_id, now)
                        {
                            expired.push(dict.materialize_blob(cb));
                            if expired.len() >= lim {
                                break 'outer_open;
                            }
                        }
                    }
                }
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.u32(expired.len() as u32);
                for b in &expired {
                    enc.blob_meta(b);
                }
                DispatchResult::Immediate(enc.into_bytes())
            }
            x if x == MetaOp::RecoverExpiredBlob as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(bucket), Ok(key), Ok(expected_version), Ok(size), Ok(n_stripes)) =
                    (dec.str(), dec.str(), dec.u64(), dec.u64(), dec.u32())
                else {
                    return DispatchResult::Immediate(Self::err("bad RecoverExpiredBlob args"));
                };
                let mut stripe_sizes_u32 = Vec::with_capacity(n_stripes as usize);
                for _ in 0..n_stripes {
                    match dec.u64() {
                        Ok(sz) => stripe_sizes_u32.push(sz as u32),
                        Err(_) => {
                            return DispatchResult::Immediate(Self::err(
                                "bad RecoverExpiredBlob stripe sizes",
                            ))
                        }
                    }
                }
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let latch = self.sm.state.inflight_latch.acquire_one(fk.clone());
                let now = now_ms();
                let (delta, apply_op) = {
                    let bkt = self.sm.state.buckets[bidx].read().unwrap();
                    let Some(existing) = bkt.blobs.get(&fk) else {
                        return DispatchResult::Immediate(Self::err("blob not found"));
                    };
                    if existing.state != BlobState::Open {
                        return DispatchResult::Immediate(vec![OK]); // Already sealed/committed
                    }
                    if existing.version != expected_version {
                        return DispatchResult::Immediate(Self::err(
                            "VERSION_MISMATCH: blob was reopened or modified concurrently",
                        ));
                    }
                    if self.sm.state.is_client_alive(existing.owner_client_id, now) {
                        return DispatchResult::Immediate(Self::err(
                            "LEASE_STILL_ALIVE: writer renewed lease before recovery",
                        ));
                    }
                    let ep = self.sm.state.bump_epoch();
                    let d = self.sm.state.encode_delta_seal_blob(
                        ep,
                        &fk,
                        true,
                        size,
                        &stripe_sizes_u32,
                    );
                    let op = LeaderApplyOp::Seal {
                        fk,
                        bidx,
                        ep,
                        commit: true,
                        size,
                        stripe_sizes: stripe_sizes_u32,
                    };
                    (d, op)
                };
                DispatchResult::AsyncCommit {
                    delta,
                    apply_op,
                    latch,
                    ok_resp: vec![OK],
                }
            }
            x if x == MetaOp::RenameBlob as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(bucket), Ok(src_key), Ok(dst_key), Ok(overwrite)) =
                    (dec.str(), dec.str(), dec.str(), dec.bool())
                else {
                    return DispatchResult::Immediate(Self::err("bad RenameBlob args"));
                };
                let src_fk = BlobMeta::full_key(&bucket, &src_key);
                let dst_fk = BlobMeta::full_key(&bucket, &dst_key);
                let latch = self.sm.state.inflight_latch.acquire_two(src_fk, dst_fk);
                if let Err(e) =
                    self.sm
                        .state
                        .validate_rename(&bucket, &src_key, &dst_key, overwrite)
                {
                    return DispatchResult::Immediate(Self::err(&e.to_string()));
                }
                let ep = self.sm.state.bump_epoch();
                let delta = self
                    .sm
                    .state
                    .encode_delta_rename(ep, &bucket, &src_key, &dst_key, overwrite);
                let apply_op = LeaderApplyOp::Delta {
                    bidx: None, // Cross-key op: drains workers with on-demand barrier
                    raw: delta.clone(),
                };
                DispatchResult::AsyncCommit {
                    delta,
                    apply_op,
                    latch,
                    ok_resp: vec![OK],
                }
            }
            x if x == MetaOp::GetMetrics as u8 => {
                let mut active_blobs = 0u64;
                let mut open_blobs = 0u64;
                let mut trash_blobs = 0u64;
                for bkt_lock in &self.sm.state.buckets {
                    let bkt = bkt_lock.read().unwrap();
                    active_blobs += bkt.blobs.len() as u64;
                    trash_blobs += bkt.trash.len() as u64;
                    for b in bkt.blobs.values() {
                        if b.state == BlobState::Open {
                            open_blobs += 1;
                        }
                    }
                }
                let m = MetaShardMetrics {
                    shard_id: self.shard_id,
                    is_leader: self.raft.is_leader(),
                    epoch: self.sm.state.epoch.load(Ordering::Relaxed),
                    active_blobs,
                    open_blobs,
                    trash_blobs,
                    read_ops: self.metrics.read_ops.load(Ordering::Relaxed),
                    write_ops: self.metrics.write_ops.load(Ordering::Relaxed),
                    list_ops: self.metrics.list_ops.load(Ordering::Relaxed),
                    delete_ops: self.metrics.delete_ops.load(Ordering::Relaxed),
                    err_ops: self.metrics.err_ops.load(Ordering::Relaxed),
                    raft_commit_batches: self.metrics.raft_commit_batches.load(Ordering::Relaxed),
                    raft_commit_us_sum: self.metrics.raft_commit_us_sum.load(Ordering::Relaxed),
                    create_ops: self.metrics.create_ops.load(Ordering::Relaxed),
                    create_us_sum: self.metrics.create_us_sum.load(Ordering::Relaxed),
                    commit_ops: self.metrics.commit_ops.load(Ordering::Relaxed),
                    commit_us_sum: self.metrics.commit_us_sum.load(Ordering::Relaxed),
                    get_ops: self.metrics.get_ops.load(Ordering::Relaxed),
                    get_us_sum: self.metrics.get_us_sum.load(Ordering::Relaxed),
                    del_ops: self.metrics.del_ops.load(Ordering::Relaxed),
                    del_us_sum: self.metrics.del_us_sum.load(Ordering::Relaxed),
                    rename_ops: self.metrics.rename_ops.load(Ordering::Relaxed),
                    rename_us_sum: self.metrics.rename_us_sum.load(Ordering::Relaxed),
                    restore_ops: self.metrics.restore_ops.load(Ordering::Relaxed),
                    restore_us_sum: self.metrics.restore_us_sum.load(Ordering::Relaxed),
                    list_lat_ops: self.metrics.list_lat_ops.load(Ordering::Relaxed),
                    list_us_sum: self.metrics.list_us_sum.load(Ordering::Relaxed),
                };
                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.meta_metrics(&m);
                DispatchResult::Immediate(enc.into_bytes())
            }
            x if x == MetaOp::ReportBadChunk as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(bucket), Ok(key), Ok(chunk_idx), Ok(node_id), Ok(disk_id)) =
                    (dec.str(), dec.str(), dec.u32(), dec.u32(), dec.u32())
                else {
                    return DispatchResult::Immediate(Self::err("bad ReportBadChunk args"));
                };
                let fk = BlobMeta::full_key(&bucket, &key);
                self.sm
                    .state
                    .reported_bad
                    .write()
                    .unwrap()
                    .insert((fk, chunk_idx, node_id, disk_id));
                DispatchResult::Immediate(vec![OK])
            }
            x if x == MetaOp::ScanRepairTasks as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let Ok(n_dead) = dec.u32() else {
                    return DispatchResult::Immediate(Self::err("bad ScanRepairTasks args"));
                };
                let mut dead_disks = HashSet::new();
                for _ in 0..n_dead {
                    if let (Ok(nid), Ok(did)) = (dec.u32(), dec.u32()) {
                        dead_disks.insert((nid, did));
                    }
                }
                // Snapshot `reported_bad` as a standalone leaf lock BEFORE acquiring `placement` / `buckets`
                // so lock ordering can NEVER invert with `DeleteBlob` / `PatchReplica`.
                let reported_bad: HashSet<(String, u32, NodeId, DiskId)> =
                    self.sm.state.reported_bad.read().unwrap().clone();
                let dict = self.sm.state.placement.read().unwrap();
                let mut affected_keys: HashSet<String> = HashSet::new();
                for bkt_lock in &self.sm.state.buckets {
                    let bkt = bkt_lock.read().unwrap();
                    for &(nid, did) in &dead_disks {
                        let slot = DiskSlot {
                            node_id: nid,
                            disk_id: did as u16,
                        };
                        if let Some(ids) = bkt.disk_index.get(&slot) {
                            for id in ids {
                                if let Some(k) = bkt.id_to_key.get(id) {
                                    affected_keys.insert(k.clone());
                                }
                            }
                        }
                    }
                }
                for (fk, _, _, _) in reported_bad.iter() {
                    affected_keys.insert(fk.clone());
                }

                let mut tasks = Vec::new();
                for fk in affected_keys {
                    let bidx = fsm_bucket_idx(&fk);
                    let bkt = self.sm.state.buckets[bidx].read().unwrap();
                    let Some(cb) = bkt.blobs.get(&fk) else {
                        continue;
                    };
                    if cb.state != BlobState::Committed {
                        continue;
                    }
                    let blob = dict.materialize_blob(cb);
                    for stripe in &blob.chunks {
                        let mut bad_reps = Vec::new();
                        let mut healthy_reps = Vec::new();
                        for r in &stripe.replicas {
                            let is_bad = dead_disks.contains(&(r.node_id, r.disk_id))
                                || reported_bad.contains(&(
                                    fk.clone(),
                                    stripe.chunk_index,
                                    r.node_id,
                                    r.disk_id,
                                ));
                            if is_bad {
                                bad_reps.push(r.clone());
                            } else {
                                healthy_reps.push(r.clone());
                            }
                        }
                        if bad_reps.is_empty() || healthy_reps.is_empty() {
                            continue;
                        }
                        let priority = if healthy_reps.len() <= 1 {
                            RepairPriority::P0Critical
                        } else {
                            RepairPriority::P1Normal
                        };
                        for bad in bad_reps {
                            let tid = self.next_task_id.fetch_add(1, Ordering::Relaxed);
                            tasks.push(RepairTask {
                                task_id: tid,
                                meta_shard_id: self.shard_id,
                                meta_leader_addr: self.listen_addr.clone(),
                                bucket: blob.bucket.clone(),
                                key: blob.key.clone(),
                                chunk_index: stripe.chunk_index,
                                storage_profile: blob.storage_profile.clone(),
                                priority,
                                bad_replica: bad,
                                healthy_sources: healthy_reps.clone(),
                            });
                        }
                    }
                }

                let mut enc = Encoder::new();
                enc.u8(OK);
                enc.u32(tasks.len() as u32);
                for t in tasks {
                    enc.repair_task(&t);
                }
                DispatchResult::Immediate(enc.into_bytes())
            }
            x if x == MetaOp::ApplyRepairDone as u8 => {
                if let Err(e) = self.require_leader() {
                    return DispatchResult::Immediate(e);
                }
                let (Ok(bucket), Ok(key), Ok(chunk_idx), Ok(old_nid), Ok(old_did), Ok(new_rep)) = (
                    dec.str(),
                    dec.str(),
                    dec.u32(),
                    dec.u32(),
                    dec.u32(),
                    dec.replica(),
                ) else {
                    return DispatchResult::Immediate(Self::err("bad ApplyRepairDone args"));
                };
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let latch = self.sm.state.inflight_latch.acquire_one(fk.clone());
                let delta = {
                    let old_slot = DiskSlot {
                        node_id: old_nid,
                        disk_id: old_did as u16,
                    };
                    let existing_pid = self.sm.state.buckets[bidx]
                        .read()
                        .unwrap()
                        .blobs
                        .get(&fk)
                        .and_then(|b| b.chunks.get(chunk_idx as usize))
                        .map(|c| c.placement_id);

                    let has_old_slot = existing_pid
                        .and_then(|pid| {
                            self.sm
                                .state
                                .placement
                                .read()
                                .unwrap()
                                .replica_sets
                                .get(pid as usize)
                                .map(|slots| slots.contains(&old_slot))
                        })
                        .unwrap_or(false);

                    if has_old_slot {
                        let ep = self.sm.state.bump_epoch();
                        // O(1) incremental PatchReplica delta (~55B even on 10TB blobs!)
                        Some(self.sm.state.encode_delta_patch_replica(
                            ep,
                            &fk,
                            chunk_idx,
                            old_nid,
                            old_did,
                            new_rep.node_id,
                            new_rep.disk_id,
                            new_rep.chunk_id,
                            &new_rep.data_addr,
                        ))
                    } else {
                        None
                    }
                };
                match delta {
                    Some(d) => {
                        let apply_op = LeaderApplyOp::Delta {
                            bidx: Some(bidx),
                            raw: d.clone(),
                        };
                        DispatchResult::AsyncCommit {
                            delta: d,
                            apply_op,
                            latch,
                            ok_resp: vec![OK],
                        }
                    }
                    None => DispatchResult::Immediate(Self::err(
                        "old replica not found during ApplyRepairDone",
                    )),
                }
            }
            _ => DispatchResult::Immediate(Self::err("unknown MetaOp")),
        }
    }

    fn err(msg: &str) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(ERR);
        enc.str(msg);
        enc.into_bytes()
    }
}
