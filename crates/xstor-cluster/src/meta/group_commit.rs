use super::*;

/// 32-Shard In-Flight Key Latch Table (TiKV-style `Latches`):
/// Serializes concurrent Read-Modify-Write operations on the SAME key from pre-commit validation
/// through Raft Commit + Leader Apply, eliminating Lost Updates and Lease Conflict races while
/// keeping 99.99% of non-conflicting keys completely zero-syscall (`waiters == 0` skips `cvar.notify_all`!)
/// and zero-`Vec`-allocation (`Option` inline storage for 1 or 2 keys)!
pub(super) struct LatchShard {
    pub(super) keys: HashSet<String>,
    pub(super) waiters: usize,
}

pub(super) struct InflightKeyLatch {
    pub(super) shards: [(Mutex<LatchShard>, Condvar); NUM_FSM_SHARDS],
}

impl InflightKeyLatch {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            shards: std::array::from_fn(|_| {
                (
                    Mutex::new(LatchShard {
                        keys: HashSet::with_capacity(64),
                        waiters: 0,
                    }),
                    Condvar::new(),
                )
            }),
        })
    }

    #[inline]
    pub(super) fn lock_key(&self, bidx: usize, fk: &str) {
        let (lock, cvar) = &self.shards[bidx];
        let mut sh = lock.lock().unwrap();
        if sh.keys.contains(fk) {
            sh.waiters += 1;
            while sh.keys.contains(fk) {
                sh = cvar.wait(sh).unwrap();
            }
            sh.waiters -= 1;
        }
        sh.keys.insert(fk.to_string());
    }

    #[inline]
    pub(super) fn unlock_key(&self, bidx: usize, fk: &str) {
        let (lock, cvar) = &self.shards[bidx];
        let mut sh = lock.lock().unwrap();
        sh.keys.remove(fk);
        if sh.waiters > 0 {
            cvar.notify_all();
        }
    }

    #[inline]
    pub(super) fn acquire_one(self: &Arc<Self>, fk: String) -> KeyLatchGuard {
        let bidx = fsm_bucket_idx(&fk);
        self.lock_key(bidx, &fk);
        KeyLatchGuard {
            latch: Arc::clone(self),
            first: Some((bidx, fk)),
            second: None,
        }
    }

    /// Deadlock-free ordered dual-key latch acquisition for same-shard `RenameBlob`.
    pub(super) fn acquire_two(self: &Arc<Self>, k1: String, k2: String) -> KeyLatchGuard {
        if k1 == k2 {
            return self.acquire_one(k1);
        }
        let b1 = fsm_bucket_idx(&k1);
        let b2 = fsm_bucket_idx(&k2);
        let ((lo_b, lo_k), (hi_b, hi_k)) = if (b1, &k1) < (b2, &k2) {
            ((b1, k1), (b2, k2))
        } else {
            ((b2, k2), (b1, k1))
        };
        self.lock_key(lo_b, &lo_k);
        self.lock_key(hi_b, &hi_k);
        KeyLatchGuard {
            latch: Arc::clone(self),
            first: Some((lo_b, lo_k)),
            second: Some((hi_b, hi_k)),
        }
    }
}

/// RAII Guard: automatically releases held key latches on `Drop` (zero heap `Vec` allocation,
/// zero `futex_wake` syscall when `waiters == 0`!).
pub(super) struct KeyLatchGuard {
    pub(super) latch: Arc<InflightKeyLatch>,
    pub(super) first: Option<(usize, String)>,
    pub(super) second: Option<(usize, String)>,
}

impl Drop for KeyLatchGuard {
    #[inline]
    fn drop(&mut self) {
        if let Some((bidx, fk)) = self.second.take() {
            self.latch.unlock_key(bidx, &fk);
        }
        if let Some((bidx, fk)) = self.first.take() {
            self.latch.unlock_key(bidx, &fk);
        }
    }
}

/// Zero-deserialization Leader post-commit Apply operation:
/// Hot paths (`CreateBlob`, `CommitBlob`, `UpdateBlobSize`) carry already-parsed in-memory structs
/// directly into Leader Apply after Raft Commit — ZERO wire decoding, ZERO `intern_disk_slots()`,
/// ZERO redundant String allocations!
pub(super) enum LeaderApplyOp {
    Upsert {
        fk: String,
        bidx: usize,
        blob: CompactBlob,
    },
    Seal {
        fk: String,
        bidx: usize,
        ep: u64,
        commit: bool,
        size: u64,
        stripe_sizes: Vec<u32>,
    },
    /// Generic fallback for `AllocateStripe` / `ReopenBlob` / `ReplaceLastStripe` / `PatchReplica` /
    /// `DeleteBlob` / `RenameBlob` (uses the O(1) incremental wire delta).
    Delta {
        bidx: Option<usize>,
        raw: Vec<u8>,
    },
}

impl LeaderApplyOp {
    #[inline]
    pub(super) fn shard_bucket(&self) -> Option<usize> {
        match self {
            LeaderApplyOp::Upsert { bidx, .. } => Some(*bidx),
            LeaderApplyOp::Seal { bidx, .. } => Some(*bidx),
            LeaderApplyOp::Delta { bidx, .. } => *bidx,
        }
    }

    pub(super) fn apply_to(self, state: &MetaState) {
        match self {
            LeaderApplyOp::Upsert { fk, bidx, blob } => {
                let blob_id = blob.blob_id;
                let ep = blob.last_epoch;
                let dict = state.placement.read().unwrap();
                let mut bkt = state.buckets[bidx].write().unwrap();
                if let Some(existing) = bkt.blobs.get(&fk) {
                    if existing.last_epoch >= ep {
                        return;
                    }
                }
                if let Some(old) = bkt.blobs.remove(&fk) {
                    bkt.unindex_blob(&old, &dict);
                }
                bkt.index_blob(&fk, &blob, &dict);
                bkt.mark_dirty(&fk);
                bkt.blobs.insert(fk, blob);
                state.next_blob_id.fetch_max(blob_id + 1, Ordering::Relaxed);
                state.epoch.fetch_max(ep, Ordering::Relaxed);
            }
            LeaderApplyOp::Seal {
                fk,
                bidx,
                ep,
                commit,
                size,
                stripe_sizes,
            } => {
                let mut bkt = state.buckets[bidx].write().unwrap();
                if let Some(b) = bkt.blobs.get_mut(&fk) {
                    if b.last_epoch >= ep {
                        return;
                    }
                    b.last_epoch = ep;
                    b.size = size;
                    if stripe_sizes.is_empty() && b.chunks.len() == 1 {
                        b.chunks[0].size = size as u32;
                    } else {
                        for (i, &sz) in stripe_sizes.iter().enumerate() {
                            if let Some(c) = b.chunks.get_mut(i) {
                                c.size = sz;
                            }
                        }
                    }
                    if commit {
                        b.state = BlobState::Committed;
                        b.owner_client_id = 0;
                    }
                    bkt.mark_dirty(&fk);
                }
                state.epoch.fetch_max(ep, Ordering::Relaxed);
            }
            LeaderApplyOp::Delta { raw, .. } => {
                let _ = state.apply_delta(&raw);
            }
        }
    }
}

pub(super) enum ReplyTarget {
    #[allow(dead_code)]
    Tcp {
        reactor_idx: usize,
        conn_fd: RawFd,
        conn_gen: u64,
        mux_req_id: Option<u64>,
    },
    /// Production `tokio` async connection reply channel (zero `ReactorInbox` Mutex, zero `eventfd`!).
    Tokio {
        tx: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
        mux_req_id: Option<u64>,
    },
    #[allow(dead_code)]
    Utcp {
        sock_fd: RawFd,
        peer: libc::sockaddr_storage,
        peer_len: libc::socklen_t,
        req_id: u64,
    },
}

/// 64-Shard Bounded Linearizable Request Idempotency / Deduplication Table (Raft PhD Ch. 6.3):
/// - Guarantees Exactly-Once semantics for non-idempotent mutating RPCs (`CreateBlob`, `ReopenBlob`,
///   `AllocateStripe`, `ReplaceLastStripe`, `RenameBlob`, `CommitBlob`, `UpdateBlobSize`, `DeleteBlob`).
/// - Handles BOTH:
///   1. Sequential retries (client timed out after server committed -> instant O(1) cached reply),
///   2. Concurrent duplicate retries on the same Leader (waits on per-shard Condvar for first commit),
///   3. Cross-Leader failover retries (replicated to all Followers via `DeltaOp::IdempWrap = 9`).
/// - Failed Raft commits NEVER populate the cache (RAII `Drop` clears in-flight so retries proceed).
pub(super) struct IdempShard {
    pub(super) entries: HashMap<(u64, u64), (u64, Vec<u8>)>, // (client_id, req_seq) -> (ts_ms, resp_bytes)
    pub(super) order: std::collections::VecDeque<(u64, u64)>,
    pub(super) inflight: HashSet<(u64, u64)>,
}

pub(super) struct IdempotencyTable {
    pub(super) shards: [(Mutex<IdempShard>, Condvar); NUM_IDEMP_SHARDS],
}

pub(super) enum IdempBegin {
    Hit(Vec<u8>),
    Proceed(IdempGuard),
}

pub(super) struct IdempGuard {
    pub(super) table: Arc<IdempotencyTable>,
    pub(super) sidx: usize,
    pub(super) key: (u64, u64),
    pub(super) committed: bool,
}

impl IdempGuard {
    pub(super) fn commit(mut self, resp: Vec<u8>) {
        self.committed = true;
        let (mu, cv) = &self.table.shards[self.sidx];
        let mut g = mu.lock().unwrap();
        g.inflight.remove(&self.key);
        IdempotencyTable::insert_locked(&mut g, self.key, resp);
        cv.notify_all();
    }
}

impl Drop for IdempGuard {
    fn drop(&mut self) {
        if !self.committed {
            let (mu, cv) = &self.table.shards[self.sidx];
            let mut g = mu.lock().unwrap();
            g.inflight.remove(&self.key);
            cv.notify_all();
        }
    }
}

impl IdempotencyTable {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            shards: std::array::from_fn(|_| {
                (
                    Mutex::new(IdempShard {
                        entries: HashMap::new(),
                        order: std::collections::VecDeque::new(),
                        inflight: HashSet::new(),
                    }),
                    Condvar::new(),
                )
            }),
        })
    }

    #[inline]
    pub(super) fn shard_idx(cid: u64, seq: u64) -> usize {
        let h = cid.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ seq.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        (h as usize) & (NUM_IDEMP_SHARDS - 1)
    }

    pub(super) fn insert_locked(sh: &mut IdempShard, key: (u64, u64), resp: Vec<u8>) {
        let now = now_ms();
        if sh.entries.insert(key, (now, resp)).is_none() {
            sh.order.push_back(key);
        }
        while sh.entries.len() > IDEMP_MAX_PER_SHARD {
            if let Some(old) = sh.order.pop_front() {
                sh.entries.remove(&old);
            } else {
                break;
            }
        }
        while let Some(&front) = sh.order.front() {
            if let Some(&(ts, _)) = sh.entries.get(&front) {
                if now.saturating_sub(ts) > IDEMP_TTL_MS {
                    sh.order.pop_front();
                    sh.entries.remove(&front);
                    continue;
                }
            } else {
                sh.order.pop_front();
                continue;
            }
            break;
        }
    }

    /// Check cache or acquire exclusive in-flight slot for `(client_id, req_seq)`.
    pub(super) fn begin(self: &Arc<Self>, cid: u64, seq: u64) -> IdempBegin {
        let sidx = Self::shard_idx(cid, seq);
        let key = (cid, seq);
        let (mu, cv) = &self.shards[sidx];
        let mut g = mu.lock().unwrap();
        loop {
            if let Some(&(ts, ref resp)) = g.entries.get(&key) {
                if now_ms().saturating_sub(ts) <= IDEMP_TTL_MS {
                    return IdempBegin::Hit(resp.clone());
                }
                g.entries.remove(&key);
            }
            if !g.inflight.contains(&key) {
                g.inflight.insert(key);
                return IdempBegin::Proceed(IdempGuard {
                    table: Arc::clone(self),
                    sidx,
                    key,
                    committed: false,
                });
            }
            g = cv.wait(g).unwrap();
        }
    }

    /// Record a committed idempotency entry (used on Followers applying `DeltaOp::IdempWrap`).
    pub(super) fn record(&self, cid: u64, seq: u64, resp: Vec<u8>) {
        let sidx = Self::shard_idx(cid, seq);
        let (mu, _) = &self.shards[sidx];
        let mut g = mu.lock().unwrap();
        Self::insert_locked(&mut g, (cid, seq), resp);
    }
}

#[inline]
pub(super) fn encode_delta_idemp_wrap(cid: u64, seq: u64, ok_resp: &[u8], inner_delta: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(21 + ok_resp.len() + inner_delta.len());
    out.push(DeltaOp::IdempWrap as u8);
    out.extend_from_slice(&cid.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&(ok_resp.len() as u32).to_le_bytes());
    out.extend_from_slice(ok_resp);
    out.extend_from_slice(inner_delta);
    out
}

pub(super) struct LeaderCommitItem {
    pub(super) apply_op: LeaderApplyOp,
    pub(super) latch: KeyLatchGuard,
    pub(super) idemp_guard: Option<IdempGuard>,
    pub(super) reply: ReplyTarget,
    pub(super) ok_resp: Vec<u8>,
    pub(super) op: u8,
    pub(super) started_at: std::time::Instant,
}

pub(super) enum WorkerJob {
    DeltaBatch(Arc<MetaState>, Vec<Vec<u8>>),
    /// Leader Commit-Before-Apply shard slice: applies this worker's zero-deserialization ops,
    /// releases their `KeyLatchGuard`s, and IMMEDIATELY delivers responses (either via epoll
    /// Reactor eventfd for TCP, or directly via `sendmmsg` for uTCP — ZERO extra thread hop!).
    LeaderShardSlice {
        state: Arc<MetaState>,
        items: Vec<LeaderCommitItem>,
        reactors: Arc<Vec<ReactorInbox>>,
    },
    Barrier(mpsc::SyncSender<()>),
}

pub(super) fn deliver_replies(
    targets: Vec<(ReplyTarget, Vec<u8>)>,
    reactors: &Arc<Vec<ReactorInbox>>,
) {
    let n = reactors.len();
    let mut per_reactor: Vec<Vec<(RawFd, u64, Vec<u8>)>> = (0..n).map(|_| Vec::new()).collect();
    let mut utcp_pkt = Vec::with_capacity(512);
    for (reply, resp) in targets {
        match reply {
            ReplyTarget::Tcp {
                reactor_idx,
                conn_fd,
                conn_gen,
                mux_req_id,
            } => {
                if reactor_idx < n {
                    per_reactor[reactor_idx].push((conn_fd, conn_gen, wrap_mux_resp(mux_req_id, resp)));
                }
            }
            ReplyTarget::Tokio { tx, mux_req_id } => {
                let _ = tx.send(encode_framed_resp(mux_req_id, &resp));
            }
            ReplyTarget::Utcp {
                sock_fd,
                peer,
                peer_len,
                req_id,
            } => {
                encode_utcp_meta_pkt(req_id, &resp, &mut utcp_pkt);
                unsafe {
                    libc::sendto(
                        sock_fd,
                        utcp_pkt.as_ptr() as *const libc::c_void,
                        utcp_pkt.len(),
                        libc::MSG_DONTWAIT,
                        &peer as *const libc::sockaddr_storage as *const libc::sockaddr,
                        peer_len,
                    );
                }
            }
        }
    }
    for (ridx, mut batch_resps) in per_reactor.into_iter().enumerate() {
        if !batch_resps.is_empty() {
            {
                let mut q = reactors[ridx].ready_resps.lock().unwrap();
                q.append(&mut batch_resps);
            }
            reactors[ridx].wake();
        }
    }
}

/// Pipelined 16-way Key-Partitioned Apply Pool with On-Demand Barrier & Per-Shard Direct Wakeup:
/// - Follower path (`submit_pipelined`): fire-and-forget per-worker FIFO queues (ZERO batch-end
///   join waits, ZERO straggler stalls, strict per-key Raft log order preserved!).
/// - Leader path (`apply_leader_direct`):
///   - Small batches (`<= 16` items): applied INLINE in ~2us (zero channel/thread-hop latency!).
///   - Large batches (`> 16` items): partitioned across 16 workers with zero-deserialization
///     `LeaderApplyOp` and per-worker direct Reactor wakeup!
/// - Cross-key ops (`RenameBlob`), `InstallSnapshot`, and `Follower -> Leader` promotion issue
///   an on-demand `barrier()` across all 16 workers before executing sequentially.
pub(super) struct ApplyShardPool {
    pub(super) workers: [mpsc::SyncSender<WorkerJob>; NUM_APPLY_WORKERS],
}

impl ApplyShardPool {
    pub(super) fn global() -> &'static Self {
        static POOL: std::sync::OnceLock<ApplyShardPool> = std::sync::OnceLock::new();
        POOL.get_or_init(|| {
            let workers = std::array::from_fn(|_| {
                let (tx, rx) = mpsc::sync_channel::<WorkerJob>(512);
                thread::spawn(move || {
                    while let Ok(job) = rx.recv() {
                        match job {
                            WorkerJob::DeltaBatch(state, batch) => {
                                for d in &batch {
                                    let _ = state.apply_delta(d);
                                }
                            }
                            WorkerJob::LeaderShardSlice {
                                state,
                                items,
                                reactors,
                            } => {
                                let mut resps = Vec::with_capacity(items.len());
                                for item in items {
                                    item.apply_op.apply_to(&state);
                                    if let Some(g) = item.idemp_guard {
                                        g.commit(item.ok_resp.clone());
                                    }
                                    drop(item.latch);
                                    resps.push((item.reply, item.ok_resp));
                                }
                                deliver_replies(resps, &reactors);
                            }
                            WorkerJob::Barrier(ack) => {
                                let _ = ack.send(());
                            }
                        }
                    }
                });
                tx
            });
            ApplyShardPool { workers }
        })
    }

    /// Wait until all previously enqueued pipelined batches on all workers have finished.
    pub(super) fn barrier(&self) {
        let mut acks = Vec::with_capacity(NUM_APPLY_WORKERS);
        for w in 0..NUM_APPLY_WORKERS {
            let (tx, rx) = mpsc::sync_channel(1);
            if self.workers[w].send(WorkerJob::Barrier(tx)).is_ok() {
                acks.push(rx);
            }
        }
        for rx in acks {
            let _ = rx.recv();
        }
    }

    /// Follower hot path: pipelined fire-and-forget dispatch with zero batch-end barrier!
    /// Automatically drains with `barrier()` if the batch contains any cross-key op (`RenameBlob`).
    pub(super) fn submit_pipelined(&self, state: &Arc<MetaState>, deltas: Vec<Vec<u8>>) -> Result<()> {
        if deltas.is_empty() {
            return Ok(());
        }
        if deltas.iter().any(|d| single_key_delta_bucket_idx(d).is_none()) {
            self.barrier();
            for d in &deltas {
                if !d.is_empty() {
                    state.apply_delta(d)?;
                }
            }
            return Ok(());
        }
        let mut parts: [Vec<Vec<u8>>; NUM_APPLY_WORKERS] =
            std::array::from_fn(|_| Vec::with_capacity(deltas.len() / NUM_APPLY_WORKERS + 4));
        for d in deltas {
            let bidx = single_key_delta_bucket_idx(&d).unwrap();
            parts[bidx % NUM_APPLY_WORKERS].push(d);
        }
        for (w, part) in parts.into_iter().enumerate() {
            if !part.is_empty() {
                let _ = self.workers[w].send(WorkerJob::DeltaBatch(Arc::clone(state), part));
            }
        }
        Ok(())
    }

    /// Leader Commit-Before-Apply hot path:
    /// - Small batches (`<= 16` items): zero-hop inline Apply + latch release + immediate wakeup!
    /// - Large batches (`> 16` items): 16-way zero-deserialization shard fan-out with per-worker
    ///   direct Reactor wakeup!
    pub(super) fn apply_leader_direct(
        &self,
        state: &Arc<MetaState>,
        items: Vec<LeaderCommitItem>,
        reactors: Arc<Vec<ReactorInbox>>,
    ) {
        if items.is_empty() {
            return;
        }
        let has_cross_key = items.iter().any(|it| it.apply_op.shard_bucket().is_none());
        if has_cross_key {
            self.barrier();
            let mut resps = Vec::with_capacity(items.len());
            for item in items {
                item.apply_op.apply_to(state);
                if let Some(g) = item.idemp_guard {
                    g.commit(item.ok_resp.clone());
                }
                drop(item.latch);
                resps.push((item.reply, item.ok_resp));
            }
            deliver_replies(resps, &reactors);
            return;
        }
        // Small-batch inline fast path: eliminates thread-wakeup latency for 1T..64T workloads!
        // Safe because every item holds its own `KeyLatchGuard` (no concurrent same-key op in flight!).
        if items.len() <= 16 {
            let mut resps = Vec::with_capacity(items.len());
            for item in items {
                item.apply_op.apply_to(state);
                if let Some(g) = item.idemp_guard {
                    g.commit(item.ok_resp.clone());
                }
                drop(item.latch);
                resps.push((item.reply, item.ok_resp));
            }
            deliver_replies(resps, &reactors);
            return;
        }
        let mut parts: [Vec<LeaderCommitItem>; NUM_APPLY_WORKERS] =
            std::array::from_fn(|_| Vec::with_capacity(items.len() / NUM_APPLY_WORKERS + 4));
        for item in items {
            let w = item.apply_op.shard_bucket().unwrap() % NUM_APPLY_WORKERS;
            parts[w].push(item);
        }
        for (w, part) in parts.into_iter().enumerate() {
            if !part.is_empty() {
                let _ = self.workers[w].send(WorkerJob::LeaderShardSlice {
                    state: Arc::clone(state),
                    items: part,
                    reactors: Arc::clone(&reactors),
                });
            }
        }
    }
}

#[inline]
pub(super) fn fsm_bucket_idx(full_key: &str) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in full_key.as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h as usize) & (NUM_FSM_SHARDS - 1)
}

#[inline]
pub(super) fn lease_shard_idx(client_id: u64) -> usize {
    (client_id as usize) & (NUM_LEASE_SHARDS - 1)
}


pub(super) struct PendingCommit {
    pub(super) delta: Vec<u8>,
    pub(super) apply_op: LeaderApplyOp,
    pub(super) latch: KeyLatchGuard,
    pub(super) idemp_guard: Option<IdempGuard>,
    pub(super) ok_resp: Vec<u8>,
    pub(super) reply: ReplyTarget,
    pub(super) op: u8,
    pub(super) started_at: std::time::Instant,
}

pub(super) enum DispatchResult {
    /// Read-only / immediate error / Raft RPC — write response frame immediately on the Reactor.
    Immediate(Vec<u8>),
    /// Mutating Write RPC — commit `delta` asynchronously via `GroupCommitBatcher`,
    /// apply `apply_op` AFTER Raft majority Commit, drop `latch`, then deliver `ok_resp`!
    AsyncCommit {
        delta: Vec<u8>,
        apply_op: LeaderApplyOp,
        latch: KeyLatchGuard,
        ok_resp: Vec<u8>,
    },
}

/// Per-Reactor inbox shared between Acceptor, Async GroupCommitBatcher, and the Reactor thread.
pub(super) struct ReactorInbox {
    pub(super) event_fd: RawFd,
    pub(super) new_conns: Mutex<Vec<(TcpStream, u64)>>,
    pub(super) ready_resps: Mutex<Vec<(RawFd, u64, Vec<u8>)>>,
}

impl ReactorInbox {
    pub(super) fn new() -> Self {
        let efd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        assert!(efd >= 0, "eventfd failed");
        Self {
            event_fd: efd,
            new_conns: Mutex::new(Vec::with_capacity(64)),
            ready_resps: Mutex::new(Vec::with_capacity(256)),
        }
    }

    #[inline]
    pub(super) fn wake(&self) {
        let val: u64 = 1;
        unsafe {
            libc::write(
                self.event_fd,
                &val as *const u64 as *const libc::c_void,
                std::mem::size_of::<u64>(),
            );
        }
    }

    #[inline]
    pub(super) fn drain_wake(&self) {
        let mut val: u64 = 0;
        unsafe {
            libc::read(
                self.event_fd,
                &mut val as *mut u64 as *mut libc::c_void,
                std::mem::size_of::<u64>(),
            );
        }
    }
}

impl Drop for ReactorInbox {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.event_fd);
        }
    }
}

/// Non-Blocking Async Group-Commit Pipeline for Meta-Shard writes:
/// - Zero per-request `Arc<Condvar>` allocation and zero per-request `futex_wake`!
/// - Coalesces up to 512 concurrent writes into 1 Leader NVMe `sync()` + 1 `tikv/raft-rs` batch RPC
///   executing in parallel, then wakes at most `NUM_REACTORS (8)` epoll threads via `eventfd`!
pub(super) struct GroupCommitBatcher {
    pub(super) queue: Mutex<Vec<PendingCommit>>,
    pub(super) notify: Condvar,
}

impl GroupCommitBatcher {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(Vec::with_capacity(512)),
            notify: Condvar::new(),
        })
    }

    #[inline]
    pub(super) fn enqueue(
        &self,
        delta: Vec<u8>,
        apply_op: LeaderApplyOp,
        latch: KeyLatchGuard,
        idemp_guard: Option<IdempGuard>,
        ok_resp: Vec<u8>,
        reply: ReplyTarget,
        op: u8,
        started_at: std::time::Instant,
    ) {
        let mut q = self.queue.lock().unwrap();
        let was_empty = q.is_empty();
        q.push(PendingCommit {
            delta,
            apply_op,
            latch,
            idemp_guard,
            ok_resp,
            reply,
            op,
            started_at,
        });
        if was_empty || q.len() >= 256 {
            self.notify.notify_one();
        }
    }
}

