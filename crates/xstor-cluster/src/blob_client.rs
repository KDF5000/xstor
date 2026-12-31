//! Pure AI Blob Client SDK (`BlobClient`) with Production Multi-Chunk Striping (`64 MiB/chunk`).
//!
//! - Cold-start via DNS / seed Root address -> caches `ClusterView` (`MetaShard` routes + Root peers).
//! - Automatically stripes large blobs across 1..N independent 3-replica `ChunkStripe`s (default 64 MiB),
//!   distributing bandwidth and Custodian repair granularity across all racks & NVMe SSDs.
//! - Best-effort orphan chunk cleanup if a replica write fails mid-upload.
//! - Automatic per-stripe read failover + asynchronous `ReportBadChunk` to `MetaShard`.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
use std::time::Duration;

/// Persistent worker pool for parallel 3-replica `WriteChunk` fanout.
/// Eliminates ~9,000 OS `clone()`/`pthread_join()` syscalls/sec on high-QPS `put_blob` paths!
struct ReplicaFanoutPool {
    queue: Arc<(Mutex<VecDeque<Box<dyn FnOnce() + Send + 'static>>>, Condvar)>,
}

impl ReplicaFanoutPool {
    fn global() -> &'static Self {
        static POOL: OnceLock<ReplicaFanoutPool> = OnceLock::new();
        POOL.get_or_init(|| {
            let queue: Arc<(Mutex<VecDeque<Box<dyn FnOnce() + Send + 'static>>>, Condvar)> =
                Arc::new((Mutex::new(VecDeque::with_capacity(256)), Condvar::new()));
            let workers = std::thread::available_parallelism()
                .map(|n| n.get().clamp(8, 32))
                .unwrap_or(16);
            for i in 0..workers {
                let q = Arc::clone(&queue);
                let _ = std::thread::Builder::new()
                    .name(format!("xstor-rep-pool-{}", i))
                    .spawn(move || loop {
                        let task = {
                            let (mu, cv) = &*q;
                            let mut guard = mu.lock().unwrap();
                            while guard.is_empty() {
                                guard = cv.wait(guard).unwrap();
                            }
                            guard.pop_front().unwrap()
                        };
                        task();
                    });
            }
            Self { queue }
        })
    }

    #[inline]
    fn submit(&self, f: impl FnOnce() + Send + 'static) {
        let (mu, cv) = &*self.queue;
        let mut guard = mu.lock().unwrap();
        guard.push_back(Box::new(f));
        cv.notify_one();
    }
}

use xstor_core::{Result, XstorError};
use xstor_utcp::{UtcpConfig, UtcpStorageClient};

use crate::meta::MetaShardClient;
use crate::root::RootClient;
use crate::types::{
    BlobMeta, BlobState, ChunkStripe, ClusterView, MetaShardRoute, NodeId, ReplicaLoc,
    DEFAULT_CHUNK_SIZE,
};

static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);

pub struct BlobClient {
    client_id: u64,
    next_req_seq: Arc<AtomicU64>,
    lease_ttl_ms: u64,
    root_seed: String,
    view: Arc<RwLock<ClusterView>>,
    default_replicas: u32,
    chunk_size: u64,
    stop_lease: Arc<AtomicBool>,
    /// Persistent uTCP connection pool keyed by D-Server `data_addr` (eliminates per-op
    /// handshake + OS thread spawn overhead on D-Server!).
    dserver_pool: Arc<Mutex<HashMap<String, Vec<UtcpStorageClient>>>>,
    /// Persistent TCP MetaShardClient pool keyed by `shard_id` (eliminates per-RPC TCP 3-way
    /// handshake on `CreateBlob`, `CommitBlob`, `GetBlob`, `DeleteBlob`, `RenameBlob`, `Restore`!).
    meta_clients: Arc<RwLock<HashMap<u32, MetaShardClient>>>,
    /// Round-robin replica cursor for balanced reads across ALL replicas (even though
    /// `PlacementDict` canonicalizes replicas in sorted `(node_id, disk_id)` order).
    read_rr: Arc<AtomicUsize>,
}

impl Drop for BlobClient {
    fn drop(&mut self) {
        self.stop_lease.store(true, Ordering::Relaxed);
    }
}

impl BlobClient {
    /// Connect to the cluster via a Root DNS name / seed address and fetch the initial `ClusterView`.
    pub fn connect(root_addr: impl Into<String>, default_replicas: u32) -> Result<Self> {
        Self::connect_with_chunk_size(root_addr, default_replicas, DEFAULT_CHUNK_SIZE)
    }

    /// Connect with a custom stripe / chunk size (defaults to `DEFAULT_CHUNK_SIZE = 64 MiB`).
    pub fn connect_with_chunk_size(
        root_addr: impl Into<String>,
        default_replicas: u32,
        chunk_size: u64,
    ) -> Result<Self> {
        Self::connect_with_options(root_addr, default_replicas, chunk_size, 30_000)
    }

    /// Connect with custom stripe size and Client Session Lease TTL (ms).
    /// Spawns a single lightweight O(1) background heartbeat thread to renew this client's
    /// session lease across Meta-Shards (auto-refreshing `ClusterView` on replica migration!).
    pub fn connect_with_options(
        root_addr: impl Into<String>,
        default_replicas: u32,
        chunk_size: u64,
        lease_ttl_ms: u64,
    ) -> Result<Self> {
        let seed = root_addr.into();
        let view = Arc::new(RwLock::new(RootClient::new(&seed).get_cluster_view()?));
        let pid_salt = (std::process::id() as u64) << 32;
        let client_id = pid_salt | NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed);
        let ttl = lease_ttl_ms.max(300);
        let stop_lease = Arc::new(AtomicBool::new(false));

        // O(1) client-level lease renewal loop (1 heartbeat every ttl/3 per Meta-Shard)
        // with automatic ClusterView refresh on Meta-Shard failover / migration!
        let renew_interval = Duration::from_millis((ttl / 3).max(100));
        let bg_view = Arc::clone(&view);
        let bg_stop = Arc::clone(&stop_lease);
        let bg_seed = seed.clone();
        std::thread::spawn(move || {
            while !bg_stop.load(Ordering::Relaxed) {
                std::thread::sleep(renew_interval);
                if bg_stop.load(Ordering::Relaxed) {
                    break;
                }
                let shards = bg_view.read().unwrap().meta_shards.clone();
                let mut any_failed = false;
                for ms in shards {
                    let cli = MetaShardClient::with_peers(&ms.leader_addr, &ms.peer_addrs);
                    if cli.renew_client_lease(client_id, ttl).is_err() {
                        any_failed = true;
                    }
                }
                if any_failed {
                    let cur_leader = bg_view.read().unwrap().root_leader.clone();
                    if let Ok(fresh) = RootClient::new(&cur_leader)
                        .get_cluster_view()
                        .or_else(|_| RootClient::new(&bg_seed).get_cluster_view())
                    {
                        *bg_view.write().unwrap() = fresh;
                    }
                }
            }
        });

        Ok(Self {
            client_id,
            next_req_seq: Arc::new(AtomicU64::new(1)),
            lease_ttl_ms: ttl,
            root_seed: seed,
            view,
            default_replicas: default_replicas.max(1),
            chunk_size: chunk_size.max(64 * 1024),
            stop_lease,
            dserver_pool: Arc::new(Mutex::new(HashMap::new())),
            meta_clients: Arc::new(RwLock::new(HashMap::new())),
            read_rr: Arc::new(AtomicUsize::new(0)),
        })
    }

    fn get_or_create_meta_client(&self, route: &MetaShardRoute) -> MetaShardClient {
        if let Some(cli) = self.meta_clients.read().unwrap().get(&route.shard_id) {
            return cli.clone();
        }
        let cli = MetaShardClient::with_peers(&route.leader_addr, &route.peer_addrs);
        self.meta_clients
            .write()
            .unwrap()
            .insert(route.shard_id, cli.clone());
        cli
    }

    /// Borrow a persistent uTCP client from `pool` (or dial lazily) and execute `f`.
    /// On a stale pooled connection error, transparently reconnects once before returning error.
    fn with_ds_conn_pool<T, F>(
        pool: &Mutex<HashMap<String, Vec<UtcpStorageClient>>>,
        addr: &str,
        mut f: F,
    ) -> Result<T>
    where
        F: FnMut(&mut UtcpStorageClient) -> Result<T>,
    {
        let cached = pool.lock().unwrap().get_mut(addr).and_then(|v| v.pop());
        if let Some(mut cli) = cached {
            match f(&mut cli) {
                Ok(v) => {
                    let mut guard = pool.lock().unwrap();
                    let list = guard.entry(addr.to_string()).or_default();
                    if list.len() < 16 {
                        list.push(cli);
                    }
                    return Ok(v);
                }
                Err(_) => {
                    // Drop stale connection and fall through to one fresh dial.
                }
            }
        }
        let mut cli = UtcpStorageClient::connect(addr, UtcpConfig::default())?;
        let res = f(&mut cli);
        if res.is_ok() {
            let mut guard = pool.lock().unwrap();
            let list = guard.entry(addr.to_string()).or_default();
            if list.len() < 16 {
                list.push(cli);
            }
        }
        res
    }

    fn with_ds_conn<T, F>(&self, addr: &str, f: F) -> Result<T>
    where
        F: FnMut(&mut UtcpStorageClient) -> Result<T>,
    {
        Self::with_ds_conn_pool(&self.dserver_pool, addr, f)
    }

    pub fn client_id(&self) -> u64 {
        self.client_id
    }

    #[inline]
    fn alloc_req_seq(&self) -> u64 {
        self.next_req_seq.fetch_add(1, Ordering::Relaxed)
    }

    pub fn refresh_view(&self) -> Result<ClusterView> {
        let current_leader = self.view.read().unwrap().root_leader.clone();
        let new_view = RootClient::new(&current_leader)
            .get_cluster_view()
            .or_else(|_| RootClient::new(&self.root_seed).get_cluster_view())?;
        *self.view.write().unwrap() = new_view.clone();
        Ok(new_view)
    }

    /// Execute a Meta-Shard RPC with full 2-level distributed failover:
    /// 1. `MetaShardClient` tries all cached peers + follows `NOT_LEADER` redirects.
    /// 2. If all cached peers fail (e.g. Meta-Shard replicas migrated to new nodes), automatically
    ///    refreshes `ClusterView` from Root Raft Group and retries on the new route!
    /// Callers pass a fixed `req_seq` inside `f` so retries are 100% linearizable & idempotent.
    fn call_meta_with_failover<T, F>(&self, bucket: &str, key: &str, mut f: F) -> Result<(MetaShardClient, T)>
    where
        F: FnMut(&MetaShardClient) -> Result<T>,
    {
        let route = self.route_meta(bucket, key)?;
        let cli = self.get_or_create_meta_client(&route);
        match f(&cli) {
            Ok(v) => Ok((cli, v)),
            Err(e) => {
                // Only refresh route & retry on transport/leader errors, NOT business errors
                // (like `LEASE_CONFLICT`, `blob not found`, `ALREADY_EXISTS`).
                let retryable = match &e {
                    XstorError::Io(_) | XstorError::BackendUnavailable(_) => true,
                    XstorError::Protocol(m) => {
                        m.starts_with("NOT_LEADER:")
                            || m.contains("unreachable")
                            || m.contains("closed")
                            || m.contains("no meta peers")
                            || m.contains("empty meta response")
                            || m.contains("OUT_OF_RANGE")
                    }
                    _ => false,
                };
                if !retryable {
                    return Err(e);
                }
                let _ = self.refresh_view();
                let fresh_route = self.route_meta(bucket, key)?;
                let fresh_cli =
                    MetaShardClient::with_peers(&fresh_route.leader_addr, &fresh_route.peer_addrs);
                self.meta_clients
                    .write()
                    .unwrap()
                    .insert(fresh_route.shard_id, fresh_cli.clone());
                let v = f(&fresh_cli)?;
                Ok((fresh_cli, v))
            }
        }
    }

    pub fn cluster_view(&self) -> ClusterView {
        self.view.read().unwrap().clone()
    }

    fn route_meta(&self, bucket: &str, key: &str) -> Result<MetaShardRoute> {
        let fk = BlobMeta::full_key(bucket, key);
        let v = self.view.read().unwrap();
        if v.meta_shards.is_empty() {
            return Err(XstorError::BackendUnavailable(
                "no MetaShard registered in cluster".into(),
            ));
        }
        for ms in &v.meta_shards {
            let ge_start = ms.start_key.is_empty() || fk >= ms.start_key;
            let lt_end = ms.end_key.is_empty() || fk < ms.end_key;
            if ge_start && lt_end {
                return Ok(ms.clone());
            }
        }
        Ok(v.meta_shards[0].clone())
    }

    /// Put an immutable AI Blob (auto-striped across 64 MiB 3-replica Chunks + atomic CommitBlob).
    pub fn put_blob(&self, bucket: &str, key: &str, data: &[u8]) -> Result<BlobMeta> {
        self.put_blob_with_profile(bucket, key, data, "")
    }

    /// Put a Blob pinned to a specific storage engine profile (`""`/`"any"`, `"raw-uring"`,
    /// `"spdk-nvme"`, `"ext4-direct"`).
    ///
    /// Fast path for single-stripe blobs (<= `chunk_size` and <= 2 MiB): uses persistent pooled
    /// uTCP connections + combined 1-RTT `WriteChunk(create+append+seal+sync)` across all replicas!
    pub fn put_blob_with_profile(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        storage_profile: &str,
    ) -> Result<BlobMeta> {
        if (data.len() as u64) <= self.chunk_size && data.len() <= 2 * 1024 * 1024 {
            return self.put_single_stripe_fast(bucket, key, data, storage_profile);
        }
        let mut cursor = std::io::Cursor::new(data);
        let (meta, _) =
            self.put_blob_from_reader_with_profile(bucket, key, &mut cursor, storage_profile)?;
        Ok(meta)
    }

    fn put_single_stripe_fast(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
        storage_profile: &str,
    ) -> Result<BlobMeta> {
        let create_seq = self.alloc_req_seq();
        let (meta_cli, mut blob) = self.call_meta_with_failover(bucket, key, |cli| {
            cli.create_blob_idempotent(
                bucket,
                key,
                self.default_replicas,
                self.chunk_size,
                self.client_id,
                create_seq,
                self.lease_ttl_ms,
                storage_profile,
            )
        })?;
        let mut stripe = blob
            .chunks
            .first()
            .cloned()
            .ok_or_else(|| XstorError::Protocol("CreateBlob returned no stripe".into()))?;

        let mut exclude_nodes: Vec<NodeId> = Vec::new();
        let mut all_created: Vec<ReplicaLoc> = Vec::new();
        const MAX_FAILOVERS: usize = 3;

        let payload_arc: Arc<[u8]> = Arc::from(data);
        for attempt in 0..=MAX_FAILOVERS {
            let n_rep = stripe.replicas.len();
            let results: Vec<(ReplicaLoc, Result<u64>)> = if n_rep <= 1 {
                stripe
                    .replicas
                    .iter()
                    .map(|rep| {
                        let r = self.with_ds_conn(&rep.data_addr, |cli| {
                            cli.write_chunk(
                                rep.disk_id,
                                rep.chunk_id,
                                rep.version,
                                true,
                                true,
                                true,
                                &payload_arc,
                            )
                        });
                        (rep.clone(), r)
                    })
                    .collect()
            } else {
                // Zero-pthread-spawn parallel fanout: dispatch replicas 1..N onto the persistent
                // `ReplicaFanoutPool` and execute replica 0 inline on the caller thread!
                let remote_count = n_rep - 1;
                let done = Arc::new((
                    Mutex::new(Vec::<(ReplicaLoc, Result<u64>)>::with_capacity(remote_count)),
                    Condvar::new(),
                ));
                let pool = ReplicaFanoutPool::global();
                for rep in &stripe.replicas[1..] {
                    let rep_c = rep.clone();
                    let ds_pool = Arc::clone(&self.dserver_pool);
                    let pay = Arc::clone(&payload_arc);
                    let done_c = Arc::clone(&done);
                    pool.submit(move || {
                        let r = Self::with_ds_conn_pool(&ds_pool, &rep_c.data_addr, |cli| {
                            cli.write_chunk(
                                rep_c.disk_id,
                                rep_c.chunk_id,
                                rep_c.version,
                                true,
                                true,
                                true,
                                &pay,
                            )
                        });
                        let (mu, cv) = &*done_c;
                        let mut g = mu.lock().unwrap();
                        g.push((rep_c, r));
                        if g.len() >= remote_count {
                            cv.notify_one();
                        }
                    });
                }
                let rep0 = stripe.replicas[0].clone();
                let r0 = self.with_ds_conn(&rep0.data_addr, |cli| {
                    cli.write_chunk(
                        rep0.disk_id,
                        rep0.chunk_id,
                        rep0.version,
                        true,
                        true,
                        true,
                        &payload_arc,
                    )
                });
                let (mu, cv) = &*done;
                let mut g = mu.lock().unwrap();
                while g.len() < remote_count {
                    g = cv.wait(g).unwrap();
                }
                let mut out = Vec::with_capacity(n_rep);
                out.push((rep0, r0));
                out.append(&mut *g);
                out
            };

            let mut bad_nodes = Vec::new();
            let mut last_err = None;
            for (rep, r) in results {
                match r {
                    Ok(_) => all_created.push(rep),
                    Err(e) => {
                        if rep.node_id != u32::MAX {
                            bad_nodes.push(rep.node_id);
                        }
                        last_err = Some(e);
                    }
                }
            }

            if bad_nodes.is_empty() {
                break;
            }
            if attempt >= MAX_FAILOVERS {
                Self::cleanup_replicas(&all_created);
                return Err(last_err
                    .unwrap_or_else(|| XstorError::Protocol("write_chunk failed on all attempts".into())));
            }
            for nid in bad_nodes {
                if !exclude_nodes.contains(&nid) {
                    exclude_nodes.push(nid);
                }
            }
            stripe = match meta_cli.replace_last_stripe(
                bucket,
                key,
                self.client_id,
                self.default_replicas,
                &exclude_nodes,
            ) {
                Ok(s) => s,
                Err(e) => {
                    Self::cleanup_replicas(&all_created);
                    return Err(e);
                }
            };
            if let Some(first) = blob.chunks.first_mut() {
                *first = stripe.clone();
            }
        }

        let total_written = data.len() as u64;
        if let Some(first) = blob.chunks.first_mut() {
            first.offset = 0;
            first.size = total_written;
        }
        let commit_seq = self.alloc_req_seq();
        if let Err(e) = self.call_meta_with_failover(bucket, key, |cli| {
            cli.commit_blob_idempotent(
                bucket,
                key,
                self.client_id,
                commit_seq,
                total_written,
                &[total_written],
            )
        }) {
            Self::cleanup_replicas(&all_created);
            return Err(e);
        }
        blob.state = BlobState::Committed;
        blob.size = total_written;
        Ok(blob)
    }

    /// Open a Colossus-style Append-Only Blob writer: immediately visible (`Open`) on creation,
    /// supports zero-Meta-Shard-QPS `append()` + `flush()` (readers query D-Server `stat_chunk`
    /// directly for live Tailing Reads), and `seal()`.
    pub fn open_append(
        &self,
        bucket: &str,
        key: &str,
        storage_profile: &str,
    ) -> Result<BlobAppendWriter> {
        let req_seq = self.alloc_req_seq();
        let (meta_cli, blob) = self.call_meta_with_failover(bucket, key, |cli| {
            cli.create_blob_idempotent(
                bucket,
                key,
                self.default_replicas,
                self.chunk_size,
                self.client_id,
                req_seq,
                self.lease_ttl_ms,
                storage_profile,
            )
        })?;
        let (clients, _) = Self::open_and_create_stripe(&blob.chunks[0].replicas)
            .map_err(|(_, e)| e)?;
        Ok(BlobAppendWriter {
            meta_cli,
            next_req_seq: Arc::clone(&self.next_req_seq),
            bucket: bucket.to_string(),
            key: key.to_string(),
            client_id: self.client_id,
            replicas: self.default_replicas,
            chunk_size: self.chunk_size,
            clients,
            stripe_sizes: Vec::new(),
            cur_stripe_bytes: 0,
            total_written: 0,
            sealed: false,
        })
    }

    /// Reopen an existing sealed (`Committed`) or lease-expired Blob for appending.
    /// Never modifies already-sealed chunks: allocates a brand-new trailing `Chunk #(k+1)`.
    pub fn reopen_append(&self, bucket: &str, key: &str) -> Result<BlobAppendWriter> {
        self.reopen_append_inner(bucket, key, false)
    }

    /// Force-open an actively `Open` (or `Committed`) Blob even if the old writer's Client Session
    /// Lease has NOT expired yet:
    /// 1. Seals the old active `Chunk #k` on D-Server replicas (immediately fencing the old writer
    ///    with `ChunkSealed` on its very next append!) and computes `min_committed_len`.
    /// 2. Atomically finalizes `Chunk #k`'s length in Meta-Shard, steals the write lease, and
    ///    allocates a brand-new `Chunk #(k+1)` for this writer to continue appending!
    pub fn force_open_append(&self, bucket: &str, key: &str) -> Result<BlobAppendWriter> {
        self.reopen_append_inner(bucket, key, true)
    }

    fn reopen_append_inner(
        &self,
        bucket: &str,
        key: &str,
        force: bool,
    ) -> Result<BlobAppendWriter> {
        let (_, cur_blob) = self.call_meta_with_failover(bucket, key, |cli| cli.get_blob(bucket, key))?;

        let mut prev_chunk_size = cur_blob.chunks.last().map(|c| c.size).unwrap_or(0);
        if cur_blob.state == BlobState::Open && force {
            // Fence the old writer at the D-Server layer by sealing the active tail chunk
            // on all reachable replicas and computing min-committed-length!
            if let Some(tail) = cur_blob.chunks.last() {
                let mut lengths = Vec::new();
                for rep in &tail.replicas {
                    if let Ok(mut cli) =
                        UtcpStorageClient::connect(&rep.data_addr, UtcpConfig::default())
                    {
                        let _ = cli.seal_chunk(rep.disk_id, rep.chunk_id);
                        let _ = cli.sync();
                        if let Ok((_, _, sz)) = cli.stat_chunk(rep.disk_id, rep.chunk_id) {
                            lengths.push(sz);
                        }
                    }
                }
                if let Some(&min_len) = lengths.iter().min() {
                    prev_chunk_size = min_len;
                }
            }
        }

        let req_seq = self.alloc_req_seq();
        let (meta_cli, updated) = self.call_meta_with_failover(bucket, key, |cli| {
            cli.reopen_blob_idempotent(
                bucket,
                key,
                self.client_id,
                req_seq,
                self.lease_ttl_ms,
                force,
                prev_chunk_size,
                self.default_replicas,
            )
        })?;
        let new_stripe = updated
            .chunks
            .last()
            .ok_or_else(|| XstorError::Protocol("reopen returned no new chunk".into()))?;
        let (clients, _) =
            Self::open_and_create_stripe(&new_stripe.replicas).map_err(|(_, e)| e)?;

        let prev_sizes: Vec<u64> = updated.chunks[..updated.chunks.len() - 1]
            .iter()
            .map(|c| c.size)
            .collect();
        let prev_total: u64 = prev_sizes.iter().sum();

        Ok(BlobAppendWriter {
            meta_cli,
            next_req_seq: Arc::clone(&self.next_req_seq),
            bucket: bucket.to_string(),
            key: key.to_string(),
            client_id: self.client_id,
            replicas: self.default_replicas,
            chunk_size: updated.chunk_size,
            clients,
            stripe_sizes: prev_sizes,
            cur_stripe_bytes: 0,
            total_written: prev_total,
            sealed: false,
        })
    }

    /// Stream a Blob from any `Read` source with default (`any`) storage profile.
    pub fn put_blob_from_reader<R: std::io::Read>(
        &self,
        bucket: &str,
        key: &str,
        reader: &mut R,
    ) -> Result<(BlobMeta, f64)> {
        self.put_blob_from_reader_with_profile(bucket, key, reader, "")
    }

    /// Stream a Blob of any size from any `Read` source directly into 1..N `chunk_size` (64 MiB)
    /// 3-replica `ChunkStripe`s in 256 KiB uTCP blocks with O(1) memory footprint until EOF.
    ///
    /// **Colossus Write High-Availability (Early Seal + Client-Blacklist Chunk Failover)**:
    /// - If a replica fails mid-upload, the client NEVER marks that node globally DEAD/BAD.
    /// - Instead, it adds the failed node to a request-local `exclude_nodes` blacklist, early-seals
    ///   surviving replicas at `cur_stripe_bytes`, allocates a fresh stripe avoiding `exclude_nodes`,
    ///   and continues streaming seamlessly!
    pub fn put_blob_from_reader_with_profile<R: std::io::Read>(
        &self,
        bucket: &str,
        key: &str,
        reader: &mut R,
        storage_profile: &str,
    ) -> Result<(BlobMeta, f64)> {
        const MAX_FAILOVERS: usize = 4;

        let t_meta = std::time::Instant::now();
        let create_seq = self.alloc_req_seq();
        let (meta_cli, mut blob) = self.call_meta_with_failover(bucket, key, |cli| {
            cli.create_blob_idempotent(
                bucket,
                key,
                self.default_replicas,
                self.chunk_size,
                self.client_id,
                create_seq,
                self.lease_ttl_ms,
                storage_profile,
            )
        })?;
        let mut storage_ns = t_meta.elapsed().as_nanos() as u64;

        let mut all_created: Vec<ReplicaLoc> = Vec::new();
        let mut stripe_sizes: Vec<u64> = Vec::new();
        let mut exclude_nodes: Vec<NodeId> = Vec::new();
        let mut failovers = 0usize;
        let mut total_written = 0u64;

        // Open stripe 0 with automatic ReplaceLastStripe failover if a replica is unreachable.
        let mut cur_stripe = blob.chunks[0].clone();
        let mut cur_clients = loop {
            match Self::open_and_create_stripe(&cur_stripe.replicas) {
                Ok((c, ns)) => {
                    storage_ns += ns;
                    all_created.extend(cur_stripe.replicas.iter().cloned());
                    break c;
                }
                Err((bad_nodes, e)) => {
                    Self::cleanup_replicas(&cur_stripe.replicas);
                    if failovers >= MAX_FAILOVERS || bad_nodes.is_empty() {
                        return Err(e);
                    }
                    failovers += 1;
                    for nid in bad_nodes {
                        if !exclude_nodes.contains(&nid) {
                            exclude_nodes.push(nid);
                        }
                    }
                    let t_r = std::time::Instant::now();
                    cur_stripe = meta_cli.replace_last_stripe(
                        bucket,
                        key,
                        self.client_id,
                        self.default_replicas,
                        &exclude_nodes,
                    )?;
                    storage_ns += t_r.elapsed().as_nanos() as u64;
                    blob.chunks[0] = cur_stripe.clone();
                }
            }
        };
        let mut cur_stripe_bytes = 0u64;

        const BLOCK: usize = 256 * 1024;
        let mut buf = vec![0u8; BLOCK];

        loop {
            let mut filled = 0usize;
            while filled < BLOCK {
                match reader.read(&mut buf[filled..BLOCK]) {
                    Ok(0) => break,
                    Ok(n) => filled += n,
                    Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        Self::cleanup_replicas(&all_created);
                        return Err(e.into());
                    }
                }
            }
            if filled == 0 {
                break;
            }

            let mut slice_off = 0usize;
            while slice_off < filled {
                // Normal rollover once current stripe reaches `chunk_size` (64 MiB).
                if cur_stripe_bytes >= self.chunk_size {
                    match Self::seal_and_sync_stripe(&mut cur_clients) {
                        Ok(ns) => storage_ns += ns,
                        Err((ok_cnt, bad_nodes, e)) => {
                            for nid in bad_nodes {
                                if !exclude_nodes.contains(&nid) {
                                    exclude_nodes.push(nid);
                                }
                            }
                            let min_quorum = (self.default_replicas as usize).min(2).max(1);
                            if ok_cnt < min_quorum {
                                Self::cleanup_replicas(&all_created);
                                return Err(e);
                            }
                        }
                    }
                    stripe_sizes.push(cur_stripe_bytes);
                    if let Some(last) = blob.chunks.last_mut() {
                        last.size = cur_stripe_bytes;
                    }

                    let (ns, next_stripe, next_clients) = Self::alloc_and_open_next_stripe(
                        &meta_cli,
                        bucket,
                        key,
                        self.client_id,
                        self.default_replicas,
                        cur_stripe_bytes,
                        &mut exclude_nodes,
                        &mut failovers,
                        MAX_FAILOVERS,
                        &mut all_created,
                        &mut blob,
                    )?;
                    storage_ns += ns;
                    cur_stripe = next_stripe;
                    cur_clients = next_clients;
                    cur_stripe_bytes = 0;
                }

                let room = (self.chunk_size - cur_stripe_bytes) as usize;
                let step = (filled - slice_off).min(room);
                let part = &buf[slice_off..slice_off + step];

                let t_w = std::time::Instant::now();
                let failed_nodes: Vec<NodeId> = std::thread::scope(|s| {
                    let mut handles = Vec::with_capacity(cur_clients.len());
                    for (rep, cli) in &mut cur_clients {
                        let nid = rep.node_id;
                        let disk_id = rep.disk_id;
                        let chunk_id = rep.chunk_id;
                        handles.push(s.spawn(move || {
                            (nid, cli.append_chunk(disk_id, chunk_id, part))
                        }));
                    }
                    let mut bad = Vec::new();
                    for h in handles {
                        match h.join() {
                            Ok((_, Ok(_))) => {}
                            Ok((nid, Err(_))) => bad.push(nid),
                            Err(_) => bad.push(u32::MAX),
                        }
                    }
                    bad
                });
                storage_ns += t_w.elapsed().as_nanos() as u64;

                if failed_nodes.is_empty() {
                    cur_stripe_bytes += step as u64;
                    total_written += step as u64;
                    slice_off += step;
                } else {
                    // Write failover! Record failed node(s) ONLY in this request's blacklist.
                    if failovers >= MAX_FAILOVERS {
                        Self::cleanup_replicas(&all_created);
                        return Err(XstorError::Protocol(format!(
                            "chunk write failed on nodes {:?} (max failovers exceeded)",
                            failed_nodes
                        )));
                    }
                    failovers += 1;
                    for &nid in &failed_nodes {
                        if nid != u32::MAX && !exclude_nodes.contains(&nid) {
                            exclude_nodes.push(nid);
                        }
                    }

                    if cur_stripe_bytes == 0 {
                        // Nothing durable in this stripe yet -> replace empty stripe avoiding blacklist.
                        Self::cleanup_replicas(&cur_stripe.replicas);
                        let t_r = std::time::Instant::now();
                        cur_stripe = match meta_cli.replace_last_stripe(
                            bucket,
                            key,
                            self.client_id,
                            self.default_replicas,
                            &exclude_nodes,
                        ) {
                            Ok(s) => s,
                            Err(e) => {
                                Self::cleanup_replicas(&all_created);
                                return Err(e);
                            }
                        };
                        storage_ns += t_r.elapsed().as_nanos() as u64;
                        if let Some(last) = blob.chunks.last_mut() {
                            *last = cur_stripe.clone();
                        }
                        match Self::open_and_create_stripe(&cur_stripe.replicas) {
                            Ok((c, ns)) => {
                                storage_ns += ns;
                                all_created.extend(cur_stripe.replicas.iter().cloned());
                                cur_clients = c;
                            }
                            Err((_, e)) => {
                                Self::cleanup_replicas(&all_created);
                                return Err(e);
                            }
                        }
                    } else {
                        // Early-Seal surviving healthy replicas at `cur_stripe_bytes`!
                        let mut healthy_clients: Vec<(ReplicaLoc, UtcpStorageClient)> = cur_clients
                            .into_iter()
                            .filter(|(r, _)| !failed_nodes.contains(&r.node_id))
                            .collect();
                        let min_quorum = (self.default_replicas as usize).min(2).max(1);
                        let sealed_ok = match Self::seal_and_sync_stripe(&mut healthy_clients) {
                            Ok(ns) => {
                                storage_ns += ns;
                                healthy_clients.len()
                            }
                            Err((ok_cnt, _, _)) => ok_cnt,
                        };
                        if sealed_ok < min_quorum {
                            Self::cleanup_replicas(&all_created);
                            return Err(XstorError::Protocol(
                                "too few healthy replicas to early-seal chunk".into(),
                            ));
                        }

                        stripe_sizes.push(cur_stripe_bytes);
                        if let Some(last) = blob.chunks.last_mut() {
                            last.size = cur_stripe_bytes;
                        }

                        // Switch to a brand-new 3-replica ChunkStripe avoiding `exclude_nodes`,
                        // and re-loop without advancing `slice_off` so `part` writes to the new chunk!
                        let (ns, next_stripe, next_clients) = Self::alloc_and_open_next_stripe(
                            &meta_cli,
                            bucket,
                            key,
                            self.client_id,
                            self.default_replicas,
                            cur_stripe_bytes,
                            &mut exclude_nodes,
                            &mut failovers,
                            MAX_FAILOVERS,
                            &mut all_created,
                            &mut blob,
                        )?;
                        storage_ns += ns;
                        cur_stripe = next_stripe;
                        cur_clients = next_clients;
                        cur_stripe_bytes = 0;
                    }
                }
            }
        }

        // Seal & sync the final active stripe.
        match Self::seal_and_sync_stripe(&mut cur_clients) {
            Ok(ns) => storage_ns += ns,
            Err((ok_cnt, _, e)) => {
                let min_quorum = (self.default_replicas as usize).min(2).max(1);
                if ok_cnt < min_quorum {
                    Self::cleanup_replicas(&all_created);
                    return Err(e);
                }
            }
        }
        stripe_sizes.push(cur_stripe_bytes);
        if let Some(last) = blob.chunks.last_mut() {
            last.size = cur_stripe_bytes;
        }

        let t_commit = std::time::Instant::now();
        let commit_seq = self.alloc_req_seq();
        if let Err(e) = self.call_meta_with_failover(bucket, key, |cli| {
            cli.commit_blob_idempotent(
                bucket,
                key,
                self.client_id,
                commit_seq,
                total_written,
                &stripe_sizes,
            )
        }) {
            Self::cleanup_replicas(&all_created);
            return Err(e);
        }
        storage_ns += t_commit.elapsed().as_nanos() as u64;

        blob.state = BlobState::Committed;
        blob.size = total_written;
        // Recompute exact stripe offsets after any early-sealed variable-length stripes.
        let mut off = 0u64;
        for c in &mut blob.chunks {
            c.offset = off;
            off += c.size;
        }
        Ok((blob, storage_ns as f64 / 1_000_000.0))
    }

    #[allow(clippy::too_many_arguments)]
    fn alloc_and_open_next_stripe(
        meta_cli: &MetaShardClient,
        bucket: &str,
        key: &str,
        client_id: u64,
        replicas: u32,
        prev_chunk_size: u64,
        exclude_nodes: &mut Vec<NodeId>,
        failovers: &mut usize,
        max_failovers: usize,
        all_created: &mut Vec<ReplicaLoc>,
        blob: &mut BlobMeta,
    ) -> Result<(u64, ChunkStripe, Vec<(ReplicaLoc, UtcpStorageClient)>)> {
        let mut ns = 0u64;
        let t_alloc = std::time::Instant::now();
        let mut stripe = match meta_cli.allocate_stripe(
            bucket,
            key,
            client_id,
            replicas,
            prev_chunk_size,
            exclude_nodes,
        ) {
                Ok(s) => s,
                Err(e) => {
                    Self::cleanup_replicas(all_created);
                    return Err(e);
                }
            };
        ns += t_alloc.elapsed().as_nanos() as u64;
        blob.chunks.push(stripe.clone());

        loop {
            match Self::open_and_create_stripe(&stripe.replicas) {
                Ok((clients, open_ns)) => {
                    ns += open_ns;
                    all_created.extend(stripe.replicas.iter().cloned());
                    return Ok((ns, stripe, clients));
                }
                Err((bad_nodes, e)) => {
                    Self::cleanup_replicas(&stripe.replicas);
                    if *failovers >= max_failovers || bad_nodes.is_empty() {
                        Self::cleanup_replicas(all_created);
                        return Err(e);
                    }
                    *failovers += 1;
                    for nid in bad_nodes {
                        if !exclude_nodes.contains(&nid) {
                            exclude_nodes.push(nid);
                        }
                    }
                    let t_r = std::time::Instant::now();
                    stripe = match meta_cli.replace_last_stripe(
                        bucket,
                        key,
                        client_id,
                        replicas,
                        exclude_nodes,
                    ) {
                        Ok(s) => s,
                        Err(err) => {
                            Self::cleanup_replicas(all_created);
                            return Err(err);
                        }
                    };
                    ns += t_r.elapsed().as_nanos() as u64;
                    if let Some(last) = blob.chunks.last_mut() {
                        *last = stripe.clone();
                    }
                }
            }
        }
    }

    fn open_and_create_stripe(
        replicas: &[ReplicaLoc],
    ) -> std::result::Result<(Vec<(ReplicaLoc, UtcpStorageClient)>, u64), (Vec<NodeId>, XstorError)>
    {
        let t0 = std::time::Instant::now();
        let mut clients = Vec::with_capacity(replicas.len());
        let mut bad = Vec::new();
        let mut last_err = None;
        for rep in replicas {
            let res = UtcpStorageClient::connect(&rep.data_addr, UtcpConfig::default())
                .and_then(|mut cli| {
                    cli.create_chunk(rep.disk_id, rep.chunk_id, rep.version)?;
                    Ok(cli)
                });
            match res {
                Ok(cli) => clients.push((rep.clone(), cli)),
                Err(e) => {
                    bad.push(rep.node_id);
                    last_err = Some(e);
                }
            }
        }
        if bad.is_empty() {
            Ok((clients, t0.elapsed().as_nanos() as u64))
        } else {
            Err((
                bad,
                last_err.unwrap_or_else(|| XstorError::Protocol("create_chunk failed".into())),
            ))
        }
    }

    fn seal_and_sync_stripe(
        clients: &mut [(ReplicaLoc, UtcpStorageClient)],
    ) -> std::result::Result<u64, (usize, Vec<NodeId>, XstorError)> {
        let t0 = std::time::Instant::now();
        let results: Vec<(NodeId, Result<()>)> = std::thread::scope(|s| {
            let mut handles = Vec::with_capacity(clients.len());
            for (rep, cli) in clients.iter_mut() {
                let nid = rep.node_id;
                let disk_id = rep.disk_id;
                let chunk_id = rep.chunk_id;
                handles.push(s.spawn(move || {
                    let r = cli
                        .seal_chunk(disk_id, chunk_id)
                        .and_then(|_| cli.sync());
                    (nid, r)
                }));
            }
            handles
                .into_iter()
                .map(|h| {
                    h.join().unwrap_or_else(|_| {
                        (
                            u32::MAX,
                            Err(XstorError::Protocol("replica seal thread panicked".into())),
                        )
                    })
                })
                .collect()
        });
        let mut ok_cnt = 0usize;
        let mut bad = Vec::new();
        let mut last_err = None;
        for (nid, r) in results {
            match r {
                Ok(()) => ok_cnt += 1,
                Err(e) => {
                    if nid != u32::MAX {
                        bad.push(nid);
                    }
                    last_err = Some(e);
                }
            }
        }
        if bad.is_empty() {
            Ok(t0.elapsed().as_nanos() as u64)
        } else {
            Err((
                ok_cnt,
                bad,
                last_err.unwrap_or_else(|| XstorError::Protocol("seal_chunk failed".into())),
            ))
        }
    }

    fn cleanup_replicas(replicas: &[ReplicaLoc]) {
        for rep in replicas {
            if let Ok(mut cli) = UtcpStorageClient::connect(&rep.data_addr, UtcpConfig::default()) {
                let _ = cli.delete_chunk(rep.disk_id, rep.chunk_id);
            }
        }
    }

    /// For an `Open` (actively written) Blob, query the tail chunk's live length directly from
    /// a healthy D-Server replica (`stat_chunk`) so Tailing Reads incur ZERO Meta-Shard QPS!
    fn resolve_live_open_blob(blob: &mut BlobMeta) {
        if blob.state != BlobState::Open {
            return;
        }
        if let Some(tail) = blob.chunks.last_mut() {
            for rep in &tail.replicas {
                if let Ok(mut cli) =
                    UtcpStorageClient::connect(&rep.data_addr, UtcpConfig::default())
                {
                    if let Ok((_, _, live_sz)) = cli.stat_chunk(rep.disk_id, rep.chunk_id) {
                        if live_sz > tail.size {
                            tail.size = live_sz;
                        }
                        break;
                    }
                }
            }
        }
        let mut off = 0u64;
        for c in &mut blob.chunks {
            c.offset = off;
            off += c.size;
        }
        blob.size = off;
    }

    /// Stream an entire Multi-Chunk Blob directly to any `Write` sink (e.g. HTTP download)
    /// in 256 KiB blocks with O(1) memory footprint and per-stripe replica failover.
    /// Returns `(bytes_sent, storage_read_ms)`.
    pub fn stream_blob_to_writer<W, F>(
        &self,
        bucket: &str,
        key: &str,
        on_header: F,
        writer: &mut W,
    ) -> Result<(u64, f64)>
    where
        W: std::io::Write,
        F: FnOnce(&mut W, u64) -> std::io::Result<()>,
    {
        let t_meta = std::time::Instant::now();
        let (meta_cli, mut blob) =
            self.call_meta_with_failover(bucket, key, |cli| cli.get_blob(bucket, key))?;
        Self::resolve_live_open_blob(&mut blob);
        let mut storage_ns = t_meta.elapsed().as_nanos() as u64;

        on_header(writer, blob.size)?;

        let mut total_sent = 0u64;
        const BLOCK: usize = 256 * 1024;
        for stripe in &blob.chunks {
            if stripe.size == 0 {
                continue;
            }
            // Mid-stripe resumable replica failover: if a replica dies mid-download at offset `pos`,
            // report bad chunk and seamlessly resume from the next healthy replica at `pos`!
            let mut pos = 0u64;
            let n_rep = stripe.replicas.len();
            let start_rep = if n_rep > 0 {
                self.read_rr.fetch_add(1, Ordering::Relaxed) % n_rep
            } else {
                0
            };
            let mut tried = 0usize;
            let mut active: Option<(ReplicaLoc, UtcpStorageClient)> = None;
            let mut last_err: Option<XstorError> = None;
            while pos < stripe.size {
                if active.is_none() {
                    while tried < n_rep {
                        let cand = &stripe.replicas[(start_rep + tried) % n_rep];
                        tried += 1;
                        match UtcpStorageClient::connect(&cand.data_addr, UtcpConfig::default()) {
                            Ok(cli) => {
                                active = Some((cand.clone(), cli));
                                break;
                            }
                            Err(e) => {
                                let _ = meta_cli.report_bad_chunk(
                                    bucket,
                                    key,
                                    stripe.chunk_index,
                                    cand.node_id,
                                    cand.disk_id,
                                );
                                last_err = Some(e);
                            }
                        }
                    }
                    if active.is_none() {
                        return Err(last_err.unwrap_or_else(|| {
                            XstorError::Protocol("no healthy replicas during stream read".into())
                        }));
                    }
                }
                let (rep, cli) = active.as_mut().unwrap();
                let step = ((stripe.size - pos) as usize).min(BLOCK);
                let t_r = std::time::Instant::now();
                match cli.read_chunk(rep.disk_id, rep.chunk_id, pos, step) {
                    Ok(chunk) => {
                        storage_ns += t_r.elapsed().as_nanos() as u64;
                        if chunk.is_empty() {
                            break;
                        }
                        writer.write_all(&chunk)?;
                        pos += chunk.len() as u64;
                        total_sent += chunk.len() as u64;
                    }
                    Err(e) => {
                        let _ = meta_cli.report_bad_chunk(
                            bucket,
                            key,
                            stripe.chunk_index,
                            rep.node_id,
                            rep.disk_id,
                        );
                        last_err = Some(e);
                        active = None; // Switch to next healthy replica & resume at `pos`!
                    }
                }
            }
        }
        writer.flush()?;
        Ok((total_sent, storage_ns as f64 / 1_000_000.0))
    }

    /// Read a byte range `[offset, offset + len)` seamlessly spanning 1..N `ChunkStripe`s
    /// with per-stripe replica failover and async `ReportBadChunk`.
    pub fn range_read(
        &self,
        bucket: &str,
        key: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>> {
        let (meta_cli, mut blob) =
            self.call_meta_with_failover(bucket, key, |cli| cli.get_blob(bucket, key))?;
        Self::resolve_live_open_blob(&mut blob);

        let read_len = if len == 0 {
            (blob.size.saturating_sub(offset)) as usize
        } else {
            len.min(blob.size.saturating_sub(offset) as usize)
        };
        if read_len == 0 {
            return Ok(Vec::new());
        }

        let req_end = offset + read_len as u64;
        let mut out = Vec::with_capacity(read_len);

        for stripe in &blob.chunks {
            let s_start = stripe.offset;
            let s_end = stripe.offset + stripe.size;
            if s_end <= offset || s_start >= req_end {
                continue;
            }
            let local_start = offset.saturating_sub(s_start);
            let local_end = req_end.min(s_end) - s_start;
            let want = (local_end - local_start) as usize;

            let mut last_err = None;
            let mut got = None;
            let n_rep = stripe.replicas.len();
            let start_idx = if n_rep > 0 {
                self.read_rr.fetch_add(1, Ordering::Relaxed) % n_rep
            } else {
                0
            };
            for step_i in 0..n_rep {
                let rep = &stripe.replicas[(start_idx + step_i) % n_rep];
                match self.read_from_replica(rep, local_start, want) {
                    Ok(bytes) => {
                        got = Some(bytes);
                        break;
                    }
                    Err(e) => {
                        let _ = meta_cli.report_bad_chunk(
                            bucket,
                            key,
                            stripe.chunk_index,
                            rep.node_id,
                            rep.disk_id,
                        );
                        last_err = Some(e);
                    }
                }
            }
            match got {
                Some(bytes) => out.extend_from_slice(&bytes),
                None => {
                    return Err(last_err
                        .unwrap_or_else(|| XstorError::Protocol("no healthy replicas".into())));
                }
            }
        }
        Ok(out)
    }

    /// Read the entire Blob payload.
    pub fn get_blob(&self, bucket: &str, key: &str) -> Result<Vec<u8>> {
        self.range_read(bucket, key, 0, 0)
    }

    pub fn stat_blob(&self, bucket: &str, key: &str) -> Result<BlobMeta> {
        let (_, meta) =
            self.call_meta_with_failover(bucket, key, |cli| cli.get_blob(bucket, key))?;
        Ok(meta)
    }

    /// Ordered prefix listing across all Meta-Shards.
    pub fn list_prefix(&self, bucket: &str, prefix: &str, limit: u32) -> Result<Vec<BlobMeta>> {
        let shards = self.view.read().unwrap().meta_shards.clone();
        let mut results = Vec::new();
        for ms in &shards {
            let cli = MetaShardClient::with_peers(&ms.leader_addr, &ms.peer_addrs);
            if let Ok(mut part) = cli.list_prefix(bucket, prefix, limit) {
                results.append(&mut part);
            }
        }
        results.sort_by(|a, b| a.key.cmp(&b.key));
        results.truncate(limit as usize);
        Ok(results)
    }

    /// Production-safe O(1) Async Blob Delete (ZERO D-Server / CS I/O on foreground path!):
    /// - Moves the Blob into Meta-Shard's persistent Trash / Tombstone queue (`expire_at = now + trash_ttl_ms`).
    /// - Immune to CS failures, network stalls, and multi-thousand-chunk tail latency (< 1ms!).
    /// - Background `Custodian` asynchronously rate-limit deletes physical chunks AFTER TTL expires.
    pub fn delete_blob(&self, bucket: &str, key: &str) -> Result<()> {
        self.delete_blob_with_options(bucket, key, false)
    }

    /// Delete a Blob bypassing the Trash retention TTL (`skip_trash = true`), still executing
    /// physical chunk deletion asynchronously via `Custodian` (zero foreground CS I/O!).
    pub fn delete_blob_with_options(
        &self,
        bucket: &str,
        key: &str,
        skip_trash: bool,
    ) -> Result<()> {
        let req_seq = self.alloc_req_seq();
        self.call_meta_with_failover(bucket, key, |cli| {
            cli.delete_blob_with_options(bucket, key, skip_trash, self.client_id, req_seq)
        })?;
        Ok(())
    }

    /// List soft-deleted Blobs currently in the Trash / Recycle Bin across all Meta-Shards.
    pub fn list_trash(
        &self,
        bucket: &str,
        prefix: &str,
        limit: u32,
    ) -> Result<Vec<crate::types::TrashBlobInfo>> {
        let shards = self.view.read().unwrap().meta_shards.clone();
        let mut results = Vec::new();
        for ms in &shards {
            let cli = MetaShardClient::with_peers(&ms.leader_addr, &ms.peer_addrs);
            if let Ok(mut part) = cli.list_trash(bucket, prefix, limit) {
                results.append(&mut part);
            }
        }
        results.sort_by(|a, b| b.deleted_at_ms.cmp(&a.deleted_at_ms));
        results.truncate(limit as usize);
        Ok(results)
    }

    /// Atomically restore a soft-deleted Blob from the Trash back into the active namespace
    /// (O(1) zero-copy! Pass `trash_id = 0` to restore the most recently deleted version of `bucket/key`).
    pub fn restore_blob(
        &self,
        bucket: &str,
        key: &str,
        trash_id: u64,
        overwrite: bool,
    ) -> Result<BlobMeta> {
        let req_seq = self.alloc_req_seq();
        let (_, meta) = self.call_meta_with_failover(bucket, key, |cli| {
            cli.restore_trash_idempotent(
                bucket,
                key,
                trash_id,
                overwrite,
                self.client_id,
                req_seq,
            )
        })?;
        Ok(meta)
    }

    fn read_from_replica(&self, rep: &ReplicaLoc, offset: u64, total_len: usize) -> Result<Vec<u8>> {
        self.with_ds_conn(&rep.data_addr, |cli| {
            let mut out = Vec::with_capacity(total_len);
            let mut pos = 0usize;
            while pos < total_len {
                let step = (total_len - pos).min(256 * 1024);
                let chunk =
                    cli.read_chunk(rep.disk_id, rep.chunk_id, offset + pos as u64, step)?;
                if chunk.is_empty() {
                    break;
                }
                out.extend_from_slice(&chunk);
                pos += chunk.len();
            }
            if out.len() != total_len {
                return Err(XstorError::Protocol(format!(
                    "short read from replica ({}, {}): got {}, expected {}",
                    rep.node_id,
                    rep.disk_id,
                    out.len(),
                    total_len
                )));
            }
            Ok(out)
        })
    }

    /// Same-shard atomic zero-copy Blob Rename (ordered dual-lock across 32 FSM buckets).
    pub fn rename_blob(
        &self,
        bucket: &str,
        src_key: &str,
        dst_key: &str,
        overwrite: bool,
    ) -> Result<()> {
        let src_fk = BlobMeta::full_key(bucket, src_key);
        let dst_fk = BlobMeta::full_key(bucket, dst_key);
        let (src_shard, src_cli) = {
            let v = self.view.read().unwrap();
            let s1 = v
                .meta_shards
                .iter()
                .find(|m| {
                    src_fk.as_str() >= m.start_key.as_str()
                        && (m.end_key.is_empty() || src_fk.as_str() < m.end_key.as_str())
                })
                .ok_or_else(|| XstorError::Protocol("no meta shard for src key".into()))?;
            let s2 = v
                .meta_shards
                .iter()
                .find(|m| {
                    dst_fk.as_str() >= m.start_key.as_str()
                        && (m.end_key.is_empty() || dst_fk.as_str() < m.end_key.as_str())
                })
                .ok_or_else(|| XstorError::Protocol("no meta shard for dst key".into()))?;
            if s1.shard_id != s2.shard_id {
                return Err(XstorError::Protocol(format!(
                    "CROSS_SHARD_RENAME_UNSUPPORTED: src (shard{}) and dst (shard{}) are on different Meta-Shards",
                    s1.shard_id, s2.shard_id
                )));
            }
            (
                s1.shard_id,
                MetaShardClient::with_peers(&s1.leader_addr, &s1.peer_addrs),
            )
        };
        let req_seq = self.alloc_req_seq();
        let _ = src_shard;
        src_cli.rename_blob_idempotent(bucket, src_key, dst_key, overwrite, self.client_id, req_seq)
    }
}

/// Colossus-style Append-Only Blob Writer (`Open`-visible, supports `append` + `flush` for
/// live Tailing Reads before `seal`).
pub struct BlobAppendWriter {
    meta_cli: MetaShardClient,
    next_req_seq: Arc<AtomicU64>,
    bucket: String,
    key: String,
    client_id: u64,
    replicas: u32,
    chunk_size: u64,
    clients: Vec<(ReplicaLoc, UtcpStorageClient)>,
    stripe_sizes: Vec<u64>,
    cur_stripe_bytes: u64,
    total_written: u64,
    sealed: bool,
}

impl BlobAppendWriter {
    pub fn append(&mut self, mut data: &[u8]) -> Result<()> {
        if self.sealed {
            return Err(XstorError::Protocol("cannot append to a sealed blob".into()));
        }
        while !data.is_empty() {
            if self.cur_stripe_bytes >= self.chunk_size {
                let _ = BlobClient::seal_and_sync_stripe(&mut self.clients);
                let prev_sz = self.cur_stripe_bytes;
                self.stripe_sizes.push(prev_sz);
                let seq = self.next_req_seq.fetch_add(1, Ordering::Relaxed);
                let next = self.meta_cli.allocate_stripe_idempotent(
                    &self.bucket,
                    &self.key,
                    self.client_id,
                    seq,
                    self.replicas,
                    prev_sz,
                    &[],
                )?;
                let (c, _) = BlobClient::open_and_create_stripe(&next.replicas)
                    .map_err(|(_, e)| e)?;
                self.clients = c;
                self.cur_stripe_bytes = 0;
            }
            let room = (self.chunk_size - self.cur_stripe_bytes) as usize;
            let step = data.len().min(room).min(256 * 1024);
            let part = &data[..step];
            std::thread::scope(|s| -> Result<()> {
                let mut handles = Vec::with_capacity(self.clients.len());
                for (rep, cli) in &mut self.clients {
                    let d = rep.disk_id;
                    let c = rep.chunk_id;
                    handles.push(s.spawn(move || cli.append_chunk(d, c, part)));
                }
                for h in handles {
                    h.join()
                        .map_err(|_| XstorError::Protocol("append thread panicked".into()))??;
                }
                Ok(())
            })?;
            self.cur_stripe_bytes += step as u64;
            self.total_written += step as u64;
            data = &data[step..];
        }
        Ok(())
    }

    /// Sync all active D-Server replicas — ZERO Meta-Shard RPCs!
    /// Concurrent readers query D-Server `stat_chunk` directly for live Tailing Reads.
    pub fn flush(&mut self) -> Result<u64> {
        if self.sealed {
            return Ok(self.total_written);
        }
        std::thread::scope(|s| -> Result<()> {
            let mut handles = Vec::with_capacity(self.clients.len());
            for (_, cli) in &mut self.clients {
                handles.push(s.spawn(move || cli.sync()));
            }
            for h in handles {
                h.join()
                    .map_err(|_| XstorError::Protocol("flush thread panicked".into()))??;
            }
            Ok(())
        })?;
        Ok(self.total_written)
    }

    /// Seal the final stripe and transition the blob from `Open` -> `Committed` (immutable).
    pub fn seal(mut self) -> Result<u64> {
        if !self.sealed {
            let _ = BlobClient::seal_and_sync_stripe(&mut self.clients);
            let mut sizes = self.stripe_sizes.clone();
            sizes.push(self.cur_stripe_bytes);
            let seq = self.next_req_seq.fetch_add(1, Ordering::Relaxed);
            self.meta_cli.commit_blob_idempotent(
                &self.bucket,
                &self.key,
                self.client_id,
                seq,
                self.total_written,
                &sizes,
            )?;
            self.sealed = true;
        }
        Ok(self.total_written)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use xstor_core::DiskSpec;
    use xstor_engine::MultiDiskStore;
    use xstor_utcp::UtcpStorageServer;

    use crate::custodian::{CustodianConfig, CustodianService};
    use crate::meta::MetaShardServer;
    use crate::root::RootServer;
    use crate::types::DiskInfo;

    #[test]
    fn test_distributed_cluster_multi_chunk_striping_and_custodian_repair() {
        let pid = std::process::id();
        let base_port = 19100 + (pid % 1000) as u16;
        let root_addr = format!("127.0.0.1:{}", base_port);
        let meta_addr = format!("127.0.0.1:{}", base_port + 1);

        let root_srv =
            Arc::new(RootServer::new(root_addr.clone(), vec![root_addr.clone()], None).unwrap());
        let root_stop = root_srv.stop_handle();
        let r_clone = Arc::clone(&root_srv);
        let r_h = std::thread::spawn(move || {
            let _ = r_clone.serve();
        });

        let mut d_stops = Vec::new();
        let mut d_handles = Vec::new();
        let mut temp_imgs = Vec::new();
        let root_cli = RootClient::new(&root_addr);
        std::thread::sleep(std::time::Duration::from_millis(30));

        for node_id in 1..=4u32 {
            let img = format!("/tmp/xstor_cluster_test_n{}_{}.img", node_id, pid);
            let _ = std::fs::remove_file(&img);
            temp_imgs.push(img.clone());
            let spec =
                DiskSpec::parse_cli(0, &format!("iouring:{}:32", img), 2, 32, false, true).unwrap();
            let md = Arc::new(MultiDiskStore::open(vec![spec]).unwrap());
            let srv =
                UtcpStorageServer::bind_multi("127.0.0.1:0", md, UtcpConfig::default()).unwrap();
            let d_addr = srv.local_addr().unwrap().to_string();
            d_stops.push(srv.stop_handle());
            d_handles.push(std::thread::spawn(move || {
                let _ = srv.serve();
            }));

            root_cli
                .register_disk(&DiskInfo {
                    node_id,
                    rack: format!("rack-{}", node_id),
                    data_addr: d_addr,
                    disk_id: 0,
                    profile: "raw-uring".into(),
                    capacity_bytes: 32 * 1024 * 1024,
                    free_bytes: 32 * 1024 * 1024,
                    alive: true,
                    last_heartbeat_ms: 0,
                    role: crate::types::DiskRole::Any,
                })
                .unwrap();
        }

        let meta_srv = Arc::new(
            MetaShardServer::new(
                0,
                meta_addr.clone(),
                "".into(),
                "".into(),
                vec![meta_addr.clone()],
                root_addr.clone(),
                None,
            )
            .unwrap(),
        );
        let meta_stop = meta_srv.stop_handle();
        let m_clone = Arc::clone(&meta_srv);
        let m_h = std::thread::spawn(move || {
            let _ = m_clone.serve();
        });
        std::thread::sleep(std::time::Duration::from_millis(30));

        // Use 64 KiB chunk size in unit test to exercise 3-chunk striping on a 160 KiB blob!
        let client = BlobClient::connect_with_chunk_size(&root_addr, 3, 64 * 1024).unwrap();
        let payload: Vec<u8> = (0..160 * 1024).map(|i| (i * 13 + 7) as u8).collect();
        let meta = client
            .put_blob("ai-ckpt", "step-001/weights.bin", &payload)
            .unwrap();
        assert_eq!(meta.chunks.len(), 3);
        assert_eq!(meta.chunks[0].size, 64 * 1024);
        assert_eq!(meta.chunks[1].size, 64 * 1024);
        assert_eq!(meta.chunks[2].size, 32 * 1024);
        assert_eq!(
            client.get_blob("ai-ckpt", "step-001/weights.bin").unwrap(),
            payload
        );
        // Cross-stripe RangeRead spanning chunks 0, 1, and 2!
        assert_eq!(
            client
                .range_read("ai-ckpt", "step-001/weights.bin", 60 * 1024, 72 * 1024)
                .unwrap(),
            payload[60 * 1024..132 * 1024]
        );
        assert_eq!(client.list_prefix("ai-ckpt", "step-", 10).unwrap().len(), 1);

        // Inject failure on chunk 0's replica[0] -> Custodian repairs all affected stripes!
        let dead_rep = meta.chunks[0].replicas[0].clone();
        root_cli
            .mark_disk_dead(dead_rep.node_id, dead_rep.disk_id)
            .unwrap();

        let custodian = CustodianService::new(CustodianConfig {
            root_addr: root_addr.clone(),
            ..CustodianConfig::default()
        });
        let repaired = custodian.run_once().unwrap();
        assert!(repaired >= 1);

        let updated = client
            .stat_blob("ai-ckpt", "step-001/weights.bin")
            .unwrap();
        assert_eq!(updated.chunks.len(), 3);
        for c in &updated.chunks {
            assert_eq!(c.replicas.len(), 3);
            assert!(c.replicas.iter().all(|r| r.node_id != dead_rep.node_id));
        }
        assert_eq!(
            client.get_blob("ai-ckpt", "step-001/weights.bin").unwrap(),
            payload
        );

        meta_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        root_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for s in d_stops {
            s.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let _ = m_h.join();
        let _ = r_h.join();
        for h in d_handles {
            let _ = h.join();
        }
        for p in temp_imgs {
            let _ = std::fs::remove_file(p);
        }
    }

    #[test]
    fn test_mid_upload_node_crash_early_seal_and_blacklist_failover() {
        let pid = std::process::id();
        let base_port = 19200 + (pid % 1000) as u16;
        let root_addr = format!("127.0.0.1:{}", base_port);
        let meta_addr = format!("127.0.0.1:{}", base_port + 1);

        let root_srv =
            Arc::new(RootServer::new(root_addr.clone(), vec![root_addr.clone()], None).unwrap());
        let root_stop = root_srv.stop_handle();
        let r_clone = Arc::clone(&root_srv);
        let r_h = std::thread::spawn(move || {
            let _ = r_clone.serve();
        });

        let mut d_stops = Vec::new();
        let mut d_handles = Vec::new();
        let mut temp_imgs = Vec::new();
        let root_cli = RootClient::new(&root_addr);
        std::thread::sleep(std::time::Duration::from_millis(30));

        for node_id in 1..=4u32 {
            let img = format!("/tmp/xstor_failover_test_n{}_{}.img", node_id, pid);
            let _ = std::fs::remove_file(&img);
            temp_imgs.push(img.clone());
            let spec =
                DiskSpec::parse_cli(0, &format!("iouring:{}:32", img), 2, 32, false, true).unwrap();
            let md = Arc::new(MultiDiskStore::open(vec![spec]).unwrap());
            let srv =
                UtcpStorageServer::bind_multi("127.0.0.1:0", md, UtcpConfig::default()).unwrap();
            let d_addr = srv.local_addr().unwrap().to_string();
            d_stops.push(srv.stop_handle());
            d_handles.push(std::thread::spawn(move || {
                let _ = srv.serve();
            }));

            root_cli
                .register_disk(&DiskInfo {
                    node_id,
                    rack: format!("rack-{}", node_id),
                    data_addr: d_addr,
                    disk_id: 0,
                    profile: "raw-uring".into(),
                    capacity_bytes: 32 * 1024 * 1024,
                    free_bytes: 32 * 1024 * 1024,
                    alive: true,
                    last_heartbeat_ms: 0,
                    role: crate::types::DiskRole::Any,
                })
                .unwrap();
        }

        let meta_srv = Arc::new(
            MetaShardServer::new(
                0,
                meta_addr.clone(),
                "".into(),
                "".into(),
                vec![meta_addr.clone()],
                root_addr.clone(),
                None,
            )
            .unwrap(),
        );
        let meta_stop = meta_srv.stop_handle();
        let m_clone = Arc::clone(&meta_srv);
        let m_h = std::thread::spawn(move || {
            let _ = m_clone.serve();
        });
        std::thread::sleep(std::time::Duration::from_millis(30));

        // Custom reader that kills node1 RIGHT AFTER the first 256 KiB block is read,
        // simulating a D-Server crash mid-upload of a 1 MiB blob (512 KiB stripe size)!
        struct CrashMidStreamReader {
            data: Vec<u8>,
            pos: usize,
            crashed: bool,
            kill_handle: Arc<std::sync::atomic::AtomicBool>,
        }
        impl std::io::Read for CrashMidStreamReader {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if !self.crashed && self.pos >= 256 * 1024 {
                    self.crashed = true;
                    // Kill node1 mid-upload of Chunk #0!
                    self.kill_handle
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                    std::thread::sleep(std::time::Duration::from_millis(40));
                }
                if self.pos >= self.data.len() {
                    return Ok(0);
                }
                let n = (self.data.len() - self.pos).min(buf.len());
                buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
                self.pos += n;
                Ok(n)
            }
        }

        let payload: Vec<u8> = (0..768 * 1024).map(|i| (i * 29 + 11) as u8).collect();
        let mut reader = CrashMidStreamReader {
            data: payload.clone(),
            pos: 0,
            crashed: false,
            kill_handle: Arc::clone(&d_stops[0]), // node1
        };

        let client = BlobClient::connect_with_chunk_size(&root_addr, 3, 512 * 1024).unwrap();
        let (meta, _) = client
            .put_blob_from_reader("checkpoints", "crash-resilient.bin", &mut reader)
            .expect("upload MUST succeed via Early Seal + Blacklist Chunk Failover!");

        // 1. Chunk #0 must have been early-sealed at 256 KiB (not 512 KiB)!
        assert!(meta.chunks.len() >= 2);
        assert_eq!(meta.chunks[0].size, 256 * 1024);
        // 2. Subsequent chunks must exclude node1 via client blacklist!
        for c in &meta.chunks[1..] {
            assert!(
                c.replicas.iter().all(|r| r.node_id != 1),
                "new stripe should avoid blacklisted node1: {:?}",
                c.replicas
            );
        }
        // 3. Single client must NOT have marked node1 globally DEAD in Root!
        let view = root_cli.get_cluster_view().unwrap();
        let node1_disk = view.disks.iter().find(|d| d.node_id == 1).unwrap();
        assert!(
            node1_disk.alive,
            "single client must NOT mark node1 globally DEAD"
        );
        // 4. Full readback across early-sealed Chunk #0 + failover Chunks must be bit-exact!
        let got = client
            .get_blob("checkpoints", "crash-resilient.bin")
            .unwrap();
        assert_eq!(got, payload);

        meta_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        root_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for s in d_stops {
            s.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let _ = m_h.join();
        let _ = r_h.join();
        for h in d_handles {
            let _ = h.join();
        }
        for p in temp_imgs {
            let _ = std::fs::remove_file(p);
        }
    }

    #[test]
    fn test_client_session_lease_single_writer_and_expiry_takeover() {
        let pid = std::process::id();
        let base_port = 19300 + (pid % 1000) as u16;
        let root_addr = format!("127.0.0.1:{}", base_port);
        let meta_addr = format!("127.0.0.1:{}", base_port + 1);

        let root_srv =
            Arc::new(RootServer::new(root_addr.clone(), vec![root_addr.clone()], None).unwrap());
        let root_stop = root_srv.stop_handle();
        let r_clone = Arc::clone(&root_srv);
        let r_h = std::thread::spawn(move || {
            let _ = r_clone.serve();
        });

        let root_cli = RootClient::new(&root_addr);
        std::thread::sleep(std::time::Duration::from_millis(30));
        for node_id in 1..=3u32 {
            root_cli
                .register_disk(&DiskInfo {
                    node_id,
                    rack: format!("rack-{}", node_id),
                    data_addr: format!("127.0.0.1:{}", 29000 + node_id),
                    disk_id: 0,
                    profile: "raw-uring".into(),
                    capacity_bytes: 32 * 1024 * 1024,
                    free_bytes: 32 * 1024 * 1024,
                    alive: true,
                    last_heartbeat_ms: 0,
                    role: crate::types::DiskRole::Any,
                })
                .unwrap();
        }

        let meta_srv = Arc::new(
            MetaShardServer::new(
                0,
                meta_addr.clone(),
                "".into(),
                "".into(),
                vec![meta_addr.clone()],
                root_addr.clone(),
                None,
            )
            .unwrap(),
        );
        let meta_stop = meta_srv.stop_handle();
        let m_clone = Arc::clone(&meta_srv);
        let m_h = std::thread::spawn(move || {
            let _ = m_clone.serve();
        });
        std::thread::sleep(std::time::Duration::from_millis(30));

        let meta_cli = MetaShardClient::new(&meta_addr);

        // 1. Client 1001 acquires write lease (TTL = 400ms) on "ai/model.bin".
        let _b1 = meta_cli
            .create_blob("ai", "model.bin", 3, 64 * 1024, 1001, 400, "")
            .expect("client 1001 should acquire lease");

        // 2. Client 2002 attempts concurrent CreateBlob on the same key -> MUST fail with LEASE_CONFLICT!
        let conflict = meta_cli.create_blob("ai", "model.bin", 3, 64 * 1024, 2002, 400, "");
        assert!(conflict.is_err());
        assert!(
            conflict.unwrap_err().to_string().contains("LEASE_CONFLICT"),
            "concurrent writer must be rejected with LEASE_CONFLICT"
        );

        // 3. Client 2002 also cannot CommitBlob while Client 1001 owns the lease (STALE_LEASE).
        let bad_commit = meta_cli.commit_blob("ai", "model.bin", 2002, 128, &[128]);
        assert!(bad_commit.is_err());

        // 4. Wait for Client 1001's 400ms Session Lease to expire (simulating Client 1001 crash).
        std::thread::sleep(std::time::Duration::from_millis(450));

        // 5. Client 2002 now seamlessly takes over the expired lease and commits!
        let _b2 = meta_cli
            .create_blob("ai", "model.bin", 3, 64 * 1024, 2002, 5000, "")
            .expect("client 2002 should take over after client 1001 lease expires");
        meta_cli
            .commit_blob("ai", "model.bin", 2002, 4096, &[4096])
            .expect("client 2002 commit should succeed");

        // 6. Verify deduplicated ReplicaSet dictionary stayed at 1 unique placement across all calls!
        assert_eq!(meta_srv.replica_set_count(), 1);

        meta_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        root_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let _ = m_h.join();
        let _ = r_h.join();
    }

    #[test]
    fn test_append_only_tailing_read_and_storage_profile_affinity() {
        let pid = std::process::id();
        let base_port = 19400 + (pid % 1000) as u16;
        let root_addr = format!("127.0.0.1:{}", base_port);
        let meta_addr = format!("127.0.0.1:{}", base_port + 1);

        let root_srv =
            Arc::new(RootServer::new(root_addr.clone(), vec![root_addr.clone()], None).unwrap());
        let root_stop = root_srv.stop_handle();
        let r_clone = Arc::clone(&root_srv);
        let r_h = std::thread::spawn(move || {
            let _ = r_clone.serve();
        });

        let mut d_stops = Vec::new();
        let mut d_handles = Vec::new();
        let mut temp_imgs = Vec::new();
        let root_cli = RootClient::new(&root_addr);
        std::thread::sleep(std::time::Duration::from_millis(30));

        // 4 nodes, each with 2 heterogeneous disks: disk0 = raw-uring, disk1 = spdk-nvme!
        for node_id in 1..=4u32 {
            let img0 = format!("/tmp/xstor_prof_n{}_d0_{}.img", node_id, pid);
            let img1 = format!("/tmp/xstor_prof_n{}_d1_{}.img", node_id, pid);
            let _ = std::fs::remove_file(&img0);
            let _ = std::fs::remove_file(&img1);
            temp_imgs.push(img0.clone());
            temp_imgs.push(img1.clone());

            let s0 = DiskSpec::parse_cli(0, &format!("iouring:{}:32", img0), 2, 32, false, true).unwrap();
            let s1 = DiskSpec::parse_cli(1, &format!("spdk:{}:32", img1), 2, 32, false, true).unwrap();
            let md = Arc::new(MultiDiskStore::open(vec![s0, s1]).unwrap());
            let srv =
                UtcpStorageServer::bind_multi("127.0.0.1:0", md, UtcpConfig::default()).unwrap();
            let d_addr = srv.local_addr().unwrap().to_string();
            d_stops.push(srv.stop_handle());
            d_handles.push(std::thread::spawn(move || {
                let _ = srv.serve();
            }));

            for (disk_id, prof) in [(0u32, "raw-uring (Path A)"), (1u32, "spdk-nvme (Path B)")] {
                root_cli
                    .register_disk(&DiskInfo {
                        node_id,
                        rack: format!("rack-{}", node_id),
                        data_addr: d_addr.clone(),
                        disk_id,
                        profile: prof.into(),
                        capacity_bytes: 32 * 1024 * 1024,
                        free_bytes: 32 * 1024 * 1024,
                        alive: true,
                        last_heartbeat_ms: 0,
                        role: crate::types::DiskRole::Any,
                    })
                    .unwrap();
            }
        }

        let meta_srv = Arc::new(
            MetaShardServer::new(
                0,
                meta_addr.clone(),
                "".into(),
                "".into(),
                vec![meta_addr.clone()],
                root_addr.clone(),
                None,
            )
            .unwrap(),
        );
        let meta_stop = meta_srv.stop_handle();
        let m_clone = Arc::clone(&meta_srv);
        let m_h = std::thread::spawn(move || {
            let _ = m_clone.serve();
        });
        std::thread::sleep(std::time::Duration::from_millis(30));

        let writer_cli = BlobClient::connect(&root_addr, 3).unwrap();
        let reader_cli = BlobClient::connect(&root_addr, 3).unwrap();

        // 1. Open an Append-Only Blob pinned strictly to "spdk-nvme" (disk1 on every node!).
        let mut w = writer_cli.open_append("wal", "db-01.log", "spdk-nvme").unwrap();

        // Immediately visible as Open (size=0) BEFORE any Commit/Seal!
        let st0 = reader_cli.stat_blob("wal", "db-01.log").unwrap();
        assert_eq!(st0.state, BlobState::Open);
        assert_eq!(st0.storage_profile, "spdk-nvme");
        assert!(
            st0.chunks[0].replicas.iter().all(|r| r.disk_id == 1),
            "spdk-nvme affinity must place ALL 3 replicas strictly on disk1 (spdk-nvme)!"
        );

        // 2. Append part1 + flush (ZERO Meta-Shard RPCs!) -> reader queries D-Server stat_chunk
        //    directly and reads part1 BEFORE seal()!
        let part1 = b"WAL-RECORD-001: BEGIN TXN; ";
        w.append(part1).unwrap();
        w.flush().unwrap();
        assert_eq!(reader_cli.get_blob("wal", "db-01.log").unwrap(), part1);

        // 3. Append part2 + seal -> reader sees part1 + part2 and state == Committed!
        let part2 = b"WAL-RECORD-002: COMMIT TXN; ";
        w.append(part2).unwrap();
        w.seal().unwrap();
        let st_final = reader_cli.stat_blob("wal", "db-01.log").unwrap();
        assert_eq!(st_final.state, BlobState::Committed);
        assert_eq!(st_final.chunks.len(), 1);
        let mut expected = part1.to_vec();
        expected.extend_from_slice(part2);
        assert_eq!(reader_cli.get_blob("wal", "db-01.log").unwrap(), expected);

        // 4. Reopen the sealed Committed blob for append -> MUST allocate a brand-new Chunk #1
        //    without mutating sealed Chunk #0!
        let mut w2 = writer_cli.reopen_append("wal", "db-01.log").unwrap();
        let part3 = b"WAL-RECORD-003: REOPEN APPEND; ";
        w2.append(part3).unwrap();
        w2.flush().unwrap();
        expected.extend_from_slice(part3);
        assert_eq!(reader_cli.get_blob("wal", "db-01.log").unwrap(), expected);

        // 5. ForceOpen by a NEW client (writer_cli_b) while writer_cli's lease is STILL ACTIVE!
        //    - Seals Chunk #1 on D-Server replicas (fencing w2 immediately!)
        //    - Finalizes Chunk #1's length in Meta-Shard and allocates brand-new Chunk #2!
        let writer_cli_b = BlobClient::connect(&root_addr, 3).unwrap();
        // Normal reopen without force MUST fail with LEASE_CONFLICT!
        assert!(writer_cli_b.reopen_append("wal", "db-01.log").is_err());

        let mut w3 = writer_cli_b.force_open_append("wal", "db-01.log").unwrap();

        // Old writer w2 MUST NOW FAIL on its very next append (fenced by D-Server ChunkSealed)!
        assert!(
            w2.append(b"ZOMBIE-WRITE-MUST-FAIL").is_err(),
            "old writer must be fenced out after ForceOpen!"
        );

        // New writer w3 seamlessly appends into Chunk #2 and seals!
        let part4 = b"WAL-RECORD-004: FORCE-OPEN TAKEOVER;";
        w3.append(part4).unwrap();
        w3.seal().unwrap();
        expected.extend_from_slice(part4);

        let st_after = reader_cli.stat_blob("wal", "db-01.log").unwrap();
        assert_eq!(st_after.state, BlobState::Committed);
        assert_eq!(st_after.chunks.len(), 3);
        assert!(
            st_after
                .chunks
                .iter()
                .all(|c| c.replicas.iter().all(|r| r.disk_id == 1)),
            "all reopened & force-opened chunks must preserve spdk-nvme affinity!"
        );
        assert_eq!(reader_cli.get_blob("wal", "db-01.log").unwrap(), expected);

        // 6. Lease-Expired Orphan `Open` Blob Auto-Recovery + Instant Repair on Dead Disk:
        //    - A writer with 300ms lease opens `wal/orphan.log`, appends data, flushes, and "crashes"
        //      (drops without `seal()`).
        //    - One replica's disk is marked DEAD.
        //    - After lease expires, `Custodian::run_once()` automatically fences & seals the orphan
        //      `Open` blob to `Committed` AND repairs the dead replica back to 3 healthy replicas!
        let orphan_data = b"ORPHAN-CRASHED-WRITER-DURABLE-BYTES";
        let dead_target = {
            let crash_cli =
                BlobClient::connect_with_options(&root_addr, 3, DEFAULT_CHUNK_SIZE, 300).unwrap();
            let mut ow = crash_cli.open_append("wal", "orphan.log", "spdk-nvme").unwrap();
            ow.append(orphan_data).unwrap();
            ow.flush().unwrap();
            let st_orphan = reader_cli.stat_blob("wal", "orphan.log").unwrap();
            assert_eq!(st_orphan.state, BlobState::Open);
            let rep0 = st_orphan.chunks[0].replicas[0].clone();
            // Simulate writer crash: drop `ow` & `crash_cli` (stops lease renewal) without `seal()`!
            drop(ow);
            drop(crash_cli);
            (rep0.node_id, rep0.disk_id)
        };
        RootClient::new(&root_addr)
            .mark_disk_dead(dead_target.0, dead_target.1)
            .unwrap();
        std::thread::sleep(Duration::from_millis(450));

        let custodian = CustodianService::new(CustodianConfig {
            root_addr: root_addr.clone(),
            scan_interval_ms: 100,
            ..CustodianConfig::default()
        });
        let repaired_cnt = custodian.run_once().unwrap();
        assert_eq!(
            custodian.recovered_open_count(),
            1,
            "Custodian must auto-seal the expired Open blob!"
        );
        assert!(
            repaired_cnt >= 1,
            "Custodian must immediately repair the newly sealed blob's dead replica in the same cycle!"
        );
        let st_recovered = reader_cli.stat_blob("wal", "orphan.log").unwrap();
        assert_eq!(st_recovered.state, BlobState::Committed);
        assert_eq!(st_recovered.size, orphan_data.len() as u64);
        assert!(
            st_recovered.chunks[0]
                .replicas
                .iter()
                .all(|r| (r.node_id, r.disk_id) != dead_target),
            "dead disk replica must be replaced with a healthy node!"
        );
        assert_eq!(
            reader_cli.get_blob("wal", "orphan.log").unwrap(),
            orphan_data
        );

        meta_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        root_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for s in d_stops {
            s.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let _ = m_h.join();
        let _ = r_h.join();
        for h in d_handles {
            let _ = h.join();
        }
        for p in temp_imgs {
            let _ = std::fs::remove_file(p);
        }
    }

    #[test]
    fn test_disk_role_isolation_and_custodian_drain() {
        use std::thread;
        use xstor_core::{DeploymentProfile, EngineConfig, IoBackendKind};

        let pid = std::process::id();
        let base_port = 19700 + (pid % 1000) as u16;
        let root_addr = format!("127.0.0.1:{}", base_port);
        let meta_addr = format!("127.0.0.1:{}", base_port + 1);

        let root_srv = Arc::new(
            RootServer::new(root_addr.clone(), vec![root_addr.clone()], None).expect("start root"),
        );
        let root_stop = root_srv.stop_handle();
        let r_srv = Arc::clone(&root_srv);
        let r_h = thread::spawn(move || {
            let _ = r_srv.serve();
        });
        thread::sleep(Duration::from_millis(80));
        let root_cli = RootClient::new(&root_addr);

        let mut d_stops = Vec::new();
        let mut d_handles = Vec::new();
        let mut temp_imgs = Vec::new();
        let mut node_addrs = Vec::new();

        // 4 nodes, each with:
        // - disk0: role=Data (clean data disk)
        // - disk1: role=Meta (dedicated meta disk; NEVER receives user data!)
        for node_id in 1..=4u32 {
            let p0 = format!("/tmp/xstor_role_n{}_d0_{}.img", node_id, pid);
            let p1 = format!("/tmp/xstor_role_n{}_d1_{}.img", node_id, pid);
            let _ = std::fs::remove_file(&p0);
            let _ = std::fs::remove_file(&p1);
            temp_imgs.push(p0.clone());
            temp_imgs.push(p1.clone());

            let specs = vec![
                DiskSpec {
                    disk_id: 0,
                    profile: DeploymentProfile::Ext4Direct,
                    role: crate::types::DiskRole::Data,
                    config: EngineConfig {
                        device_path: p0,
                        capacity_bytes: 32 * 1024 * 1024,
                        num_shards: 2,
                        backend: IoBackendKind::DirectPosix,
                        direct_io: false,
                        enable_trim: false,
                        ..EngineConfig::default()
                    },
                },
                DiskSpec {
                    disk_id: 1,
                    profile: DeploymentProfile::Ext4Direct,
                    role: crate::types::DiskRole::Meta,
                    config: EngineConfig {
                        device_path: p1,
                        capacity_bytes: 32 * 1024 * 1024,
                        num_shards: 2,
                        backend: IoBackendKind::DirectPosix,
                        direct_io: false,
                        enable_trim: false,
                        ..EngineConfig::default()
                    },
                },
            ];
            let multi = Arc::new(MultiDiskStore::open(specs).unwrap());
            let d_srv = Arc::new(
                UtcpStorageServer::bind_multi("127.0.0.1:0", multi, UtcpConfig::default()).unwrap(),
            );
            let d_addr = d_srv.local_addr().unwrap().to_string();
            node_addrs.push(d_addr.clone());
            d_stops.push(d_srv.stop_handle());
            d_handles.push(thread::spawn(move || {
                let _ = d_srv.serve();
            }));

            for (did, role) in [(0u32, crate::types::DiskRole::Data), (1u32, crate::types::DiskRole::Meta)] {
                root_cli
                    .register_disk(&DiskInfo {
                        node_id,
                        rack: format!("rack-{}", node_id),
                        data_addr: d_addr.clone(),
                        disk_id: did,
                        profile: "ext4-direct".into(),
                        capacity_bytes: 32 * 1024 * 1024,
                        free_bytes: 30 * 1024 * 1024,
                        alive: true,
                        last_heartbeat_ms: 0,
                        role,
                    })
                    .unwrap();
            }
        }

        // 1. Verify Root schedules Meta-Shard strictly onto `DiskRole::Meta` (disk1)!
        let scheduled = root_cli.schedule_meta_shard(1, "", "", 3, 29010).unwrap();
        assert_eq!(scheduled.placements.len(), 3);
        assert!(
            scheduled.placements.iter().all(|p| p.disk_id == 1),
            "Root must schedule Meta-Shard strictly on role=Meta disks (disk1), got {:?}",
            scheduled.placements
        );

        // Start a real Meta-Shard 0 so we can write a 3-replica user blob onto Data disks (disk0).
        let meta_srv = Arc::new(
            MetaShardServer::new(
                0,
                meta_addr.clone(),
                "".into(),
                "".into(),
                vec![meta_addr.clone()],
                root_addr.clone(),
                None,
            )
            .unwrap(),
        );
        let meta_stop = meta_srv.stop_handle();
        let m_srv = Arc::clone(&meta_srv);
        let m_h = thread::spawn(move || {
            let _ = m_srv.serve();
        });
        root_cli
            .register_meta_shard(&MetaShardRoute {
                shard_id: 0,
                start_key: "".into(),
                end_key: "".into(),
                leader_addr: meta_addr.clone(),
                peer_addrs: vec![meta_addr.clone()],
                placements: vec![],
                epoch: 1,
            })
            .unwrap();
        thread::sleep(Duration::from_millis(100));

        // 2. Write a 3-replica user blob -> MUST land strictly on `DiskRole::Data` (disk0), NEVER disk1!
        let cli = BlobClient::connect(&root_addr, 3).unwrap();
        let payload = vec![0xABu8; 16 * 1024];
        cli.put_blob("drain-bkt", "obj-1", &payload).unwrap();
        let st_before = cli.stat_blob("drain-bkt", "obj-1").unwrap();
        assert!(
            st_before.chunks[0].replicas.iter().all(|r| r.disk_id == 0),
            "User data must NEVER land on role=Meta disks (disk1), got {:?}",
            st_before.chunks[0].replicas
        );

        // 3. Simulate Meta failover fallback borrowing one of those Data disks (re-registering it as Meta)!
        let borrowed = st_before.chunks[0].replicas[0].clone();
        root_cli
            .register_disk(&DiskInfo {
                node_id: borrowed.node_id,
                rack: format!("rack-{}", borrowed.node_id),
                data_addr: borrowed.data_addr.clone(),
                disk_id: borrowed.disk_id,
                profile: "ext4-direct".into(),
                capacity_bytes: 32 * 1024 * 1024,
                free_bytes: 30 * 1024 * 1024,
                alive: true,
                last_heartbeat_ms: 0,
                role: crate::types::DiskRole::Meta,
            })
            .unwrap();

        // 4. Run Custodian once -> Background Drain MUST copy chunk off borrowed disk onto a clean Data disk,
        //    swap metadata atomically, and preserve byte-for-byte data integrity!
        let custodian = CustodianService::new(CustodianConfig {
            root_addr: root_addr.clone(),
            max_drain_per_cycle: 8,
            ..CustodianConfig::default()
        });
        custodian.run_once().unwrap();
        assert_eq!(custodian.drained_count(), 1, "Custodian must drain the user chunk off Meta disk");

        let st_after = cli.stat_blob("drain-bkt", "obj-1").unwrap();
        assert!(
            st_after.chunks[0]
                .replicas
                .iter()
                .all(|r| !(r.node_id == borrowed.node_id && r.disk_id == borrowed.disk_id)),
            "Drained Meta disk must no longer hold user chunk, got {:?}",
            st_after.chunks[0].replicas
        );
        assert_eq!(cli.get_blob("drain-bkt", "obj-1").unwrap(), payload);

        meta_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        root_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for s in d_stops {
            s.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let _ = m_h.join();
        let _ = r_h.join();
        for h in d_handles {
            let _ = h.join();
        }
        for p in temp_imgs {
            let _ = std::fs::remove_file(p);
        }
    }
}
