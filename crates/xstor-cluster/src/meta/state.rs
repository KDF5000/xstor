use super::*;

/// Compact 6-byte physical disk coordinate (zero heap allocation).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DiskSlot {
    pub node_id: u32,
    pub disk_id: u16,
}

/// Ultra-compact 16-byte ChunkStripe stored in Meta-Shard RAM!
/// 14x smaller than storing `Vec<ReplicaLoc>` with per-replica `data_addr: String`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct CompactStripe {
    pub chunk_id: u64,     // 8 B (shared across all replicas of this stripe)
    pub placement_id: u32, // 4 B (index into PlacementDict::replica_sets dictionary)
    pub size: u32,         // 4 B (up to 4 GiB per stripe; default 64 MiB)
}

#[derive(Debug, Clone)]
pub(super) struct CompactBlob {
    pub(super) blob_id: u64,
    pub(super) last_epoch: u64,
    pub(super) bucket: String,
    pub(super) key: String,
    pub(super) state: BlobState,
    pub(super) owner_client_id: u64,
    pub(super) size: u64,
    pub(super) version: u64,
    pub(super) chunk_size: u64,
    pub(super) storage_profile: String,
    pub(super) chunks: Vec<CompactStripe>,
}

/// Read-mostly placement dictionary (99.99% reads after warm-up; shared across all 32 FSM shards).
#[derive(Clone)]
pub(super) struct PlacementDict {
    pub(super) replica_sets: Vec<Vec<DiskSlot>>,
    pub(super) replica_set_intern: HashMap<Vec<DiskSlot>, u32>,
    pub(super) node_addrs: HashMap<NodeId, String>,
}

impl PlacementDict {
    pub(super) fn new() -> Self {
        Self {
            replica_sets: Vec::new(),
            replica_set_intern: HashMap::new(),
            node_addrs: HashMap::new(),
        }
    }

    pub(super) fn intern_sorted_slots(&mut self, slots: Vec<DiskSlot>) -> u32 {
        if let Some(&pid) = self.replica_set_intern.get(&slots) {
            return pid;
        }
        let pid = self.replica_sets.len() as u32;
        self.replica_set_intern.insert(slots.clone(), pid);
        self.replica_sets.push(slots);
        pid
    }

    pub(super) fn intern_placement(&mut self, mut slots: Vec<DiskSlot>) -> u32 {
        slots.sort_by_key(|s| (s.node_id, s.disk_id));
        self.intern_sorted_slots(slots)
    }

    /// Zero-allocation direct wire encoder matching `Encoder::blob_meta(&self.materialize_blob(b))`
    /// bit-for-bit, eliminating ~12 intermediate heap allocations per `GetBlob` / `CreateBlob`!
    #[inline]
    pub(super) fn encode_compact_blob_direct(&self, enc: &mut Encoder, b: &CompactBlob) {
        enc.str(&b.bucket);
        enc.str(&b.key);
        enc.u8(b.state as u8);
        enc.u64(b.size);
        enc.u64(b.version);
        enc.u64(b.chunk_size);
        enc.str(&b.storage_profile);
        enc.u32(b.chunks.len() as u32);
        let mut off = 0u64;
        for (i, cs) in b.chunks.iter().enumerate() {
            enc.u32(i as u32);
            enc.u64(off);
            enc.u64(cs.size as u64);
            let slots = self
                .replica_sets
                .get(cs.placement_id as usize)
                .map(|v| v.as_slice())
                .unwrap_or(&[]);
            enc.u32(slots.len() as u32);
            for s in slots {
                enc.u32(s.node_id);
                let addr = self
                    .node_addrs
                    .get(&s.node_id)
                    .map(|a| a.as_str())
                    .unwrap_or("");
                enc.str(addr);
                enc.u32(s.disk_id as u32);
                enc.u64(cs.chunk_id);
                enc.u64(b.version);
            }
            off += cs.size as u64;
        }
    }

    pub(super) fn materialize_stripe(&self, idx: u32, offset: u64, cs: &CompactStripe, ver: u64) -> ChunkStripe {
        let slots = self
            .replica_sets
            .get(cs.placement_id as usize)
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        let replicas = slots
            .iter()
            .map(|s| ReplicaLoc {
                node_id: s.node_id,
                data_addr: self
                    .node_addrs
                    .get(&s.node_id)
                    .cloned()
                    .unwrap_or_default(),
                disk_id: s.disk_id as u32,
                chunk_id: cs.chunk_id,
                version: ver,
            })
            .collect();
        ChunkStripe {
            chunk_index: idx,
            offset,
            size: cs.size as u64,
            replicas,
        }
    }

    pub(super) fn materialize_blob(&self, b: &CompactBlob) -> BlobMeta {
        let mut chunks = Vec::with_capacity(b.chunks.len());
        let mut off = 0u64;
        for (i, cs) in b.chunks.iter().enumerate() {
            chunks.push(self.materialize_stripe(i as u32, off, cs, b.version));
            off += cs.size as u64;
        }
        BlobMeta {
            bucket: b.bucket.clone(),
            key: b.key.clone(),
            state: b.state,
            size: b.size,
            version: b.version,
            chunk_size: b.chunk_size,
            storage_profile: b.storage_profile.clone(),
            chunks,
        }
    }
}

/// Soft-deleted Blob residing in the Trash / Recycle Bin until `expire_at_ms`,
/// after which `Custodian` asynchronously rate-limit deletes its physical chunks and calls `AckGcDone`.
#[derive(Debug, Clone)]
pub(super) struct TrashEntry {
    pub(super) trash_id: u64,
    pub(super) deleted_at_ms: u64,
    pub(super) expire_at_ms: u64,
    pub(super) blob: CompactBlob,
}

/// One of 32 independent FSM shards: eliminates global write-lock contention for linear scaling!
pub(super) struct FsmBucket {
    pub(super) blobs: BTreeMap<String, CompactBlob>,
    /// Keys deleted while older SSTables exist on disk (prevents resurrection on read).
    pub(super) tombstones: HashSet<String>,
    /// Keys mutated (inserted/updated/deleted) since the last incremental LSM L0 flush.
    pub(super) dirty_keys: HashSet<String>,
    pub(super) trash: BTreeMap<u64, TrashEntry>,
    /// O(1) secondary index: `full_key -> latest trash_id` (eliminates O(N) linear scan in `RestoreTrash`).
    pub(super) trash_by_key: HashMap<String, u64>,
    pub(super) id_to_key: HashMap<u64, String>,
    pub(super) disk_index: HashMap<DiskSlot, HashSet<u64>>,
}

impl FsmBucket {
    pub(super) fn new() -> Self {
        Self {
            blobs: BTreeMap::new(),
            tombstones: HashSet::new(),
            dirty_keys: HashSet::new(),
            trash: BTreeMap::new(),
            trash_by_key: HashMap::new(),
            id_to_key: HashMap::new(),
            disk_index: HashMap::new(),
        }
    }

    #[inline]
    pub(super) fn mark_dirty(&mut self, full_key: &str) {
        if !self.tombstones.is_empty() {
            self.tombstones.remove(full_key);
        }
        if !self.dirty_keys.contains(full_key) {
            self.dirty_keys.insert(full_key.to_string());
        }
    }

    #[inline]
    pub(super) fn mark_deleted(&mut self, full_key: &str, has_ssts: bool) {
        if !self.dirty_keys.contains(full_key) {
            self.dirty_keys.insert(full_key.to_string());
        }
        if has_ssts && !self.tombstones.contains(full_key) {
            self.tombstones.insert(full_key.to_string());
        }
    }

    pub(super) fn index_blob(&mut self, full_key: &str, blob: &CompactBlob, dict: &PlacementDict) {
        self.id_to_key.insert(blob.blob_id, full_key.to_string());
        for cs in &blob.chunks {
            if let Some(slots) = dict.replica_sets.get(cs.placement_id as usize) {
                for &slot in slots {
                    self.disk_index
                        .entry(slot)
                        .or_default()
                        .insert(blob.blob_id);
                }
            }
        }
    }

    pub(super) fn unindex_blob(&mut self, blob: &CompactBlob, dict: &PlacementDict) {
        self.id_to_key.remove(&blob.blob_id);
        for cs in &blob.chunks {
            if let Some(slots) = dict.replica_sets.get(cs.placement_id as usize) {
                for &slot in slots {
                    if let Some(set) = self.disk_index.get_mut(&slot) {
                        set.remove(&blob.blob_id);
                    }
                }
            }
        }
    }
}

/// 32-Way Sharded Meta-Shard State Machine:
/// - Lock-free `AtomicU64` counters (`epoch`, `next_blob_id`, `next_local_chunk_seq`)
/// - Read-mostly `PlacementDict` (fast `RwLock::read()` path on 99.99% of writes!)
/// - 16-way sharded `client_leases`
/// - 32-way sharded `FsmBucket`s (parallel non-contending Leader writes & Follower FSM apply!)
pub(super) struct MetaState {
    pub(super) epoch: AtomicU64,
    pub(super) next_blob_id: AtomicU64,
    pub(super) next_local_chunk_seq: AtomicU64,
    pub(super) placement: RwLock<PlacementDict>,
    /// Lock-free read-side snapshot generation + immutable `Arc<PlacementDict>`:
    /// eliminates 16-core `RwLock::read()` MESI cache-line bouncing on every `GetBlob` & `CreateBlob`!
    pub(super) placement_gen: AtomicU64,
    pub(super) placement_snap: RwLock<Arc<PlacementDict>>,
    pub(super) leases: [RwLock<HashMap<u64, u64>>; NUM_LEASE_SHARDS],
    pub(super) buckets: [RwLock<FsmBucket>; NUM_FSM_SHARDS],
    pub(super) inflight_latch: Arc<InflightKeyLatch>,
    pub(super) idemp: Arc<IdempotencyTable>,
    pub(super) reported_bad: RwLock<HashSet<(String, u32, NodeId, DiskId)>>,
    /// Purpose-built ChunkStore-backed LSM-Tree (SSTables + Bloom + Sparse Index + BlockCache).
    pub(super) lsm: Arc<MetaLsmEngine>,
    /// True once any cold entry has been evicted from Active MemTable (or recovered from SSTables).
    /// When false, 100% of live keys reside in RAM so `GetBlob` & `ListPrefix` skip SSTable I/O!
    pub(super) has_cold_sst_entries: AtomicBool,
    /// Optional local `ChunkStore` backing SSTable reads/flushes/compactions.
    pub(super) backing_store: Option<Arc<ChunkStore>>,
    /// Maximum active in-RAM MemTable entries before cold entries are evicted to NVMe SSTables.
    pub(super) memtable_max_entries: usize,
}

impl MetaState {
    pub(super) fn new() -> Self {
        Self::new_with_store(0, None)
    }

    pub(super) fn new_with_store(shard_id: MetaShardId, backing_store: Option<Arc<ChunkStore>>) -> Self {
        let initial_dict = PlacementDict::new();
        let memtable_max_entries = std::env::var("XSTOR_META_MEMTABLE_MAX_ENTRIES")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(500_000);
        Self {
            epoch: AtomicU64::new(1),
            next_blob_id: AtomicU64::new(1),
            next_local_chunk_seq: AtomicU64::new(10_000),
            placement: RwLock::new(initial_dict.clone()),
            placement_gen: AtomicU64::new(1),
            placement_snap: RwLock::new(Arc::new(initial_dict)),
            leases: std::array::from_fn(|_| RwLock::new(HashMap::new())),
            buckets: std::array::from_fn(|_| RwLock::new(FsmBucket::new())),
            inflight_latch: InflightKeyLatch::new(),
            idemp: IdempotencyTable::new(),
            reported_bad: RwLock::new(HashSet::new()),
            lsm: Arc::new(MetaLsmEngine::new(shard_id)),
            has_cold_sst_entries: AtomicBool::new(false),
            backing_store,
            memtable_max_entries,
        }
    }

    pub(super) fn encode_compact_blob_entry(b: &CompactBlob) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u64(b.blob_id);
        enc.str(&b.bucket);
        enc.str(&b.key);
        enc.u8(b.state as u8);
        enc.u64(b.owner_client_id);
        enc.u64(b.size);
        enc.u64(b.version);
        enc.u64(b.chunk_size);
        enc.str(&b.storage_profile);
        enc.u32(b.chunks.len() as u32);
        for cs in &b.chunks {
            enc.u64(cs.chunk_id);
            enc.u32(cs.placement_id);
            enc.u32(cs.size);
        }
        enc.into_bytes()
    }

    pub(super) fn decode_compact_blob_entry(raw: &[u8], epoch: u64) -> Result<CompactBlob> {
        let mut dec = Decoder::new(raw);
        let blob_id = dec.u64()?;
        let bucket = dec.str()?;
        let key = dec.str()?;
        let state = BlobState::from_u8(dec.u8()?).unwrap_or(BlobState::Committed);
        let owner_client_id = dec.u64()?;
        let size = dec.u64()?;
        let version = dec.u64()?;
        let chunk_size = dec.u64()?;
        let storage_profile = dec.str()?;
        let n_c = dec.u32()? as usize;
        let mut chunks = Vec::with_capacity(n_c);
        for _ in 0..n_c {
            chunks.push(CompactStripe {
                chunk_id: dec.u64()?,
                placement_id: dec.u32()?,
                size: dec.u32()?,
            });
        }
        Ok(CompactBlob {
            blob_id,
            last_epoch: epoch,
            bucket,
            key,
            state,
            owner_client_id,
            size,
            version,
            chunk_size,
            storage_profile,
            chunks,
        })
    }

    /// Cold-tier lookup in ChunkStore-backed LSM SSTables (Bloom Filter -> Sparse Index -> BlockCache).
    pub(super) fn lsm_get_blob(&self, fk: &str) -> Option<CompactBlob> {
        let store = self.backing_store.as_ref()?;
        match self.lsm.get(store, fk) {
            Ok(Some(LsmValue::Put(raw))) => {
                let ep = self.epoch.load(Ordering::Relaxed);
                Self::decode_compact_blob_entry(&raw, ep).ok()
            }
            _ => None,
        }
    }

    /// Total active blob entries currently resident in the 32-way in-RAM MemTable.
    pub(super) fn active_memtable_entries(&self) -> usize {
        self.buckets
            .iter()
            .map(|b| b.read().unwrap().blobs.len())
            .sum()
    }

    /// Zero-2×-Memory LSM Checkpoint:
    /// 1. Drains ONLY `dirty_keys` mutated since last flush into a sorted delta map.
    /// 2. Streams that delta into a new immutable L0 SSTable Chunk (`O(1)` 4 KiB buffer!).
    /// 3. If active MemTable exceeds `memtable_max_entries`, evicts flushed cold entries to NVMe SSTables.
    /// 4. Triggers streaming K-way L0 -> L1 compaction when `L0 >= 4` (reclaiming old SSTable Chunks).
    /// 5. Encodes a tiny few-KB `LsmManifest` (`LSM_MANIFEST_MAGIC`) for atomic A/B persistence!
    pub(super) fn flush_and_encode_lsm_manifest(
        &self,
        run_inline_compact: bool,
    ) -> Result<Option<(Vec<u8>, u64)>> {
        let Some(ref store) = self.backing_store else {
            return Ok(None);
        };

        // Step 1: Collect ONLY dirty keys since last flush (never clones the whole BTreeMap!).
        let mut delta: BTreeMap<String, LsmValue> = BTreeMap::new();
        let mut flushed_clean_by_bucket: Vec<Vec<String>> = vec![Vec::new(); NUM_FSM_SHARDS];
        for (bidx, bkt_lock) in self.buckets.iter().enumerate() {
            let mut bkt = bkt_lock.write().unwrap();
            if bkt.dirty_keys.is_empty() {
                continue;
            }
            let dirty: Vec<String> = bkt.dirty_keys.drain().collect();
            for fk in dirty {
                if let Some(b) = bkt.blobs.get(&fk) {
                    delta.insert(fk.clone(), LsmValue::Put(Self::encode_compact_blob_entry(b)));
                    flushed_clean_by_bucket[bidx].push(fk);
                } else {
                    delta.insert(fk, LsmValue::Tombstone);
                }
            }
        }

        // Step 2: Stream delta into an immutable L0 SSTable Chunk (O(1) 4 KiB buffer).
        if !delta.is_empty() {
            self.lsm.flush_sorted_entries(store, delta)?;
        }

        // Step 3: Bounded-RAM MemTable eviction when active entries exceed `memtable_max_entries`.
        let total_mem = self.active_memtable_entries();
        if total_mem > self.memtable_max_entries && self.lsm.has_sstables() {
            let mut to_evict = total_mem - self.memtable_max_entries;
            for (bidx, bkt_lock) in self.buckets.iter().enumerate() {
                if to_evict == 0 {
                    break;
                }
                let mut bkt = bkt_lock.write().unwrap();
                // Evict clean committed blobs that are safely persisted in SSTables.
                let evict_keys: Vec<String> = bkt
                    .blobs
                    .iter()
                    .filter(|(k, b)| {
                        b.state == BlobState::Committed && !bkt.dirty_keys.contains(*k)
                    })
                    .take(to_evict)
                    .map(|(k, _)| k.clone())
                    .collect();
                for k in evict_keys {
                    if bkt.blobs.remove(&k).is_some() {
                        self.has_cold_sst_entries.store(true, Ordering::Release);
                        to_evict = to_evict.saturating_sub(1);
                    }
                }
                let _ = &flushed_clean_by_bucket[bidx];
            }
        }

        // Step 4 (optional): inline compaction when invoked synchronously; in server mode
        // the dedicated Compaction thread runs range-overlap throttled compaction asynchronously.
        if run_inline_compact {
            let _ = self.lsm.maybe_compact(store, false);
        }

        // Step 5: Encode tiny A/B LSM Manifest (typically < 4 KiB!).
        Ok(Some(self.encode_lsm_manifest_bytes()))
    }

    pub(super) fn encode_lsm_manifest_bytes(&self) -> (Vec<u8>, u64) {
        let epoch = self.epoch.load(Ordering::Relaxed);
        let mut enc = Encoder::new();
        enc.u32(LSM_MANIFEST_MAGIC);
        enc.u64(epoch);
        enc.u64(self.next_blob_id.load(Ordering::Relaxed));
        enc.u64(self.next_local_chunk_seq.load(Ordering::Relaxed));
        {
            let dict = self.placement.read().unwrap();
            enc.u32(dict.node_addrs.len() as u32);
            for (&nid, addr) in &dict.node_addrs {
                enc.u32(nid);
                enc.str(addr);
            }
            enc.u32(dict.replica_sets.len() as u32);
            for rs in &dict.replica_sets {
                enc.u32(rs.len() as u32);
                for s in rs {
                    enc.u32(s.node_id);
                    enc.u32(s.disk_id as u32);
                }
            }
        }
        self.lsm.encode_manifest(&mut enc);

        // Persist Trash / Recycle Bin entries in the manifest.
        let mut trash_cnt = 0u32;
        for bkt in &self.buckets {
            trash_cnt += bkt.read().unwrap().trash.len() as u32;
        }
        enc.u32(trash_cnt);
        for bkt in &self.buckets {
            let guard = bkt.read().unwrap();
            for tr in guard.trash.values() {
                enc.u64(tr.trash_id);
                enc.u64(tr.deleted_at_ms);
                enc.u64(tr.expire_at_ms);
                let b = &tr.blob;
                enc.u64(b.blob_id);
                enc.str(&b.bucket);
                enc.str(&b.key);
                enc.u8(b.state as u8);
                enc.u64(b.owner_client_id);
                enc.u64(b.size);
                enc.u64(b.version);
                enc.u64(b.chunk_size);
                enc.str(&b.storage_profile);
                enc.u32(b.chunks.len() as u32);
                for cs in &b.chunks {
                    enc.u64(cs.chunk_id);
                    enc.u32(cs.placement_id);
                    enc.u32(cs.size);
                }
            }
        }

        (enc.into_bytes(), epoch)
    }

    /// Fast O(SST_count) recovery from an LSM Manifest (opens ONLY SSTable footers/indices/blooms!).
    pub(super) fn decode_lsm_manifest(
        store: Arc<ChunkStore>,
        shard_id: MetaShardId,
        raw: &[u8],
    ) -> Result<Self> {
        let mut dec = Decoder::new(raw);
        let magic = dec.u32()?;
        if magic != LSM_MANIFEST_MAGIC {
            return Err(XstorError::Corruption("bad LSM manifest magic".into()));
        }
        let epoch = dec.u64()?;
        let next_blob_id = dec.u64()?;
        let next_chunk_seq = dec.u64()?;

        let mut new_dict = PlacementDict::new();
        let n_nodes = dec.u32()? as usize;
        for _ in 0..n_nodes {
            let nid = dec.u32()?;
            let addr = dec.str()?;
            new_dict.node_addrs.insert(nid, addr);
        }
        let n_rs = dec.u32()? as usize;
        for _ in 0..n_rs {
            let k = dec.u32()? as usize;
            let mut slots = Vec::with_capacity(k);
            for _ in 0..k {
                let node_id = dec.u32()?;
                let disk_id = dec.u32()? as u16;
                slots.push(DiskSlot { node_id, disk_id });
            }
            new_dict.intern_placement(slots);
        }

        let st = Self::new_with_store(shard_id, Some(Arc::clone(&store)));
        st.lsm.load_manifest(&store, &mut dec)?;
        if st.lsm.has_sstables() {
            st.has_cold_sst_entries.store(true, Ordering::Release);
        }

        if let Ok(n_trash) = dec.u32() {
            for _ in 0..(n_trash as usize) {
                let trash_id = dec.u64()?;
                let deleted_at_ms = dec.u64()?;
                let expire_at_ms = dec.u64()?;
                let blob_id = dec.u64()?;
                let bucket = dec.str()?;
                let key = dec.str()?;
                let state = BlobState::from_u8(dec.u8()?).unwrap_or(BlobState::Deleted);
                let owner_client_id = dec.u64()?;
                let size = dec.u64()?;
                let version = dec.u64()?;
                let chunk_size = dec.u64()?;
                let storage_profile = dec.str()?;
                let n_c = dec.u32()? as usize;
                let mut chunks = Vec::with_capacity(n_c);
                for _ in 0..n_c {
                    chunks.push(CompactStripe {
                        chunk_id: dec.u64()?,
                        placement_id: dec.u32()?,
                        size: dec.u32()?,
                    });
                }
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let mut bkt = st.buckets[bidx].write().unwrap();
                bkt.trash_by_key.insert(fk, trash_id);
                bkt.trash.insert(
                    trash_id,
                    TrashEntry {
                        trash_id,
                        deleted_at_ms,
                        expire_at_ms,
                        blob: CompactBlob {
                            blob_id,
                            last_epoch: epoch,
                            bucket,
                            key,
                            state,
                            owner_client_id,
                            size,
                            version,
                            chunk_size,
                            storage_profile,
                            chunks,
                        },
                    },
                );
            }
        }

        {
            let mut d = st.placement.write().unwrap();
            *d = new_dict;
            st.publish_placement_snapshot(&d);
        }
        st.epoch.store(epoch, Ordering::Relaxed);
        st.next_blob_id.store(next_blob_id, Ordering::Relaxed);
        st.next_local_chunk_seq
            .store(next_chunk_seq.max(10_000), Ordering::Relaxed);
        Ok(st)
    }

    #[inline]
    pub(super) fn publish_placement_snapshot(&self, dict: &PlacementDict) {
        *self.placement_snap.write().unwrap() = Arc::new(dict.clone());
        self.placement_gen.fetch_add(1, Ordering::Release);
    }

    /// Sync `node_id -> data_addr` from `ClusterView::disks` into `PlacementDict` on EVERY
    /// Meta-Shard replica (Leader AND Followers!). Guarantees zero empty `data_addr` after
    /// Follower -> Leader failover even for compact deltas that only encode `(node_id, disk_id)`.
    pub(super) fn sync_node_addrs(&self, disks: &[DiskInfo]) {
        let needs_update = self.with_placement_dict(|dict| {
            disks.iter().any(|d| {
                !d.data_addr.is_empty()
                    && dict.node_addrs.get(&d.node_id).map(|s| s.as_str()) != Some(d.data_addr.as_str())
            })
        });
        if !needs_update {
            return;
        }
        let mut dict = self.placement.write().unwrap();
        let mut changed = false;
        for d in disks {
            if !d.data_addr.is_empty()
                && dict.node_addrs.get(&d.node_id).map(|s| s.as_str()) != Some(d.data_addr.as_str())
            {
                dict.node_addrs.insert(d.node_id, d.data_addr.clone());
                changed = true;
            }
        }
        if changed {
            self.publish_placement_snapshot(&dict);
        }
    }

    /// Zero-lock, zero-atomic-RMW thread-local `PlacementDict` access:
    /// checks `placement_gen.load(Acquire)` (pure shared L1 cache hit!) and only refreshes the
    /// thread-local `Arc<PlacementDict>` on the ~0.001% cold path when a new disk/node is added.
    #[inline]
    pub(super) fn with_placement_dict<R>(&self, f: impl FnOnce(&PlacementDict) -> R) -> R {
        use std::cell::RefCell;
        thread_local! {
            static TL_CACHE: RefCell<Option<(usize, u64, Arc<PlacementDict>)>> = const { RefCell::new(None) };
        }
        let state_ptr = self as *const MetaState as usize;
        let cur_gen = self.placement_gen.load(Ordering::Acquire);
        TL_CACHE.with(|cell| {
            let mut borrow = cell.borrow_mut();
            let needs_refresh = match borrow.as_ref() {
                Some((ptr, gen, _)) => *ptr != state_ptr || *gen != cur_gen,
                None => true,
            };
            if needs_refresh {
                let snap = Arc::clone(&self.placement_snap.read().unwrap());
                *borrow = Some((state_ptr, cur_gen, snap));
            }
            f(&borrow.as_ref().unwrap().2)
        })
    }

    pub(super) fn bump_epoch(&self) -> u64 {
        self.epoch.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub(super) fn alloc_blob_id(&self) -> u64 {
        self.next_blob_id.fetch_add(1, Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn total_blob_count(&self) -> usize {
        self.buckets.iter().map(|b| b.read().unwrap().blobs.len()).sum()
    }

    /// Fast read-mostly placement interning: takes `RwLock::read()` on 99.99% of calls!
    pub(super) fn intern_replicas(&self, replicas: &[ReplicaLoc]) -> (u64, u32) {
        let mut slots = Vec::with_capacity(replicas.len());
        let mut cid = 0u64;
        for r in replicas {
            if cid == 0 {
                cid = r.chunk_id;
            }
            slots.push(DiskSlot {
                node_id: r.node_id,
                disk_id: r.disk_id as u16,
            });
        }
        slots.sort_by_key(|s| (s.node_id, s.disk_id));

        // Lock-free thread-local snapshot fast path (ZERO global RwLock cache-line bouncing!)
        if let Some(pid) = self.with_placement_dict(|dict| {
            dict.replica_set_intern.get(&slots).and_then(|&pid| {
                let all_addrs_known = replicas
                    .iter()
                    .all(|r| r.data_addr.is_empty() || dict.node_addrs.contains_key(&r.node_id));
                if all_addrs_known {
                    Some(pid)
                } else {
                    None
                }
            })
        }) {
            return (cid, pid);
        }

        // Cold slow path: register new node_addr or new 3-disk placement tuple.
        let mut dict = self.placement.write().unwrap();
        for r in replicas {
            if !r.data_addr.is_empty() {
                dict.node_addrs.insert(r.node_id, r.data_addr.clone());
            }
        }
        let pid = dict.intern_sorted_slots(slots);
        self.publish_placement_snapshot(&dict);
        (cid, pid)
    }

    pub(super) fn intern_disk_slots(&self, mut slots: Vec<DiskSlot>) -> u32 {
        slots.sort_by_key(|s| (s.node_id, s.disk_id));
        if let Some(pid) = self.with_placement_dict(|dict| dict.replica_set_intern.get(&slots).copied()) {
            return pid;
        }
        let mut dict = self.placement.write().unwrap();
        let pid = dict.intern_sorted_slots(slots);
        self.publish_placement_snapshot(&dict);
        pid
    }

    pub(super) fn is_client_alive(&self, client_id: u64, now: u64) -> bool {
        if client_id == 0 {
            return false;
        }
        self.leases[lease_shard_idx(client_id)]
            .read()
            .unwrap()
            .get(&client_id)
            .map(|&exp| exp > now)
            .unwrap_or(false)
    }

    pub(super) fn renew_client_lease(&self, client_id: u64, ttl_ms: u64) {
        let ttl = if ttl_ms == 0 {
            DEFAULT_LEASE_TTL_MS
        } else {
            ttl_ms.clamp(200, 300_000)
        };
        let exp = now_ms() + ttl;
        let idx = lease_shard_idx(client_id);
        // Fast check under read lock: avoid write lock if lease already has > 50% TTL remaining!
        {
            let map = self.leases[idx].read().unwrap();
            if let Some(&cur) = map.get(&client_id) {
                if cur >= exp.saturating_sub(ttl / 2) {
                    return;
                }
            }
        }
        self.leases[idx].write().unwrap().insert(client_id, exp);
    }

    /// Zero-allocation ~75-byte compact Delta WAL record (`UpsertCompact = 3`):
    /// encodes `CompactBlob` + 6-byte `DiskSlot`s directly, eliminating `materialize_blob` & String clones!
    pub(super) fn encode_delta_compact(&self, ep: u64, b: &CompactBlob, dict: &PlacementDict) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(DeltaOp::UpsertCompact as u8);
        enc.u64(ep);
        enc.u64(b.blob_id);
        enc.u64(b.owner_client_id);
        enc.str(&b.bucket);
        enc.str(&b.key);
        enc.u8(b.state as u8);
        enc.u64(b.size);
        enc.u64(b.version);
        enc.u64(b.chunk_size);
        enc.str(&b.storage_profile);
        enc.u32(b.chunks.len() as u32);
        for cs in &b.chunks {
            enc.u64(cs.chunk_id);
            enc.u32(cs.size);
            let slots = dict
                .replica_sets
                .get(cs.placement_id as usize)
                .map(|v| v.as_slice())
                .unwrap_or(&[]);
            enc.u8(slots.len() as u8);
            for s in slots {
                enc.u32(s.node_id);
                enc.u32(s.disk_id as u32);
            }
        }
        enc.into_bytes()
    }

    /// Encode a tiny incremental Delta WAL record for `DeleteBlob` (moves Blob into Trash/Tombstone
    /// with deterministic `trash_id`, `deleted_at_ms`, and `expire_at_ms`).
    pub(super) fn encode_delta_delete(
        &self,
        ep: u64,
        full_key: &str,
        trash_id: u64,
        deleted_at_ms: u64,
        expire_at_ms: u64,
    ) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(DeltaOp::DeleteBlob as u8);
        enc.u64(ep);
        enc.str(full_key);
        enc.u64(trash_id);
        enc.u64(deleted_at_ms);
        enc.u64(expire_at_ms);
        enc.into_bytes()
    }

    /// Encode O(1) incremental Delta WAL record for `RestoreTrash` (zero chunk data copy!).
    pub(super) fn encode_delta_restore_trash(
        &self,
        ep: u64,
        full_key: &str,
        trash_id: u64,
        overwrite: bool,
    ) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(DeltaOp::RestoreTrash as u8);
        enc.u64(ep);
        enc.str(full_key);
        enc.u64(trash_id);
        enc.bool(overwrite);
        enc.into_bytes()
    }

    /// Encode O(1) incremental Delta WAL record for `PurgeTrash` (called after Custodian GC finishes).
    pub(super) fn encode_delta_purge_trash(&self, ep: u64, full_key: &str, trash_id: u64) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(DeltaOp::PurgeTrash as u8);
        enc.u64(ep);
        enc.str(full_key);
        enc.u64(trash_id);
        enc.into_bytes()
    }

    /// Encode a single Raft Delta WAL record purging up to N expired Trash entries in 1 commit!
    pub(super) fn encode_delta_purge_trash_batch(&self, ep: u64, items: &[(String, u64)]) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(DeltaOp::PurgeTrashBatch as u8);
        enc.u64(ep);
        enc.u32(items.len() as u32);
        for (fk, tid) in items {
            enc.str(fk);
            enc.u64(*tid);
        }
        enc.into_bytes()
    }

    /// Encode an atomic single-entry Delta WAL record for same-shard `RenameBlob`.
    pub(super) fn encode_delta_rename(
        &self,
        ep: u64,
        bucket: &str,
        src_key: &str,
        dst_key: &str,
        overwrite: bool,
    ) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(DeltaOp::RenameBlob as u8);
        enc.u64(ep);
        enc.str(bucket);
        enc.str(src_key);
        enc.str(dst_key);
        enc.bool(overwrite);
        enc.into_bytes()
    }

    /// O(1) idempotent incremental stripe append (`AllocateStripe` / `ReopenBlob`, ~50B even on 10TB blobs!).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn encode_delta_append_stripe(
        &self,
        ep: u64,
        full_key: &str,
        expect_idx: u32,
        prev_chunk_size: u32,
        cid: u64,
        slots: &[DiskSlot],
        is_reopen: bool,
        owner_client_id: u64,
    ) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(DeltaOp::AppendStripe as u8);
        enc.u64(ep);
        enc.str(full_key);
        enc.u32(expect_idx);
        enc.u32(prev_chunk_size);
        enc.u64(cid);
        enc.u8(slots.len() as u8);
        for s in slots {
            enc.u32(s.node_id);
            enc.u32(s.disk_id as u32);
        }
        enc.bool(is_reopen);
        enc.u64(owner_client_id);
        enc.into_bytes()
    }

    /// O(1) idempotent incremental last-stripe replacement (`ReplaceLastStripe`, ~45B).
    pub(super) fn encode_delta_replace_last_stripe(
        &self,
        ep: u64,
        full_key: &str,
        expect_idx: u32,
        cid: u64,
        slots: &[DiskSlot],
    ) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(DeltaOp::ReplaceLastStripe as u8);
        enc.u64(ep);
        enc.str(full_key);
        enc.u32(expect_idx);
        enc.u64(cid);
        enc.u8(slots.len() as u8);
        for s in slots {
            enc.u32(s.node_id);
            enc.u32(s.disk_id as u32);
        }
        enc.into_bytes()
    }

    /// O(1) idempotent incremental blob size update / seal (`UpdateBlobSize` / `CommitBlob`, ~25B!).
    pub(super) fn encode_delta_seal_blob(
        &self,
        ep: u64,
        full_key: &str,
        commit: bool,
        size: u64,
        stripe_sizes: &[u32],
    ) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(DeltaOp::SealBlob as u8);
        enc.u64(ep);
        enc.str(full_key);
        enc.bool(commit);
        enc.u64(size);
        enc.u32(stripe_sizes.len() as u32);
        for &sz in stripe_sizes {
            enc.u32(sz);
        }
        enc.into_bytes()
    }

    /// O(1) idempotent incremental single-replica repair patch (`ApplyRepairDone`, ~55B!).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn encode_delta_patch_replica(
        &self,
        ep: u64,
        full_key: &str,
        chunk_idx: u32,
        old_nid: u32,
        old_did: u32,
        new_nid: u32,
        new_did: u32,
        new_cid: u64,
        new_addr: &str,
    ) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u8(DeltaOp::PatchReplica as u8);
        enc.u64(ep);
        enc.str(full_key);
        enc.u32(chunk_idx);
        enc.u32(old_nid);
        enc.u32(old_did);
        enc.u32(new_nid);
        enc.u32(new_did);
        enc.u64(new_cid);
        enc.str(new_addr);
        enc.into_bytes()
    }

    /// Same-shard **Ordered Dual-Lock Atomic Rename** across 32 `FsmBucket`s:
    /// Always acquires `min(src_bidx, dst_bidx)` before `max(src_bidx, dst_bidx)` —
    /// mathematically deadlock-free, 100% atomic, and zero chunk data copy!
    /// Read-only pre-commit validation for `RenameBlob` (zero memory mutation before Raft Commit!).
    pub(super) fn validate_rename(
        &self,
        bucket: &str,
        src_key: &str,
        dst_key: &str,
        overwrite: bool,
    ) -> Result<()> {
        let src_fk = BlobMeta::full_key(bucket, src_key);
        let dst_fk = BlobMeta::full_key(bucket, dst_key);
        let src_bidx = fsm_bucket_idx(&src_fk);
        let dst_bidx = fsm_bucket_idx(&dst_fk);
        let now = now_ms();

        let check_src_dst = |src_bkt: &FsmBucket, dst_bkt: &FsmBucket| -> Result<()> {
            let Some(existing_src) = src_bkt.blobs.get(&src_fk) else {
                return Err(XstorError::Protocol("source blob not found".into()));
            };
            if existing_src.state == BlobState::Open
                && self.is_client_alive(existing_src.owner_client_id, now)
            {
                return Err(XstorError::Protocol(format!(
                    "LEASE_CONFLICT: {}/{} is actively written by client {}",
                    bucket, src_key, existing_src.owner_client_id
                )));
            }
            if src_fk == dst_fk {
                return Ok(());
            }
            if let Some(existing_dst) = dst_bkt.blobs.get(&dst_fk) {
                if !overwrite {
                    return Err(XstorError::Protocol(format!(
                        "ALREADY_EXISTS: target {}/{} already exists",
                        bucket, dst_key
                    )));
                }
                if existing_dst.state == BlobState::Open
                    && self.is_client_alive(existing_dst.owner_client_id, now)
                {
                    return Err(XstorError::Protocol(format!(
                        "LEASE_CONFLICT: target {}/{} is actively written by client {}",
                        bucket, dst_key, existing_dst.owner_client_id
                    )));
                }
            }
            Ok(())
        };

        if src_bidx == dst_bidx {
            let bkt = self.buckets[src_bidx].read().unwrap();
            check_src_dst(&bkt, &bkt)
        } else if src_bidx < dst_bidx {
            let src_bkt = self.buckets[src_bidx].read().unwrap();
            let dst_bkt = self.buckets[dst_bidx].read().unwrap();
            check_src_dst(&src_bkt, &dst_bkt)
        } else {
            let dst_bkt = self.buckets[dst_bidx].read().unwrap();
            let src_bkt = self.buckets[src_bidx].read().unwrap();
            check_src_dst(&src_bkt, &dst_bkt)
        }
    }

    pub(super) fn apply_rename(
        &self,
        ep: u64,
        bucket: &str,
        src_key: &str,
        dst_key: &str,
        overwrite: bool,
        check_lease: bool,
    ) -> Result<()> {
        let src_fk = BlobMeta::full_key(bucket, src_key);
        let dst_fk = BlobMeta::full_key(bucket, dst_key);
        let src_bidx = fsm_bucket_idx(&src_fk);
        let dst_bidx = fsm_bucket_idx(&dst_fk);
        let now = now_ms();
        let dict = self.placement.read().unwrap();

        let do_move = |src_bkt: &mut FsmBucket, dst_bkt: &mut FsmBucket| -> Result<()> {
            if let Some(existing_src) = src_bkt.blobs.get(&src_fk) {
                if !check_lease && existing_src.last_epoch >= ep {
                    return Ok(());
                }
                if check_lease
                    && existing_src.state == BlobState::Open
                    && self.is_client_alive(existing_src.owner_client_id, now)
                {
                    return Err(XstorError::Protocol(format!(
                        "LEASE_CONFLICT: {}/{} is actively written by client {}",
                        bucket, src_key, existing_src.owner_client_id
                    )));
                }
            } else {
                return if check_lease {
                    Err(XstorError::Protocol("source blob not found".into()))
                } else {
                    Ok(())
                };
            }

            if src_fk == dst_fk {
                return Ok(());
            }

            if let Some(existing_dst) = dst_bkt.blobs.get(&dst_fk) {
                if !overwrite {
                    return Err(XstorError::Protocol(format!(
                        "ALREADY_EXISTS: target {}/{} already exists",
                        bucket, dst_key
                    )));
                }
                if check_lease
                    && existing_dst.state == BlobState::Open
                    && self.is_client_alive(existing_dst.owner_client_id, now)
                {
                    return Err(XstorError::Protocol(format!(
                        "LEASE_CONFLICT: target {}/{} is actively written by client {}",
                        bucket, dst_key, existing_dst.owner_client_id
                    )));
                }
            }

            let mut moved = src_bkt.blobs.remove(&src_fk).unwrap();
            src_bkt.unindex_blob(&moved, &dict);
            moved.key = dst_key.to_string();
            moved.version += 1;
            moved.last_epoch = ep;
            if let Some(old_dst) = dst_bkt.blobs.insert(dst_fk.clone(), moved.clone()) {
                dst_bkt.unindex_blob(&old_dst, &dict);
            }
            dst_bkt.index_blob(&dst_fk, &moved, &dict);
            Ok(())
        };

        if src_bidx == dst_bidx {
            let mut bkt = self.buckets[src_bidx].write().unwrap();
            if src_fk == dst_fk {
                if check_lease && !bkt.blobs.contains_key(&src_fk) {
                    return Err(XstorError::Protocol("source blob not found".into()));
                }
                return Ok(());
            }
            if let Some(existing_src) = bkt.blobs.get(&src_fk) {
                if !check_lease && existing_src.last_epoch >= ep {
                    return Ok(());
                }
                if check_lease
                    && existing_src.state == BlobState::Open
                    && self.is_client_alive(existing_src.owner_client_id, now)
                {
                    return Err(XstorError::Protocol(format!(
                        "LEASE_CONFLICT: {}/{} is actively written by client {}",
                        bucket, src_key, existing_src.owner_client_id
                    )));
                }
            } else {
                return if check_lease {
                    Err(XstorError::Protocol("source blob not found".into()))
                } else {
                    Ok(())
                };
            }
            if let Some(existing_dst) = bkt.blobs.get(&dst_fk) {
                if !overwrite {
                    return Err(XstorError::Protocol(format!(
                        "ALREADY_EXISTS: target {}/{} already exists",
                        bucket, dst_key
                    )));
                }
                if check_lease
                    && existing_dst.state == BlobState::Open
                    && self.is_client_alive(existing_dst.owner_client_id, now)
                {
                    return Err(XstorError::Protocol(format!(
                        "LEASE_CONFLICT: target {}/{} is actively written by client {}",
                        bucket, dst_key, existing_dst.owner_client_id
                    )));
                }
            }
            let mut moved = bkt.blobs.remove(&src_fk).unwrap();
            bkt.unindex_blob(&moved, &dict);
            moved.key = dst_key.to_string();
            moved.version += 1;
            moved.last_epoch = ep;
            if let Some(old_dst) = bkt.blobs.insert(dst_fk.clone(), moved.clone()) {
                bkt.unindex_blob(&old_dst, &dict);
            }
            bkt.index_blob(&dst_fk, &moved, &dict);
        } else {
            let (lo, hi) = if src_bidx < dst_bidx {
                (src_bidx, dst_bidx)
            } else {
                (dst_bidx, src_bidx)
            };
            let mut g_lo = self.buckets[lo].write().unwrap();
            let mut g_hi = self.buckets[hi].write().unwrap();
            if src_bidx < dst_bidx {
                do_move(&mut g_lo, &mut g_hi)?;
            } else {
                do_move(&mut g_hi, &mut g_lo)?;
            }
        }
        self.epoch.fetch_max(ep, Ordering::Relaxed);
        Ok(())
    }

    /// Replay / apply one Delta WAL record into the appropriate FSM bucket (sharded & lock-free!).
    pub(super) fn apply_delta(&self, raw: &[u8]) -> Result<()> {
        if raw.first().copied() == Some(DeltaOp::IdempWrap as u8) {
            if raw.len() < 21 {
                return Err(XstorError::Protocol("truncated IdempWrap delta".into()));
            }
            let cid = u64::from_le_bytes(raw[1..9].try_into().unwrap());
            let seq = u64::from_le_bytes(raw[9..17].try_into().unwrap());
            let resp_len = u32::from_le_bytes(raw[17..21].try_into().unwrap()) as usize;
            let inner_off = 21usize.saturating_add(resp_len);
            if raw.len() < inner_off {
                return Err(XstorError::Protocol("truncated IdempWrap payload".into()));
            }
            let resp_bytes = raw[21..inner_off].to_vec();
            self.apply_delta(&raw[inner_off..])?;
            self.idemp.record(cid, seq, resp_bytes);
            return Ok(());
        }
        let mut dec = Decoder::new(raw);
        let op = dec.u8()?;
        let ep = dec.u64()?;
        match op {
            x if x == DeltaOp::UpsertCompact as u8 => {
                let blob_id = dec.u64()?;
                let owner_client_id = dec.u64()?;
                let bucket = dec.str()?;
                let key = dec.str()?;
                let state = BlobState::from_u8(dec.u8()?).unwrap_or(BlobState::Committed);
                let size = dec.u64()?;
                let version = dec.u64()?;
                let chunk_size = dec.u64()?;
                let storage_profile = dec.str()?;
                let n_c = dec.u32()? as usize;
                let mut compact_chunks = Vec::with_capacity(n_c);
                for _ in 0..n_c {
                    let cid = dec.u64()?;
                    let sz = dec.u32()?;
                    let k = dec.u8()? as usize;
                    let mut slots = Vec::with_capacity(k);
                    for _ in 0..k {
                        slots.push(DiskSlot {
                            node_id: dec.u32()?,
                            disk_id: dec.u32()? as u16,
                        });
                    }
                    let pid = self.intern_disk_slots(slots);
                    let seq = cid & 0x0000_FFFF_FFFF_FFFF;
                    self.next_local_chunk_seq.fetch_max(seq + 1, Ordering::Relaxed);
                    compact_chunks.push(CompactStripe {
                        chunk_id: cid,
                        placement_id: pid,
                        size: sz,
                    });
                }
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let cb = CompactBlob {
                    blob_id,
                    last_epoch: ep,
                    bucket,
                    key,
                    state,
                    owner_client_id,
                    size,
                    version,
                    chunk_size,
                    storage_profile,
                    chunks: compact_chunks,
                };
                let dict = self.placement.read().unwrap();
                let mut bkt = self.buckets[bidx].write().unwrap();
                if let Some(existing) = bkt.blobs.get(&fk) {
                    if existing.last_epoch >= ep {
                        return Ok(());
                    }
                }
                if let Some(old) = bkt.blobs.remove(&fk) {
                    bkt.unindex_blob(&old, &dict);
                }
                bkt.index_blob(&fk, &cb, &dict);
                bkt.mark_dirty(&fk);
                bkt.blobs.insert(fk, cb);
                self.next_blob_id.fetch_max(blob_id + 1, Ordering::Relaxed);
                self.epoch.fetch_max(ep, Ordering::Relaxed);
            }
            x if x == DeltaOp::DeleteBlob as u8 => {
                let fk = dec.str()?;
                let trash_id = dec.u64().unwrap_or(0);
                let deleted_at_ms = dec.u64().unwrap_or(0);
                let expire_at_ms = dec.u64().unwrap_or(0);
                let bidx = fsm_bucket_idx(&fk);
                let has_ssts = self.lsm.has_sstables();
                {
                    let dict = self.placement.read().unwrap();
                    let mut bkt = self.buckets[bidx].write().unwrap();
                    let removed = bkt.blobs.remove(&fk).or_else(|| {
                        if has_ssts && !bkt.tombstones.contains(&fk) {
                            self.lsm_get_blob(&fk)
                        } else {
                            None
                        }
                    });
                    bkt.mark_deleted(&fk, has_ssts);
                    if let Some(mut old) = removed {
                        bkt.unindex_blob(&old, &dict);
                        old.state = BlobState::Deleted;
                        old.last_epoch = ep;
                        let tid = if trash_id != 0 { trash_id } else { old.blob_id };
                        bkt.trash.insert(
                            tid,
                            TrashEntry {
                                trash_id: tid,
                                deleted_at_ms,
                                expire_at_ms,
                                blob: old,
                            },
                        );
                        bkt.trash_by_key.insert(fk.clone(), tid);
                    }
                }
                // Release `buckets` & `placement` BEFORE touching `reported_bad` (strict leaf lock).
                self.reported_bad
                    .write()
                    .unwrap()
                    .retain(|(k, _, _, _)| k != &fk);
                self.epoch.fetch_max(ep, Ordering::Relaxed);
            }
            x if x == DeltaOp::RestoreTrash as u8 => {
                let fk = dec.str()?;
                let trash_id = dec.u64()?;
                let overwrite = dec.bool()?;
                let bidx = fsm_bucket_idx(&fk);
                let dict = self.placement.read().unwrap();
                let mut bkt = self.buckets[bidx].write().unwrap();
                if bkt.blobs.contains_key(&fk) && !overwrite {
                    return Ok(());
                }
                if let Some(mut entry) = bkt.trash.remove(&trash_id) {
                    if bkt.trash_by_key.get(&fk).copied() == Some(trash_id) {
                        bkt.trash_by_key.remove(&fk);
                    }
                    if let Some(old_live) = bkt.blobs.remove(&fk) {
                        bkt.unindex_blob(&old_live, &dict);
                    }
                    entry.blob.state = BlobState::Committed;
                    entry.blob.version += 1;
                    entry.blob.last_epoch = ep;
                    bkt.index_blob(&fk, &entry.blob, &dict);
                    bkt.mark_dirty(&fk);
                    bkt.blobs.insert(fk, entry.blob);
                }
                self.epoch.fetch_max(ep, Ordering::Relaxed);
            }
            x if x == DeltaOp::PurgeTrash as u8 => {
                let fk = dec.str()?;
                let trash_id = dec.u64()?;
                let bidx = fsm_bucket_idx(&fk);
                let mut bkt = self.buckets[bidx].write().unwrap();
                bkt.trash.remove(&trash_id);
                if bkt.trash_by_key.get(&fk).copied() == Some(trash_id) {
                    bkt.trash_by_key.remove(&fk);
                }
                self.epoch.fetch_max(ep, Ordering::Relaxed);
            }
            x if x == DeltaOp::PurgeTrashBatch as u8 => {
                let n = dec.u32()? as usize;
                for _ in 0..n {
                    let fk = dec.str()?;
                    let trash_id = dec.u64()?;
                    let bidx = fsm_bucket_idx(&fk);
                    let mut bkt = self.buckets[bidx].write().unwrap();
                    bkt.trash.remove(&trash_id);
                    if bkt.trash_by_key.get(&fk).copied() == Some(trash_id) {
                        bkt.trash_by_key.remove(&fk);
                    }
                }
                self.epoch.fetch_max(ep, Ordering::Relaxed);
            }
            x if x == DeltaOp::RenameBlob as u8 => {
                let bucket = dec.str()?;
                let src_key = dec.str()?;
                let dst_key = dec.str()?;
                let overwrite = dec.bool()?;
                let _ = self.apply_rename(ep, &bucket, &src_key, &dst_key, overwrite, false);
            }
            x if x == DeltaOp::AppendStripe as u8 => {
                let fk = dec.str()?;
                let expect_idx = dec.u32()? as usize;
                let prev_chunk_size = dec.u32()?;
                let cid = dec.u64()?;
                let k = dec.u8()? as usize;
                let mut slots = Vec::with_capacity(k);
                for _ in 0..k {
                    slots.push(DiskSlot {
                        node_id: dec.u32()?,
                        disk_id: dec.u32()? as u16,
                    });
                }
                let is_reopen = dec.bool()?;
                let owner_client_id = dec.u64()?;
                let pid = self.intern_disk_slots(slots);
                let seq = cid & 0x0000_FFFF_FFFF_FFFF;
                self.next_local_chunk_seq.fetch_max(seq + 1, Ordering::Relaxed);

                let bidx = fsm_bucket_idx(&fk);
                let dict = self.placement.read().unwrap();
                let mut bkt = self.buckets[bidx].write().unwrap();
                if let Some(old_b) = bkt.blobs.get(&fk).cloned() {
                    if old_b.last_epoch >= ep || old_b.chunks.len() > expect_idx {
                        return Ok(());
                    }
                    bkt.unindex_blob(&old_b, &dict);
                    let mut b = old_b;
                    b.last_epoch = ep;
                    if let Some(prev) = b.chunks.last_mut() {
                        if is_reopen {
                            if b.state == BlobState::Open {
                                prev.size = prev_chunk_size;
                            }
                        } else if prev_chunk_size > 0 {
                            prev.size = prev_chunk_size;
                        }
                    }
                    b.size = b.chunks.iter().map(|c| c.size as u64).sum();
                    if is_reopen {
                        b.state = BlobState::Open;
                        b.owner_client_id = owner_client_id;
                        b.version += 1;
                    }
                    b.chunks.push(CompactStripe {
                        chunk_id: cid,
                        placement_id: pid,
                        size: 0,
                    });
                    bkt.index_blob(&fk, &b, &dict);
                    bkt.blobs.insert(fk, b);
                }
                self.epoch.fetch_max(ep, Ordering::Relaxed);
            }
            x if x == DeltaOp::ReplaceLastStripe as u8 => {
                let fk = dec.str()?;
                let expect_idx = dec.u32()? as usize;
                let cid = dec.u64()?;
                let k = dec.u8()? as usize;
                let mut slots = Vec::with_capacity(k);
                for _ in 0..k {
                    slots.push(DiskSlot {
                        node_id: dec.u32()?,
                        disk_id: dec.u32()? as u16,
                    });
                }
                let pid = self.intern_disk_slots(slots);
                let seq = cid & 0x0000_FFFF_FFFF_FFFF;
                self.next_local_chunk_seq.fetch_max(seq + 1, Ordering::Relaxed);

                let bidx = fsm_bucket_idx(&fk);
                let dict = self.placement.read().unwrap();
                let mut bkt = self.buckets[bidx].write().unwrap();
                if let Some(old_b) = bkt.blobs.get(&fk).cloned() {
                    if old_b.last_epoch >= ep {
                        return Ok(());
                    }
                    bkt.unindex_blob(&old_b, &dict);
                    let mut b = old_b;
                    b.last_epoch = ep;
                    let cs = CompactStripe {
                        chunk_id: cid,
                        placement_id: pid,
                        size: 0,
                    };
                    if let Some(slot) = b.chunks.get_mut(expect_idx) {
                        *slot = cs;
                    } else if let Some(last) = b.chunks.last_mut() {
                        *last = cs;
                    } else {
                        b.chunks.push(cs);
                    }
                    bkt.index_blob(&fk, &b, &dict);
                    bkt.blobs.insert(fk, b);
                }
                self.epoch.fetch_max(ep, Ordering::Relaxed);
            }
            x if x == DeltaOp::SealBlob as u8 => {
                let fk = dec.str()?;
                let commit = dec.bool()?;
                let size = dec.u64()?;
                let n_stripes = dec.u32()? as usize;
                let mut stripe_sizes = Vec::with_capacity(n_stripes);
                for _ in 0..n_stripes {
                    stripe_sizes.push(dec.u32()?);
                }
                let bidx = fsm_bucket_idx(&fk);
                let mut bkt = self.buckets[bidx].write().unwrap();
                if let Some(b) = bkt.blobs.get_mut(&fk) {
                    if b.last_epoch >= ep {
                        return Ok(());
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
                }
                self.epoch.fetch_max(ep, Ordering::Relaxed);
            }
            x if x == DeltaOp::PatchReplica as u8 => {
                let fk = dec.str()?;
                let chunk_idx = dec.u32()?;
                let old_nid = dec.u32()?;
                let old_did = dec.u32()?;
                let new_nid = dec.u32()?;
                let new_did = dec.u32()?;
                let new_cid = dec.u64()?;
                let new_addr = dec.str()?;
                if !new_addr.is_empty() {
                    let mut dict = self.placement.write().unwrap();
                    dict.node_addrs.insert(new_nid, new_addr);
                    self.publish_placement_snapshot(&dict);
                }
                let old_slot = DiskSlot {
                    node_id: old_nid,
                    disk_id: old_did as u16,
                };
                let new_slot = DiskSlot {
                    node_id: new_nid,
                    disk_id: new_did as u16,
                };
                let bidx = fsm_bucket_idx(&fk);
                let existing_pid = self.buckets[bidx]
                    .read()
                    .unwrap()
                    .blobs
                    .get(&fk)
                    .and_then(|b| {
                        if b.last_epoch >= ep {
                            None
                        } else {
                            b.chunks.get(chunk_idx as usize).map(|c| c.placement_id)
                        }
                    });
                let new_pid_opt = existing_pid.and_then(|pid| {
                    let mut slots = self
                        .placement
                        .read()
                        .unwrap()
                        .replica_sets
                        .get(pid as usize)
                        .cloned()?;
                    let pos = slots.iter().position(|&s| s == old_slot)?;
                    slots[pos] = new_slot;
                    Some(self.intern_disk_slots(slots))
                });
                if let Some(new_pid) = new_pid_opt {
                    {
                        let dict = self.placement.read().unwrap();
                        let mut bkt = self.buckets[bidx].write().unwrap();
                        if let Some(old_b) = bkt.blobs.get(&fk).cloned() {
                            if old_b.last_epoch < ep {
                                bkt.unindex_blob(&old_b, &dict);
                                let mut b = old_b;
                                if let Some(cs) = b.chunks.get_mut(chunk_idx as usize) {
                                    cs.placement_id = new_pid;
                                    cs.chunk_id = new_cid;
                                    b.version += 1;
                                    b.last_epoch = ep;
                                }
                                bkt.index_blob(&fk, &b, &dict);
                                bkt.blobs.insert(fk.clone(), b);
                            }
                        }
                    }
                    // Release `buckets` & `placement` BEFORE touching `reported_bad` (strict leaf lock).
                    self.reported_bad
                        .write()
                        .unwrap()
                        .remove(&(fk, chunk_idx, old_nid, old_did));
                }
                self.epoch.fetch_max(ep, Ordering::Relaxed);
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn encode_all(&self) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u64(self.epoch.load(Ordering::Relaxed));
        enc.u64(self.next_blob_id.load(Ordering::Relaxed));
        {
            let dict = self.placement.read().unwrap();
            enc.u32(dict.node_addrs.len() as u32);
            for (&nid, addr) in &dict.node_addrs {
                enc.u32(nid);
                enc.str(addr);
            }
            enc.u32(dict.replica_sets.len() as u32);
            for rs in &dict.replica_sets {
                enc.u32(rs.len() as u32);
                for s in rs {
                    enc.u32(s.node_id);
                    enc.u32(s.disk_id as u32);
                }
            }
        }
        // Zero-clone direct streaming encode (also merges cold SSTable entries if LSM has flushed!).
        if !self.lsm.has_sstables() {
            let mut blob_cnt = 0u32;
            for bkt in &self.buckets {
                blob_cnt += bkt.read().unwrap().blobs.len() as u32;
            }
            enc.u32(blob_cnt);
            for bkt in &self.buckets {
                let guard = bkt.read().unwrap();
                for b in guard.blobs.values() {
                    enc.u64(b.blob_id);
                    enc.str(&b.bucket);
                    enc.str(&b.key);
                    enc.u8(b.state as u8);
                    enc.u64(b.owner_client_id);
                    enc.u64(b.size);
                    enc.u64(b.version);
                    enc.u64(b.chunk_size);
                    enc.str(&b.storage_profile);
                    enc.u32(b.chunks.len() as u32);
                    for cs in &b.chunks {
                        enc.u64(cs.chunk_id);
                        enc.u32(cs.placement_id);
                        enc.u32(cs.size);
                    }
                }
            }
        } else {
            let mut merged: BTreeMap<String, Option<CompactBlob>> = BTreeMap::new();
            let ep = self.epoch.load(Ordering::Relaxed);
            if let Some(ref store) = self.backing_store {
                if let Ok(sst_items) = self.lsm.scan_prefix(store, "", "", 0) {
                    for (k, v) in sst_items {
                        match v {
                            LsmValue::Put(raw) => {
                                if let Ok(cb) = Self::decode_compact_blob_entry(&raw, ep) {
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
            for bkt in &self.buckets {
                let guard = bkt.read().unwrap();
                for (k, b) in &guard.blobs {
                    merged.insert(k.clone(), Some(b.clone()));
                }
                for tk in &guard.tombstones {
                    merged.insert(tk.clone(), None);
                }
            }
            let live_cnt = merged.values().filter(|v| v.is_some()).count() as u32;
            enc.u32(live_cnt);
            for opt_b in merged.values() {
                if let Some(b) = opt_b {
                    enc.u64(b.blob_id);
                    enc.str(&b.bucket);
                    enc.str(&b.key);
                    enc.u8(b.state as u8);
                    enc.u64(b.owner_client_id);
                    enc.u64(b.size);
                    enc.u64(b.version);
                    enc.u64(b.chunk_size);
                    enc.str(&b.storage_profile);
                    enc.u32(b.chunks.len() as u32);
                    for cs in &b.chunks {
                        enc.u64(cs.chunk_id);
                        enc.u32(cs.placement_id);
                        enc.u32(cs.size);
                    }
                }
            }
        }
        let mut trash_cnt = 0u32;
        for bkt in &self.buckets {
            trash_cnt += bkt.read().unwrap().trash.len() as u32;
        }
        enc.u32(trash_cnt);
        for bkt in &self.buckets {
            let guard = bkt.read().unwrap();
            for tr in guard.trash.values() {
                enc.u64(tr.trash_id);
                enc.u64(tr.deleted_at_ms);
                enc.u64(tr.expire_at_ms);
                let b = &tr.blob;
                enc.u64(b.blob_id);
                enc.str(&b.bucket);
                enc.str(&b.key);
                enc.u8(b.state as u8);
                enc.u64(b.owner_client_id);
                enc.u64(b.size);
                enc.u64(b.version);
                enc.u64(b.chunk_size);
                enc.str(&b.storage_profile);
                enc.u32(b.chunks.len() as u32);
                for cs in &b.chunks {
                    enc.u64(cs.chunk_id);
                    enc.u32(cs.placement_id);
                    enc.u32(cs.size);
                }
            }
        }
        enc.into_bytes()
    }

    pub(super) fn decode_into(&self, raw: &[u8]) -> Result<u64> {
        let mut dec = Decoder::new(raw);
        let epoch = dec.u64()?;
        let next_blob_id = dec.u64()?;

        let mut new_dict = PlacementDict::new();
        let n_nodes = dec.u32()? as usize;
        for _ in 0..n_nodes {
            let nid = dec.u32()?;
            let addr = dec.str()?;
            new_dict.node_addrs.insert(nid, addr);
        }

        let n_rs = dec.u32()? as usize;
        for _ in 0..n_rs {
            let k = dec.u32()? as usize;
            let mut slots = Vec::with_capacity(k);
            for _ in 0..k {
                let node_id = dec.u32()?;
                let disk_id = dec.u32()? as u16;
                slots.push(DiskSlot { node_id, disk_id });
            }
            new_dict.intern_placement(slots);
        }

        let mut max_seq = 10_000u64;
        let mut new_buckets: Vec<FsmBucket> = (0..NUM_FSM_SHARDS).map(|_| FsmBucket::new()).collect();
        let n_blobs = dec.u32()? as usize;
        for _ in 0..n_blobs {
            let blob_id = dec.u64()?;
            let bucket = dec.str()?;
            let key = dec.str()?;
            let state = BlobState::from_u8(dec.u8()?).unwrap_or(BlobState::Committed);
            let owner_client_id = dec.u64()?;
            let size = dec.u64()?;
            let version = dec.u64()?;
            let chunk_size = dec.u64()?;
            let storage_profile = dec.str()?;
            let n_c = dec.u32()? as usize;
            let mut chunks = Vec::with_capacity(n_c);
            for _ in 0..n_c {
                let chunk_id = dec.u64()?;
                let seq = chunk_id & 0x0000_FFFF_FFFF_FFFF;
                if seq >= max_seq {
                    max_seq = seq + 1;
                }
                chunks.push(CompactStripe {
                    chunk_id,
                    placement_id: dec.u32()?,
                    size: dec.u32()?,
                });
            }
            let fk = BlobMeta::full_key(&bucket, &key);
            let bidx = fsm_bucket_idx(&fk);
            let b = CompactBlob {
                blob_id,
                last_epoch: epoch,
                bucket,
                key,
                state,
                owner_client_id,
                size,
                version,
                chunk_size,
                storage_profile,
                chunks,
            };
            new_buckets[bidx].index_blob(&fk, &b, &new_dict);
            new_buckets[bidx].mark_dirty(&fk);
            new_buckets[bidx].blobs.insert(fk, b);
        }

        // Trash / Recycle Bin section.
        let n_trash = dec.u32()? as usize;
        for _ in 0..n_trash {
                let trash_id = dec.u64()?;
                let deleted_at_ms = dec.u64()?;
                let expire_at_ms = dec.u64()?;
                let blob_id = dec.u64()?;
                let bucket = dec.str()?;
                let key = dec.str()?;
                let state = BlobState::from_u8(dec.u8()?).unwrap_or(BlobState::Deleted);
                let owner_client_id = dec.u64()?;
                let size = dec.u64()?;
                let version = dec.u64()?;
                let chunk_size = dec.u64()?;
                let storage_profile = dec.str()?;
                let n_c = dec.u32()? as usize;
                let mut chunks = Vec::with_capacity(n_c);
                for _ in 0..n_c {
                    let chunk_id = dec.u64()?;
                    let seq = chunk_id & 0x0000_FFFF_FFFF_FFFF;
                    if seq >= max_seq {
                        max_seq = seq + 1;
                    }
                    chunks.push(CompactStripe {
                        chunk_id,
                        placement_id: dec.u32()?,
                        size: dec.u32()?,
                    });
                }
                let fk = BlobMeta::full_key(&bucket, &key);
                let bidx = fsm_bucket_idx(&fk);
                let b = CompactBlob {
                    blob_id,
                    last_epoch: epoch,
                    bucket,
                    key,
                    state,
                    owner_client_id,
                    size,
                    version,
                    chunk_size,
                    storage_profile,
                    chunks,
                };
                let fk_tr = BlobMeta::full_key(&b.bucket, &b.key);
                new_buckets[bidx].trash.insert(
                    trash_id,
                    TrashEntry {
                        trash_id,
                        deleted_at_ms,
                        expire_at_ms,
                        blob: b,
                    },
                );
                new_buckets[bidx].trash_by_key.insert(fk_tr, trash_id);
        }

        {
            let mut dict = self.placement.write().unwrap();
            *dict = new_dict;
            self.publish_placement_snapshot(&dict);
        }
        for (i, nb) in new_buckets.into_iter().enumerate() {
            *self.buckets[i].write().unwrap() = nb;
        }
        self.epoch.store(epoch, Ordering::Relaxed);
        self.next_blob_id.store(next_blob_id.max(1), Ordering::Relaxed);
        self.next_local_chunk_seq.fetch_max(max_seq, Ordering::Relaxed);
        Ok(epoch)
    }
}

pub(super) struct MetaStateMachine {
    pub(super) shard_id: MetaShardId,
    pub(super) start_key: String,
    pub(super) end_key: String,
    pub(super) peer_addrs: Vec<String>,
    pub(super) root: RootClient,
    pub(super) state: Arc<MetaState>,
    pub(super) backing_store: Option<Arc<ChunkStore>>,
    pub(super) wal_ops_since_ckpt: AtomicU64,
    pub(super) wal_lock: Mutex<()>,
    /// Serializes A/B Manifest writes between the Flush thread and the Compaction thread.
    pub(super) manifest_lock: Mutex<()>,
}

impl MetaStateMachine {
    pub(super) fn slot_ids(&self) -> (ChunkId, ChunkId, ChunkId) {
        let base = META_CHUNK_BASE + (self.shard_id as u64) * 4;
        (base, base + 1, base + 2) // (ckpt_a, ckpt_b, delta_wal)
    }

    pub(super) fn persist_checkpoint(&self, bytes: &[u8], epoch: u64) {
        if let Some(ref store) = self.backing_store {
            let (a, b, wal) = self.slot_ids();
            let _m_guard = self.manifest_lock.lock().unwrap();
            // Write crash-safe A/B Checkpoint WITHOUT holding `wal_lock` so foreground
            // Group-Commit WAL appends NEVER stall during background compaction!
            if persist_ab_snapshot(store, a, b, epoch, bytes).is_ok() {
                let _wal_guard = self.wal_lock.lock().unwrap();
                let _ = store.delete_chunk(wal);
                let _ = store.create_chunk(wal, epoch.max(1));
                let _ = store.sync();
                self.wal_ops_since_ckpt.store(0, Ordering::Relaxed);
            }
        }
    }

    /// Append a tiny CRC32C-framed Delta WAL record (`[magic|len|crc32c|payload]`) to `wal_chunk`.
    pub(super) fn persist_delta(&self, delta_payload: &[u8]) {
        self.persist_delta_batch(&[delta_payload.to_vec()]);
    }

    /// Group-Commit batched WAL writer: packs N CRC32C-framed Delta records into a single
    /// contiguous NVMe `append_chunk` + 1 single `sync()`, amortizing disk flush latency across N ops!
    pub(super) fn persist_delta_batch(&self, deltas: &[Vec<u8>]) {
        if deltas.is_empty() {
            return;
        }
        let Some(ref store) = self.backing_store else {
            return;
        };
        let total_len: usize = deltas.iter().map(|d| 12 + d.len()).sum();
        let mut buf = Vec::with_capacity(total_len);
        for d in deltas {
            buf.extend_from_slice(&DELTA_MAGIC.to_le_bytes());
            buf.extend_from_slice(&(d.len() as u32).to_le_bytes());
            buf.extend_from_slice(&crc32c(d).to_le_bytes());
            buf.extend_from_slice(d);
        }

        let _wal_guard = self.wal_lock.lock().unwrap();
        let (_, _, wal) = self.slot_ids();
        // O(1) zero-allocation existence check (NEVER call `stat_chunk`, which clones `Vec<Extent>` = O(N)!).
        if store.stat_chunk_summary(wal).is_err() {
            let _ = store.create_chunk(wal, 1);
        }
        // 1x Zero-Write-Amplification Single-IO NVMe FUA Commit (Self-Describing Shared Log)!
        let _ = store.append_chunk_sync(wal, &buf);
        self.wal_ops_since_ckpt
            .fetch_add(deltas.len() as u64, Ordering::Relaxed);
    }

    /// Zero-2×-Memory LSM Flush + A/B Manifest Checkpoint (with optional inline compaction).
    pub(super) fn persist_lsm_checkpoint(&self) {
        self.persist_lsm_checkpoint_with_compact(true);
    }

    pub(super) fn persist_lsm_checkpoint_with_compact(&self, run_inline_compact: bool) {
        if let Ok(Some((manifest_bytes, epoch))) =
            self.state.flush_and_encode_lsm_manifest(run_inline_compact)
        {
            self.persist_checkpoint(&manifest_bytes, epoch);
        }
    }

    /// Dedicated background L0 -> L1 range-overlap throttled compaction + atomic A/B Manifest update
    /// (does NOT truncate active Delta WAL, so Flush & Compaction run completely independently!).
    pub(super) fn run_background_compaction(&self) {
        let Some(ref store) = self.backing_store else {
            return;
        };
        if let Ok(true) = self.state.lsm.maybe_compact(store, false) {
            let (a, b, _) = self.slot_ids();
            let _m_guard = self.manifest_lock.lock().unwrap();
            let (manifest_bytes, epoch) = self.state.encode_lsm_manifest_bytes();
            let _ = persist_ab_snapshot(store, a, b, epoch, &manifest_bytes);
        }
    }

    pub(super) fn recover_from_store(store: &Arc<ChunkStore>, shard_id: MetaShardId) -> MetaState {
        let base = META_CHUNK_BASE + (shard_id as u64) * 4;
        let (a, b, wal) = (base, base + 1, base + 2);

        let st = match load_ab_snapshot(store, a, b) {
            Some((_, raw)) => MetaState::decode_lsm_manifest(Arc::clone(store), shard_id, &raw)
                .unwrap_or_else(|_| MetaState::new_with_store(shard_id, Some(Arc::clone(store)))),
            None => MetaState::new_with_store(shard_id, Some(Arc::clone(store))),
        };

        // Replay CRC32C-verified incremental Delta WAL records written after the last checkpoint.
        if let Ok(meta) = store.stat_chunk(wal) {
            if meta.size > 0 {
                if let Ok(raw) = store.read_chunk(wal, 0, meta.size as usize) {
                    let mut pos = 0usize;
                    while pos + 12 <= raw.len() {
                        let magic = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap());
                        let len = u32::from_le_bytes(raw[pos + 4..pos + 8].try_into().unwrap()) as usize;
                        let crc = u32::from_le_bytes(raw[pos + 8..pos + 12].try_into().unwrap());
                        pos += 12;
                        if magic != DELTA_MAGIC || pos + len > raw.len() {
                            break;
                        }
                        let payload = &raw[pos..pos + len];
                        pos += len;
                        if crc32c(payload) != crc {
                            break;
                        }
                        let _ = st.apply_delta(payload);
                    }
                }
            }
        }
        st
    }
}

impl RaftStateMachine for MetaStateMachine {
    fn export_snapshot(&self) -> Vec<u8> {
        self.state.encode_all()
    }

    fn import_snapshot(&self, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.state.lsm.clear(self.backing_store.as_deref());
        self.state.decode_into(data)?;
        self.persist_lsm_checkpoint();
        Ok(())
    }

    fn apply_replicated_delta(&self, delta: &[u8]) -> Result<()> {
        if delta.is_empty() {
            return Ok(());
        }
        self.state.apply_delta(delta)?;
        self.persist_delta(delta);
        Ok(())
    }

    fn persist_replicated_delta_batch(&self, deltas: &[Vec<u8>]) {
        self.persist_delta_batch(deltas);
    }

    fn apply_committed_delta_batch(&self, deltas: &[Vec<u8>]) -> Result<()> {
        if deltas.is_empty() {
            return Ok(());
        }
        for d in deltas {
            if !d.is_empty() {
                self.state.apply_delta(d)?;
            }
        }
        Ok(())
    }

    /// Follower hot path: pipelined 4-way key-partitioned apply with ZERO batch-end join waits!
    /// Cross-key ops automatically trigger an on-demand `barrier()` before running sequentially.
    fn apply_committed_delta_batch_owned(&self, deltas: Vec<Vec<u8>>) -> Result<()> {
        ApplyShardPool::global().submit_pipelined(&self.state, deltas)
    }

    fn flush_pending_applies(&self) {
        ApplyShardPool::global().barrier();
    }

    fn apply_replicated_delta_batch(&self, deltas: &[Vec<u8>]) -> Result<()> {
        self.apply_committed_delta_batch(deltas)?;
        self.persist_delta_batch(deltas);
        Ok(())
    }

    fn on_become_leader(&self, term: u64, leader_addr: &str) {
        println!(
            "[xstor-meta{}] Elected Meta-Shard {} LEADER at {} (term={}, peers={})",
            self.shard_id,
            self.shard_id,
            leader_addr,
            term,
            self.peer_addrs.len()
        );
        let _ = self.root.register_meta_shard(&MetaShardRoute {
            shard_id: self.shard_id,
            start_key: self.start_key.clone(),
            end_key: self.end_key.clone(),
            leader_addr: leader_addr.to_string(),
            peer_addrs: self.peer_addrs.clone(),
            placements: Vec::new(),
            epoch: term,
        });
    }
}

