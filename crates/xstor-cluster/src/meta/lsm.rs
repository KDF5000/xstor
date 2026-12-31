//! Purpose-Built Lightweight ChunkStore-Backed LSM-Tree (`MetaLsmEngine`) for `xstor` Meta-Shards.
//!
//! Designed specifically for high-throughput Colossus-style Metadata Shards without RocksDB C++ FFI:
//! - **Zero 2× Checkpoint Memory Spike**: Streams sorted MemTable entries directly into immutable
//!   4 KiB-paged SSTable Chunks on `ChunkStore` using a single reusable 4 KiB buffer (`O(1)` RAM).
//! - **O(1) Manifest Checkpoints**: A/B Checkpoint slots store only a tiny few-KB `LsmManifest`
//!   (active L0/L1 SSTable list + PlacementDict + Trash), eliminating full-dataset rewrites.
//! - **Fast Point Lookups**: Per-SSTable in-RAM Bloom Filter (10 bits/key, <1% FPR) + Sparse Block
//!   Index (~1 entry per 4 KiB block) + 16-way Sharded Bounded BlockCache.
//! - **Streaming K-Way Leveled Compaction (L0 → L1)**: Merges L0 into non-overlapping sorted L1
//!   SSTables using `O(K × 4 KiB)` RAM, drops overwritten versions & tombstones, and deletes
//!   obsolete SSTable Chunks via `ChunkStore::delete_chunk`.

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BinaryHeap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use xstor_core::{crc32c, ChunkId, Result, XstorError};
use xstor_engine::ChunkStore;

use crate::types::MetaShardId;
use crate::wire::{Decoder, Encoder};

/// Magic bytes for an immutable LSM SSTable Chunk footer (`"XSST"`).
const SST_MAGIC: u32 = 0x5853_5354;
const SST_VERSION: u32 = 1;
const SST_FOOTER_LEN: usize = 44;
/// Target uncompressed data block size (4 KiB = 1 NVMe page!).
const SST_BLOCK_TARGET_BYTES: usize = 4096;
/// Target L1 SSTable size during compaction (16 MiB).
const L1_TARGET_SST_BYTES: usize = 16 * 1024 * 1024;
/// Number of L0 SSTables that triggers background L0 -> L1 compaction.
pub const L0_COMPACTION_TRIGGER: usize = 4;

/// Magic header for an A/B Checkpoint containing an LSM Manifest (`"XLSM"`).
pub const LSM_MANIFEST_MAGIC: u32 = 0x584C_534D;

/// Disjoint ChunkId namespace for Meta-Shard LSM SSTable Chunks on `ChunkStore`.
/// `META_CHUNK_BASE` uses `0xFFFF_0000_0000_0000 + shard_id * 4`;
/// `LSM_SST_CHUNK_BASE` uses `0xFFFE_0000_0000_0000 | (shard_id << 32) | sst_id`.
pub const LSM_SST_CHUNK_BASE: ChunkId = 0xFFFE_0000_0000_0000;

#[inline]
pub fn sst_chunk_id(shard_id: MetaShardId, sst_id: u64) -> ChunkId {
    LSM_SST_CHUNK_BASE | ((shard_id as u64) << 32) | (sst_id & 0xFFFF_FFFF)
}

/// Entry kind stored inside an SSTable data block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum EntryKind {
    Put = 1,
    Tombstone = 2,
}

/// Value stored in LSM (either a serialized `CompactBlob` payload or a `Tombstone`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LsmValue {
    Put(Vec<u8>),
    Tombstone,
}

/// Compact metadata describing one immutable SSTable Chunk (persisted in the Manifest).
#[derive(Debug, Clone)]
pub struct SstMeta {
    pub sst_id: u64,
    pub chunk_id: ChunkId,
    pub level: u8,
    pub min_key: String,
    pub max_key: String,
    pub entry_count: u64,
    pub data_bytes: u64,
}

/// Sparse index entry for one 4 KiB data block inside an SSTable Chunk.
#[derive(Debug, Clone)]
struct IndexEntry {
    first_key: String,
    offset: u64,
    len: u32,
}

/// Lightweight 10-bit/key Kirsh-Mitzenmacher Bloom Filter (<1% false positive rate).
#[derive(Debug, Clone)]
struct BloomFilter {
    bits: Vec<u8>,
    num_bits: u32,
    k: u8,
}

impl BloomFilter {
    fn build(hashes: &[u64]) -> Self {
        let n = hashes.len().max(1);
        let num_bits = ((n * 10).max(64) as u32).next_multiple_of(8);
        let mut bits = vec![0u8; (num_bits / 8) as usize];
        let k = 7u8;
        for &h1 in hashes {
            let h2 = splitmix64(h1);
            for i in 0..(k as u64) {
                let bit = (h1.wrapping_add(i.wrapping_mul(h2)) % (num_bits as u64)) as usize;
                bits[bit / 8] |= 1u8 << (bit % 8);
            }
        }
        Self { bits, num_bits, k }
    }

    #[inline]
    fn hash_key(key: &str) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in key.as_bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h
    }

    #[inline]
    fn may_contain(&self, key: &str) -> bool {
        if self.num_bits == 0 || self.bits.is_empty() {
            return true;
        }
        let h1 = Self::hash_key(key);
        let h2 = splitmix64(h1);
        for i in 0..(self.k as u64) {
            let bit = (h1.wrapping_add(i.wrapping_mul(h2)) % (self.num_bits as u64)) as usize;
            if (self.bits[bit / 8] & (1u8 << (bit % 8))) == 0 {
                return false;
            }
        }
        true
    }

    fn encode(&self) -> Vec<u8> {
        let mut enc = Encoder::new();
        enc.u32(self.num_bits);
        enc.u8(self.k);
        enc.bytes(&self.bits);
        enc.into_bytes()
    }

    fn decode(raw: &[u8]) -> Result<Self> {
        let mut dec = Decoder::new(raw);
        let num_bits = dec.u32()?;
        let k = dec.u8()?;
        let bits = dec.bytes()?;
        Ok(Self { bits, num_bits, k })
    }
}

#[inline]
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// 16-way sharded bounded BlockCache keeping hot 4 KiB SSTable blocks in RAM without OOM.
const CACHE_SHARDS: usize = 16;

struct BlockCacheShard {
    map: HashMap<(ChunkId, u64), Arc<Vec<u8>>>,
    order: std::collections::VecDeque<(ChunkId, u64)>,
    used_bytes: usize,
}

pub struct BlockCache {
    shards: Vec<Mutex<BlockCacheShard>>,
    max_bytes_per_shard: usize,
}

impl BlockCache {
    pub fn new(total_capacity_bytes: usize) -> Self {
        let max_bytes_per_shard = (total_capacity_bytes / CACHE_SHARDS).max(64 * 1024);
        let shards = (0..CACHE_SHARDS)
            .map(|_| {
                Mutex::new(BlockCacheShard {
                    map: HashMap::new(),
                    order: std::collections::VecDeque::new(),
                    used_bytes: 0,
                })
            })
            .collect();
        Self {
            shards,
            max_bytes_per_shard,
        }
    }

    #[inline]
    fn shard_idx(chunk_id: ChunkId, offset: u64) -> usize {
        ((chunk_id.wrapping_mul(31) ^ (offset >> 12)) as usize) & (CACHE_SHARDS - 1)
    }

    pub fn get(&self, chunk_id: ChunkId, offset: u64) -> Option<Arc<Vec<u8>>> {
        let s = self.shards[Self::shard_idx(chunk_id, offset)]
            .lock()
            .unwrap();
        s.map.get(&(chunk_id, offset)).cloned()
    }

    pub fn insert(&self, chunk_id: ChunkId, offset: u64, block: Arc<Vec<u8>>) {
        let sz = block.len();
        let mut s = self.shards[Self::shard_idx(chunk_id, offset)]
            .lock()
            .unwrap();
        let key = (chunk_id, offset);
        if s.map.contains_key(&key) {
            return;
        }
        while s.used_bytes + sz > self.max_bytes_per_shard {
            if let Some(old_k) = s.order.pop_front() {
                if let Some(old_v) = s.map.remove(&old_k) {
                    s.used_bytes = s.used_bytes.saturating_sub(old_v.len());
                }
            } else {
                break;
            }
        }
        s.used_bytes += sz;
        s.map.insert(key, block);
        s.order.push_back(key);
    }

    pub fn evict_chunk(&self, chunk_id: ChunkId) {
        for shard in &self.shards {
            let mut s = shard.lock().unwrap();
            let mut removed = 0usize;
            s.map.retain(|&(cid, _), v| {
                if cid == chunk_id {
                    removed += v.len();
                    false
                } else {
                    true
                }
            });
            s.used_bytes = s.used_bytes.saturating_sub(removed);
        }
    }
}

/// Immutable in-RAM handle to an on-disk SSTable Chunk (holds ONLY tiny index + Bloom filter!).
pub struct SstReader {
    pub meta: SstMeta,
    index: Vec<IndexEntry>,
    bloom: BloomFilter,
}

impl SstReader {
    /// Open an existing SSTable Chunk by reading ONLY its 44-byte footer, sparse index, and Bloom filter.
    pub fn open(store: &ChunkStore, meta: SstMeta) -> Result<Self> {
        let (_, _, chunk_size) = store.stat_chunk_summary(meta.chunk_id)?;
        if (chunk_size as usize) < SST_FOOTER_LEN {
            return Err(XstorError::Corruption(format!(
                "SSTable chunk {} truncated (size={})",
                meta.chunk_id, chunk_size
            )));
        }
        let footer_off = chunk_size - SST_FOOTER_LEN as u64;
        let fraw = store.read_chunk(meta.chunk_id, footer_off, SST_FOOTER_LEN)?;
        let magic = u32::from_le_bytes(fraw[0..4].try_into().unwrap());
        let ver = u32::from_le_bytes(fraw[4..8].try_into().unwrap());
        let idx_off = u64::from_le_bytes(fraw[8..16].try_into().unwrap());
        let idx_len = u32::from_le_bytes(fraw[16..20].try_into().unwrap());
        let bloom_off = u64::from_le_bytes(fraw[20..28].try_into().unwrap());
        let bloom_len = u32::from_le_bytes(fraw[28..32].try_into().unwrap());
        let entry_count = u64::from_le_bytes(fraw[32..40].try_into().unwrap());
        let footer_crc = u32::from_le_bytes(fraw[40..44].try_into().unwrap());
        if magic != SST_MAGIC || ver != SST_VERSION || crc32c(&fraw[0..40]) != footer_crc {
            return Err(XstorError::Corruption(format!(
                "SSTable chunk {} bad footer magic/crc",
                meta.chunk_id
            )));
        }

        let idx_raw = store.read_chunk(meta.chunk_id, idx_off, idx_len as usize)?;
        let mut dec = Decoder::new(&idx_raw);
        let n_idx = dec.u32()? as usize;
        let mut index = Vec::with_capacity(n_idx);
        for _ in 0..n_idx {
            let first_key = dec.str()?;
            let offset = dec.u64()?;
            let len = dec.u32()?;
            index.push(IndexEntry {
                first_key,
                offset,
                len,
            });
        }

        let bloom_raw = store.read_chunk(meta.chunk_id, bloom_off, bloom_len as usize)?;
        let bloom = BloomFilter::decode(&bloom_raw)?;

        let mut meta = meta;
        meta.entry_count = entry_count;
        Ok(Self { meta, index, bloom })
    }

    fn read_block(
        &self,
        store: &ChunkStore,
        cache: &BlockCache,
        blk_idx: usize,
    ) -> Result<Arc<Vec<u8>>> {
        let entry = &self.index[blk_idx];
        if let Some(hit) = cache.get(self.meta.chunk_id, entry.offset) {
            return Ok(hit);
        }
        let raw = store.read_chunk(self.meta.chunk_id, entry.offset, entry.len as usize)?;
        if raw.len() < 8 {
            return Err(XstorError::Corruption("SSTable block truncated".into()));
        }
        let payload_len = u32::from_le_bytes(raw[0..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(raw[4..8].try_into().unwrap());
        if 8 + payload_len > raw.len() {
            return Err(XstorError::Corruption("SSTable block length mismatch".into()));
        }
        let payload = &raw[8..8 + payload_len];
        if crc32c(payload) != crc {
            return Err(XstorError::Corruption("SSTable block CRC32C mismatch".into()));
        }
        let arc = Arc::new(payload.to_vec());
        cache.insert(self.meta.chunk_id, entry.offset, Arc::clone(&arc));
        Ok(arc)
    }

    /// Point lookup with O(1) range check + Bloom filter + binary search over sparse index.
    pub fn get(
        &self,
        store: &ChunkStore,
        cache: &BlockCache,
        key: &str,
    ) -> Result<Option<LsmValue>> {
        if self.index.is_empty() || key < self.meta.min_key.as_str() || key > self.meta.max_key.as_str()
        {
            return Ok(None);
        }
        if !self.bloom.may_contain(key) {
            return Ok(None);
        }
        // Binary search the last block whose `first_key <= key`.
        let blk_idx = match self
            .index
            .binary_search_by(|e| e.first_key.as_str().cmp(key))
        {
            Ok(i) => i,
            Err(0) => return Ok(None),
            Err(i) => i - 1,
        };
        let block = self.read_block(store, cache, blk_idx)?;
        let mut pos = 0usize;
        while pos < block.len() {
            let (k, val, next) = decode_block_entry(&block, pos)?;
            pos = next;
            match k.cmp(key) {
                CmpOrdering::Equal => return Ok(Some(val)),
                CmpOrdering::Greater => return Ok(None),
                CmpOrdering::Less => {}
            }
        }
        Ok(None)
    }
}

#[inline]
fn decode_block_entry(block: &[u8], mut pos: usize) -> Result<(&str, LsmValue, usize)> {
    if pos + 5 > block.len() {
        return Err(XstorError::Corruption("SSTable entry header truncated".into()));
    }
    let kind = block[pos];
    pos += 1;
    let klen = u32::from_le_bytes(block[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    if pos + klen + 4 > block.len() {
        return Err(XstorError::Corruption("SSTable entry key truncated".into()));
    }
    let key = std::str::from_utf8(&block[pos..pos + klen])
        .map_err(|_| XstorError::Corruption("SSTable entry invalid utf8 key".into()))?;
    pos += klen;
    let vlen = u32::from_le_bytes(block[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    if pos + vlen > block.len() {
        return Err(XstorError::Corruption("SSTable entry val truncated".into()));
    }
    let val = if kind == EntryKind::Tombstone as u8 {
        LsmValue::Tombstone
    } else {
        LsmValue::Put(block[pos..pos + vlen].to_vec())
    };
    pos += vlen;
    Ok((key, val, pos))
}

/// Streaming O(1)-memory SSTable Chunk builder.
pub struct SstBuilder<'a> {
    store: &'a ChunkStore,
    sst_id: u64,
    chunk_id: ChunkId,
    level: u8,
    block_buf: Vec<u8>,
    cur_block_first_key: Option<String>,
    min_key: Option<String>,
    max_key: String,
    index: Vec<IndexEntry>,
    bloom_hashes: Vec<u64>,
    offset: u64,
    entry_count: u64,
}

impl<'a> SstBuilder<'a> {
    pub fn create(
        store: &'a ChunkStore,
        shard_id: MetaShardId,
        sst_id: u64,
        level: u8,
    ) -> Result<Self> {
        let chunk_id = sst_chunk_id(shard_id, sst_id);
        let _ = store.delete_chunk(chunk_id);
        store.create_chunk(chunk_id, 1)?;
        Ok(Self {
            store,
            sst_id,
            chunk_id,
            level,
            block_buf: Vec::with_capacity(SST_BLOCK_TARGET_BYTES + 256),
            cur_block_first_key: None,
            min_key: None,
            max_key: String::new(),
            index: Vec::new(),
            bloom_hashes: Vec::new(),
            offset: 0,
            entry_count: 0,
        })
    }

    pub fn written_bytes(&self) -> u64 {
        self.offset + self.block_buf.len() as u64
    }

    pub fn entry_count(&self) -> u64 {
        self.entry_count
    }

    /// Append one entry in strictly ascending key order.
    pub fn add(&mut self, key: &str, val: &LsmValue) -> Result<()> {
        if self.min_key.is_none() {
            self.min_key = Some(key.to_string());
        }
        if self.cur_block_first_key.is_none() {
            self.cur_block_first_key = Some(key.to_string());
        }
        self.max_key.clear();
        self.max_key.push_str(key);
        self.bloom_hashes.push(BloomFilter::hash_key(key));

        let kb = key.as_bytes();
        match val {
            LsmValue::Put(v) => {
                self.block_buf.push(EntryKind::Put as u8);
                self.block_buf
                    .extend_from_slice(&(kb.len() as u32).to_le_bytes());
                self.block_buf.extend_from_slice(kb);
                self.block_buf
                    .extend_from_slice(&(v.len() as u32).to_le_bytes());
                self.block_buf.extend_from_slice(v);
            }
            LsmValue::Tombstone => {
                self.block_buf.push(EntryKind::Tombstone as u8);
                self.block_buf
                    .extend_from_slice(&(kb.len() as u32).to_le_bytes());
                self.block_buf.extend_from_slice(kb);
                self.block_buf.extend_from_slice(&0u32.to_le_bytes());
            }
        }
        self.entry_count += 1;

        if self.block_buf.len() >= SST_BLOCK_TARGET_BYTES {
            self.flush_block()?;
        }
        Ok(())
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.block_buf.is_empty() {
            return Ok(());
        }
        let first_key = self.cur_block_first_key.take().unwrap_or_default();
        let payload_len = self.block_buf.len() as u32;
        let crc = crc32c(&self.block_buf);
        let mut frame = Vec::with_capacity(8 + self.block_buf.len());
        frame.extend_from_slice(&payload_len.to_le_bytes());
        frame.extend_from_slice(&crc.to_le_bytes());
        frame.extend_from_slice(&self.block_buf);
        self.block_buf.clear();

        self.store.append_chunk(self.chunk_id, &frame)?;
        self.index.push(IndexEntry {
            first_key,
            offset: self.offset,
            len: frame.len() as u32,
        });
        self.offset += frame.len() as u64;
        Ok(())
    }

    /// Seal & FUA-sync the SSTable Chunk and return its lightweight in-RAM `SstReader`.
    pub fn finish(mut self) -> Result<Option<Arc<SstReader>>> {
        if self.entry_count == 0 {
            let _ = self.store.delete_chunk(self.chunk_id);
            return Ok(None);
        }
        self.flush_block()?;

        let index_offset = self.offset;
        let mut idx_enc = Encoder::new();
        idx_enc.u32(self.index.len() as u32);
        for ie in &self.index {
            idx_enc.str(&ie.first_key);
            idx_enc.u64(ie.offset);
            idx_enc.u32(ie.len);
        }
        let idx_bytes = idx_enc.into_bytes();
        self.store.append_chunk(self.chunk_id, &idx_bytes)?;
        self.offset += idx_bytes.len() as u64;

        let bloom = BloomFilter::build(&self.bloom_hashes);
        let bloom_offset = self.offset;
        let bloom_bytes = bloom.encode();
        self.store.append_chunk(self.chunk_id, &bloom_bytes)?;
        self.offset += bloom_bytes.len() as u64;

        let mut footer = [0u8; SST_FOOTER_LEN];
        footer[0..4].copy_from_slice(&SST_MAGIC.to_le_bytes());
        footer[4..8].copy_from_slice(&SST_VERSION.to_le_bytes());
        footer[8..16].copy_from_slice(&index_offset.to_le_bytes());
        footer[16..20].copy_from_slice(&(idx_bytes.len() as u32).to_le_bytes());
        footer[20..28].copy_from_slice(&bloom_offset.to_le_bytes());
        footer[28..32].copy_from_slice(&(bloom_bytes.len() as u32).to_le_bytes());
        footer[32..40].copy_from_slice(&self.entry_count.to_le_bytes());
        let fcrc = crc32c(&footer[0..40]);
        footer[40..44].copy_from_slice(&fcrc.to_le_bytes());

        // Single FUA append for footer + seal!
        self.store.append_chunk_sync(self.chunk_id, &footer)?;
        let _ = self.store.seal_chunk(self.chunk_id);
        self.offset += SST_FOOTER_LEN as u64;

        let meta = SstMeta {
            sst_id: self.sst_id,
            chunk_id: self.chunk_id,
            level: self.level,
            min_key: self.min_key.unwrap_or_default(),
            max_key: self.max_key,
            entry_count: self.entry_count,
            data_bytes: self.offset,
        };
        Ok(Some(Arc::new(SstReader {
            meta,
            index: self.index,
            bloom,
        })))
    }
}

/// Streaming cursor over a single SSTable (holds at most 1× 4 KiB block in RAM!).
struct SstCursor<'a> {
    reader: Arc<SstReader>,
    store: &'a ChunkStore,
    cache: &'a BlockCache,
    blk_idx: usize,
    block: Option<Arc<Vec<u8>>>,
    pos: usize,
}

impl<'a> SstCursor<'a> {
    fn new(
        reader: Arc<SstReader>,
        store: &'a ChunkStore,
        cache: &'a BlockCache,
        seek_key: Option<&str>,
    ) -> Result<Self> {
        let start_blk = if let Some(sk) = seek_key {
            if reader.index.is_empty() || sk > reader.meta.max_key.as_str() {
                reader.index.len()
            } else {
                match reader
                    .index
                    .binary_search_by(|e| e.first_key.as_str().cmp(sk))
                {
                    Ok(i) => i,
                    Err(0) => 0,
                    Err(i) => i - 1,
                }
            }
        } else {
            0
        };
        Ok(Self {
            reader,
            store,
            cache,
            blk_idx: start_blk,
            block: None,
            pos: 0,
        })
    }

    fn next_entry(&mut self) -> Result<Option<(String, LsmValue)>> {
        loop {
            if let Some(ref blk) = self.block {
                if self.pos < blk.len() {
                    let (k, v, next_pos) = decode_block_entry(blk, self.pos)?;
                    let ks = k.to_string();
                    self.pos = next_pos;
                    return Ok(Some((ks, v)));
                }
                self.block = None;
                self.blk_idx += 1;
            }
            if self.blk_idx >= self.reader.index.len() {
                return Ok(None);
            }
            let blk = self.reader.read_block(self.store, self.cache, self.blk_idx)?;
            self.block = Some(blk);
            self.pos = 0;
        }
    }
}

/// Heap item for streaming K-way merge (min-heap by `(key, reverse_rank)` so newest rank wins!).
struct MergeItem {
    key: String,
    val: LsmValue,
    /// Higher rank = newer SSTable (L0 newest > L0 older > L1).
    rank: usize,
    cursor_idx: usize,
}

impl PartialEq for MergeItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.rank == other.rank
    }
}
impl Eq for MergeItem {}

impl Ord for MergeItem {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        // BinaryHeap is a max-heap; reverse key order for ascending keys,
        // and keep higher rank popping FIRST on equal keys so newest wins!
        other
            .key
            .cmp(&self.key)
            .then_with(|| self.rank.cmp(&other.rank))
    }
}

impl PartialOrd for MergeItem {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

struct LsmLevels {
    /// Newest last.
    l0: Vec<Arc<SstReader>>,
    /// Disjoint sorted key ranges.
    l1: Vec<Arc<SstReader>>,
}

/// Token-Bucket bandwidth rate limiter for background L0 -> L1 compaction I/O
/// (prevents compaction bursts from saturating the Meta NVMe disk or spiking Raft WAL latency).
struct CompactRateLimiter {
    bytes_per_sec: f64,
    burst: f64,
    state: Mutex<(f64, Instant)>,
}

impl CompactRateLimiter {
    fn new(mb_per_sec: u64) -> Self {
        let bps = (mb_per_sec as f64) * 1024.0 * 1024.0;
        let burst = (bps * 0.25).max(256.0 * 1024.0);
        Self {
            bytes_per_sec: bps,
            burst,
            state: Mutex::new((burst, Instant::now())),
        }
    }

    fn consume(&self, bytes: usize) {
        if self.bytes_per_sec <= 0.0 || bytes == 0 {
            return;
        }
        let need = bytes as f64;
        loop {
            let sleep_dur = {
                let mut g = self.state.lock().unwrap();
                let now = Instant::now();
                let dt = now.saturating_duration_since(g.1).as_secs_f64();
                g.0 = (g.0 + dt * self.bytes_per_sec).min(self.burst);
                g.1 = now;
                if g.0 >= need {
                    g.0 -= need;
                    return;
                }
                Duration::from_secs_f64(((need - g.0) / self.bytes_per_sec).min(0.05))
            };
            std::thread::sleep(sleep_dur);
        }
    }
}

/// Per-Meta-Shard ChunkStore-backed LSM-Tree engine.
pub struct MetaLsmEngine {
    shard_id: MetaShardId,
    levels: RwLock<LsmLevels>,
    has_ssts: AtomicBool,
    next_sst_id: AtomicU64,
    cache: BlockCache,
    compact_lock: Mutex<()>,
    compact_limiter: CompactRateLimiter,
}

impl MetaLsmEngine {
    pub fn new(shard_id: MetaShardId) -> Self {
        let cache_mb = std::env::var("XSTOR_META_BLOCK_CACHE_MB")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(64);
        let compact_mb_s = std::env::var("XSTOR_COMPACT_MAX_MB_S")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(100);
        Self {
            shard_id,
            levels: RwLock::new(LsmLevels {
                l0: Vec::new(),
                l1: Vec::new(),
            }),
            has_ssts: AtomicBool::new(false),
            next_sst_id: AtomicU64::new(1),
            cache: BlockCache::new(cache_mb * 1024 * 1024),
            compact_lock: Mutex::new(()),
            compact_limiter: CompactRateLimiter::new(compact_mb_s),
        }
    }

    #[inline]
    pub fn has_sstables(&self) -> bool {
        self.has_ssts.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn l0_len(&self) -> usize {
        self.levels.read().unwrap().l0.len()
    }

    pub fn stats(&self) -> (usize, usize, u64, u64) {
        let g = self.levels.read().unwrap();
        let entries: u64 = g
            .l0
            .iter()
            .chain(g.l1.iter())
            .map(|s| s.meta.entry_count)
            .sum();
        let bytes: u64 = g
            .l0
            .iter()
            .chain(g.l1.iter())
            .map(|s| s.meta.data_bytes)
            .sum();
        (g.l0.len(), g.l1.len(), entries, bytes)
    }

    /// Point lookup across L0 (newest->oldest) then L1 (binary search by key range).
    pub fn get(&self, store: &ChunkStore, key: &str) -> Result<Option<LsmValue>> {
        if !self.has_sstables() {
            return Ok(None);
        }
        let (l0, l1) = {
            let g = self.levels.read().unwrap();
            (g.l0.clone(), g.l1.clone())
        };
        for sst in l0.iter().rev() {
            if let Some(v) = sst.get(store, &self.cache, key)? {
                return Ok(Some(v));
            }
        }
        // L1 SSTables have disjoint sorted `[min_key, max_key]` ranges!
        if !l1.is_empty() {
            let idx = l1.partition_point(|s| s.meta.max_key.as_str() < key);
            if let Some(sst) = l1.get(idx) {
                if let Some(v) = sst.get(store, &self.cache, key)? {
                    return Ok(Some(v));
                }
            }
        }
        Ok(None)
    }

    /// Stream sorted `(key, LsmValue)` entries into a new immutable L0 SSTable Chunk (`O(1)` RAM).
    pub fn flush_sorted_entries<I>(&self, store: &ChunkStore, entries: I) -> Result<Option<SstMeta>>
    where
        I: IntoIterator<Item = (String, LsmValue)>,
    {
        let sst_id = self.next_sst_id.fetch_add(1, Ordering::Relaxed);
        let mut builder = SstBuilder::create(store, self.shard_id, sst_id, 0)?;
        for (k, v) in entries {
            builder.add(&k, &v)?;
        }
        let Some(reader) = builder.finish()? else {
            return Ok(None);
        };
        let meta = reader.meta.clone();
        {
            let mut g = self.levels.write().unwrap();
            g.l0.push(reader);
            self.has_ssts.store(true, Ordering::Release);
        }
        Ok(Some(meta))
    }

    /// Streaming Range-Overlap Leveled Compaction (L0 + Overlapping L1 ONLY -> fresh L1 SSTables).
    /// - Leaves non-overlapping L1 SSTables 100% untouched (zero unnecessary write amplification!).
    /// - Rate-limited via `CompactRateLimiter` (`XSTOR_COMPACT_MAX_MB_S`) so foreground Raft WAL
    ///   never sees I/O starvation.
    /// - Drops overwritten versions and tombstones, and deletes obsolete SSTable Chunks!
    pub fn maybe_compact(&self, store: &ChunkStore, force: bool) -> Result<bool> {
        let _compact_guard = self.compact_lock.lock().unwrap();
        let (l0_snap, overlapping_l1) = {
            let g = self.levels.read().unwrap();
            if !force && g.l0.len() < L0_COMPACTION_TRIGGER {
                return Ok(false);
            }
            if g.l0.is_empty() {
                return Ok(false);
            }
            let l0_min = g
                .l0
                .iter()
                .map(|s| s.meta.min_key.as_str())
                .min()
                .unwrap_or("");
            let l0_max = g
                .l0
                .iter()
                .map(|s| s.meta.max_key.as_str())
                .max()
                .unwrap_or("");
            // Pick ONLY L1 SSTables whose `[min_key, max_key]` overlaps `[l0_min, l0_max]`!
            let overlapping: Vec<Arc<SstReader>> = g
                .l1
                .iter()
                .filter(|s| {
                    !(s.meta.max_key.as_str() < l0_min || s.meta.min_key.as_str() > l0_max)
                })
                .cloned()
                .collect();
            (g.l0.clone(), overlapping)
        };

        let mut cursors: Vec<(usize, SstCursor<'_>)> =
            Vec::with_capacity(l0_snap.len() + overlapping_l1.len());
        // Overlapping L1 gets lower ranks (older), L0 gets higher ranks (newer -> wins on tie!).
        let mut rank = 0usize;
        for sst in &overlapping_l1 {
            cursors.push((rank, SstCursor::new(Arc::clone(sst), store, &self.cache, None)?));
            rank += 1;
        }
        for sst in &l0_snap {
            cursors.push((rank, SstCursor::new(Arc::clone(sst), store, &self.cache, None)?));
            rank += 1;
        }

        let mut heap = BinaryHeap::new();
        for (idx, (r, cur)) in cursors.iter_mut().enumerate() {
            if let Some((k, v)) = cur.next_entry()? {
                heap.push(MergeItem {
                    key: k,
                    val: v,
                    rank: *r,
                    cursor_idx: idx,
                });
            }
        }

        let mut compacted_l1: Vec<Arc<SstReader>> = Vec::new();
        let mut cur_builder: Option<SstBuilder<'_>> = None;
        let mut last_emitted_key: Option<String> = None;
        let mut throttled_bytes = 0usize;

        while let Some(item) = heap.pop() {
            // Advance the popped cursor before processing.
            let cidx = item.cursor_idx;
            let crank = item.rank;
            if let Some((nk, nv)) = cursors[cidx].1.next_entry()? {
                heap.push(MergeItem {
                    key: nk,
                    val: nv,
                    rank: crank,
                    cursor_idx: cidx,
                });
            }

            // Skip older duplicate versions of the same key.
            if last_emitted_key.as_deref() == Some(item.key.as_str()) {
                continue;
            }
            last_emitted_key = Some(item.key.clone());

            // Bottom level (L1): Tombstones can be safely garbage-collected!
            if matches!(item.val, LsmValue::Tombstone) {
                continue;
            }

            if cur_builder.is_none() {
                let sst_id = self.next_sst_id.fetch_add(1, Ordering::Relaxed);
                cur_builder = Some(SstBuilder::create(store, self.shard_id, sst_id, 1)?);
            }
            let entry_bytes = item.key.len()
                + match &item.val {
                    LsmValue::Put(v) => v.len() + 9,
                    LsmValue::Tombstone => 9,
                };
            let b = cur_builder.as_mut().unwrap();
            b.add(&item.key, &item.val)?;
            throttled_bytes += entry_bytes;
            if throttled_bytes >= 64 * 1024 {
                self.compact_limiter.consume(throttled_bytes);
                throttled_bytes = 0;
            }
            if b.written_bytes() as usize >= L1_TARGET_SST_BYTES {
                if let Some(reader) = cur_builder.take().unwrap().finish()? {
                    compacted_l1.push(reader);
                }
            }
        }
        if throttled_bytes > 0 {
            self.compact_limiter.consume(throttled_bytes);
        }
        if let Some(b) = cur_builder.take() {
            if let Some(reader) = b.finish()? {
                compacted_l1.push(reader);
            }
        }

        // Atomically install compacted L1, preserving untouched L1 SSTables AND any concurrent L0!
        let compacted_l0_ids: std::collections::HashSet<u64> =
            l0_snap.iter().map(|s| s.meta.sst_id).collect();
        let compacted_l1_ids: std::collections::HashSet<u64> =
            overlapping_l1.iter().map(|s| s.meta.sst_id).collect();
        let old_chunks: Vec<ChunkId> = l0_snap
            .iter()
            .chain(overlapping_l1.iter())
            .map(|s| s.meta.chunk_id)
            .collect();
        {
            let mut g = self.levels.write().unwrap();
            g.l0.retain(|s| !compacted_l0_ids.contains(&s.meta.sst_id));
            g.l1.retain(|s| !compacted_l1_ids.contains(&s.meta.sst_id));
            g.l1.extend(compacted_l1);
            g.l1.sort_by(|a, b| a.meta.min_key.cmp(&b.meta.min_key));
            self.has_ssts
                .store(!g.l0.is_empty() || !g.l1.is_empty(), Ordering::Release);
        }

        // Reclaim obsolete SSTable Chunks on NVMe & evict from BlockCache.
        for cid in old_chunks {
            self.cache.evict_chunk(cid);
            let _ = store.delete_chunk(cid);
        }
        Ok(true)
    }

    /// Streaming K-way merged scan over all SSTables matching `prefix` (with optional `start_after`).
    /// Returns live `(key, val_bytes)` pairs (or `Tombstone` so caller can merge with Active MemTable).
    pub fn scan_prefix(
        &self,
        store: &ChunkStore,
        prefix: &str,
        start_after: &str,
        limit: usize,
    ) -> Result<Vec<(String, LsmValue)>> {
        if !self.has_sstables() {
            return Ok(Vec::new());
        }
        let (l0, l1) = {
            let g = self.levels.read().unwrap();
            (g.l0.clone(), g.l1.clone())
        };
        let seek = if !start_after.is_empty() && start_after > prefix {
            start_after
        } else {
            prefix
        };

        let mut cursors: Vec<(usize, SstCursor<'_>)> = Vec::new();
        let mut rank = 0usize;
        for sst in &l1 {
            if !seek.is_empty() && sst.meta.max_key.as_str() < seek {
                continue;
            }
            cursors.push((
                rank,
                SstCursor::new(Arc::clone(sst), store, &self.cache, Some(seek))?,
            ));
            rank += 1;
        }
        for sst in &l0 {
            if !seek.is_empty() && sst.meta.max_key.as_str() < seek {
                continue;
            }
            cursors.push((
                rank,
                SstCursor::new(Arc::clone(sst), store, &self.cache, Some(seek))?,
            ));
            rank += 1;
        }

        let mut heap = BinaryHeap::new();
        for (idx, (r, cur)) in cursors.iter_mut().enumerate() {
            while let Some((k, v)) = cur.next_entry()? {
                if !start_after.is_empty() && k.as_str() <= start_after {
                    continue;
                }
                if !prefix.is_empty() && k.as_str() < prefix {
                    continue;
                }
                heap.push(MergeItem {
                    key: k,
                    val: v,
                    rank: *r,
                    cursor_idx: idx,
                });
                break;
            }
        }

        let mut out = Vec::new();
        let mut last_key: Option<String> = None;
        while let Some(item) = heap.pop() {
            let cidx = item.cursor_idx;
            let crank = item.rank;
            if let Some((nk, nv)) = cursors[cidx].1.next_entry()? {
                heap.push(MergeItem {
                    key: nk,
                    val: nv,
                    rank: crank,
                    cursor_idx: cidx,
                });
            }
            if !prefix.is_empty() && !item.key.starts_with(prefix) {
                break;
            }
            if last_key.as_deref() == Some(item.key.as_str()) {
                continue;
            }
            last_key = Some(item.key.clone());
            out.push((item.key, item.val));
            if limit > 0 && out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    /// Encode tiny LSM Manifest (just active SSTable metadata — typically < 2 KiB!).
    pub fn encode_manifest(&self, enc: &mut Encoder) {
        let g = self.levels.read().unwrap();
        enc.u64(self.next_sst_id.load(Ordering::Relaxed));
        let all: Vec<&SstMeta> = g
            .l0
            .iter()
            .chain(g.l1.iter())
            .map(|s| &s.meta)
            .collect();
        enc.u32(all.len() as u32);
        for m in all {
            enc.u64(m.sst_id);
            enc.u64(m.chunk_id);
            enc.u8(m.level);
            enc.str(&m.min_key);
            enc.str(&m.max_key);
            enc.u64(m.entry_count);
            enc.u64(m.data_bytes);
        }
    }

    /// Restore LSM levels from Manifest by opening ONLY SSTable footers/indices/blooms (fast!).
    pub fn load_manifest(&self, store: &ChunkStore, dec: &mut Decoder<'_>) -> Result<()> {
        let next_id = dec.u64()?;
        let n = dec.u32()? as usize;
        let mut l0 = Vec::new();
        let mut l1 = Vec::new();
        let mut max_id = next_id;
        for _ in 0..n {
            let sst_id = dec.u64()?;
            let chunk_id = dec.u64()?;
            let level = dec.u8()?;
            let min_key = dec.str()?;
            let max_key = dec.str()?;
            let entry_count = dec.u64()?;
            let data_bytes = dec.u64()?;
            if sst_id >= max_id {
                max_id = sst_id + 1;
            }
            let meta = SstMeta {
                sst_id,
                chunk_id,
                level,
                min_key,
                max_key,
                entry_count,
                data_bytes,
            };
            let reader = Arc::new(SstReader::open(store, meta)?);
            if level == 0 {
                l0.push(reader);
            } else {
                l1.push(reader);
            }
        }
        l1.sort_by(|a, b| a.meta.min_key.cmp(&b.meta.min_key));
        self.next_sst_id.store(max_id, Ordering::Relaxed);
        let has = !l0.is_empty() || !l1.is_empty();
        {
            let mut g = self.levels.write().unwrap();
            g.l0 = l0;
            g.l1 = l1;
        }
        self.has_ssts.store(has, Ordering::Release);
        Ok(())
    }

    /// Clear all SSTables (used when importing a fresh full Raft snapshot).
    pub fn clear(&self, store: Option<&ChunkStore>) {
        let old_chunks: Vec<ChunkId> = {
            let mut g = self.levels.write().unwrap();
            let cids = g
                .l0
                .iter()
                .chain(g.l1.iter())
                .map(|s| s.meta.chunk_id)
                .collect();
            g.l0.clear();
            g.l1.clear();
            self.has_ssts.store(false, Ordering::Release);
            cids
        };
        for cid in old_chunks {
            self.cache.evict_chunk(cid);
            if let Some(st) = store {
                let _ = st.delete_chunk(cid);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xstor_core::{EngineConfig, IoBackendKind};

    fn open_test_store(name: &str) -> (ChunkStore, std::path::PathBuf) {
        let path = std::env::temp_dir().join(format!(
            "xstor_lsm_{}_{}.img",
            name,
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let cfg = EngineConfig {
            device_path: path.to_string_lossy().to_string(),
            capacity_bytes: 32 * 1024 * 1024,
            num_shards: 2,
            backend: IoBackendKind::DirectPosix,
            direct_io: false,
            enable_trim: false,
            ..EngineConfig::default()
        };
        (ChunkStore::open(cfg).expect("open store"), path)
    }

    #[test]
    fn test_lsm_flush_bloom_compact_and_manifest_recovery() {
        let (store, path) = open_test_store("basic");
        let lsm = MetaLsmEngine::new(0);

        // Flush 4 L0 SSTables with overlapping updates + tombstones.
        for batch in 0..4u32 {
            let mut entries = std::collections::BTreeMap::new();
            for i in 0..500u32 {
                let k = format!("bkt/key-{:05}", i);
                if batch == 3 && i % 5 == 0 {
                    entries.insert(k, LsmValue::Tombstone);
                } else {
                    entries.insert(k, LsmValue::Put(format!("v{}-{}", batch, i).into_bytes()));
                }
            }
            lsm.flush_sorted_entries(&store, entries).unwrap();
        }
        assert_eq!(lsm.stats().0, 4);

        // Verify point lookups across L0 before compaction.
        assert_eq!(
            lsm.get(&store, "bkt/key-00001").unwrap(),
            Some(LsmValue::Put(b"v3-1".to_vec()))
        );
        assert_eq!(
            lsm.get(&store, "bkt/key-00005").unwrap(),
            Some(LsmValue::Tombstone)
        );
        assert_eq!(lsm.get(&store, "bkt/nonexistent").unwrap(), None);

        // Trigger L0 -> L1 compaction (drops overwritten versions & tombstones!).
        assert!(lsm.maybe_compact(&store, false).unwrap());
        let (l0_n, l1_n, entries_n, _) = lsm.stats();
        assert_eq!(l0_n, 0);
        assert!(l1_n >= 1);
        assert_eq!(entries_n, 400); // 500 - 100 tombstones!

        // After L1 compaction, tombstoned keys are physically reclaimed.
        assert_eq!(lsm.get(&store, "bkt/key-00005").unwrap(), None);
        assert_eq!(
            lsm.get(&store, "bkt/key-00007").unwrap(),
            Some(LsmValue::Put(b"v3-7".to_vec()))
        );

        // Verify prefix scan returns sorted live entries.
        let scan = lsm.scan_prefix(&store, "bkt/key-0001", "", 20).unwrap();
        assert_eq!(scan.len(), 8); // 10..19 minus 10, 15 = 8 live keys
        assert_eq!(scan[0].0, "bkt/key-00011");

        // Verify tiny Manifest persistence + crash recovery!
        let mut enc = Encoder::new();
        lsm.encode_manifest(&mut enc);
        let manifest_bytes = enc.into_bytes();
        assert!(manifest_bytes.len() < 512, "manifest should be tiny: {}B", manifest_bytes.len());

        let lsm2 = MetaLsmEngine::new(0);
        let mut dec = Decoder::new(&manifest_bytes);
        lsm2.load_manifest(&store, &mut dec).unwrap();
        assert_eq!(
            lsm2.get(&store, "bkt/key-00499").unwrap(),
            Some(LsmValue::Put(b"v3-499".to_vec()))
        );
        assert_eq!(lsm2.get(&store, "bkt/key-00005").unwrap(), None);

        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_lsm_range_overlap_partial_compaction() {
        let (store, path) = open_test_store("partial_compact");
        let lsm = MetaLsmEngine::new(0);

        // Create 2 disjoint L1 SSTables manually via flush + force compact:
        // SST A covers "a/000".."a/099"
        let mut a_entries = std::collections::BTreeMap::new();
        for i in 0..100u32 {
            a_entries.insert(format!("a/{:03}", i), LsmValue::Put(b"val-a".to_vec()));
        }
        lsm.flush_sorted_entries(&store, a_entries).unwrap();
        lsm.maybe_compact(&store, true).unwrap();

        // SST Z covers "z/000".."z/099" (completely disjoint from "a/"!)
        let mut z_entries = std::collections::BTreeMap::new();
        for i in 0..100u32 {
            z_entries.insert(format!("z/{:03}", i), LsmValue::Put(b"val-z".to_vec()));
        }
        lsm.flush_sorted_entries(&store, z_entries).unwrap();
        lsm.maybe_compact(&store, true).unwrap();

        let (l1_a_id, l1_z_id) = {
            let g = lsm.levels.read().unwrap();
            assert_eq!(g.l1.len(), 2);
            (g.l1[0].meta.sst_id, g.l1[1].meta.sst_id)
        };

        // Now flush 4 L0 updates that ONLY touch "a/" range — "z/" L1 SSTable MUST remain untouched!
        for batch in 0..4u32 {
            let mut upd = std::collections::BTreeMap::new();
            upd.insert("a/050".to_string(), LsmValue::Put(format!("v{}", batch).into_bytes()));
            lsm.flush_sorted_entries(&store, upd).unwrap();
        }
        assert!(lsm.maybe_compact(&store, false).unwrap());

        {
            let g = lsm.levels.read().unwrap();
            assert_eq!(g.l0.len(), 0);
            assert_eq!(g.l1.len(), 2);
            // "a/" SSTable was compacted into a brand-new sst_id, while "z/" SSTable kept its EXACT sst_id!
            assert_ne!(g.l1[0].meta.sst_id, l1_a_id);
            assert_eq!(
                g.l1[1].meta.sst_id, l1_z_id,
                "non-overlapping L1 SSTable must NOT be rewritten during partial compaction!"
            );
        }
        assert_eq!(
            lsm.get(&store, "a/050").unwrap(),
            Some(LsmValue::Put(b"v3".to_vec()))
        );
        assert_eq!(
            lsm.get(&store, "z/050").unwrap(),
            Some(LsmValue::Put(b"val-z".to_vec()))
        );

        drop(store);
        let _ = std::fs::remove_file(&path);
    }
}
