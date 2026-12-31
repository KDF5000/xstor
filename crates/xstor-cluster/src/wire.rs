//! Minimal zero-dependency binary wire encoder/decoder, length-prefixed TCP RPC helper,
//! and crash-safe double-buffered A/B snapshot persistence for Root & Meta-Shard state.
//! Data-plane chunk transfers always use high-speed uTCP (`xstor-utcp`).

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use xstor_core::{crc32c, ChunkId, Result, XstorError};
use xstor_engine::ChunkStore;

use crate::types::{
    BlobMeta, BlobState, ChunkStripe, ClusterView, DiskInfo, GcTask, MetaReplicaPlacement,
    MetaShardMetrics, MetaShardRoute, RepairPriority, RepairTask, ReplicaLoc, TrashBlobInfo,
};

const AB_SNAP_MAGIC: &[u8; 8] = b"XSTABSN1";

/// Crash-safe double-buffered A/B snapshot writer:
/// Writes + syncs the inactive slot (`slot_a` or `slot_b`) with `[magic|epoch|crc32c|payload]`
/// BEFORE deleting the previous slot, so a `kill -9` or power loss mid-write never loses state.
pub fn persist_ab_snapshot(
    store: &ChunkStore,
    slot_a: ChunkId,
    slot_b: ChunkId,
    epoch: u64,
    payload: &[u8],
) -> Result<()> {
    let target = if epoch % 2 == 0 { slot_a } else { slot_b };
    let older = if epoch % 2 == 0 { slot_b } else { slot_a };

    let mut frame = Vec::with_capacity(20 + payload.len());
    frame.extend_from_slice(AB_SNAP_MAGIC);
    frame.extend_from_slice(&epoch.to_le_bytes());
    frame.extend_from_slice(&crc32c(payload).to_le_bytes());
    frame.extend_from_slice(payload);

    let _ = store.delete_chunk(target);
    store.create_chunk(target, epoch.max(1))?;
    store.append_chunk(target, &frame)?;
    store.seal_chunk(target)?;
    store.sync()?;

    // Only remove older slot after the newer slot is safely synced on NVMe.
    let _ = store.delete_chunk(older);
    Ok(())
}

/// Load the newest valid CRC32C-verified snapshot from either A or B slot.
pub fn load_ab_snapshot(
    store: &ChunkStore,
    slot_a: ChunkId,
    slot_b: ChunkId,
) -> Option<(u64, Vec<u8>)> {
    let mut best: Option<(u64, Vec<u8>)> = None;
    for slot in [slot_a, slot_b] {
        let Ok(meta) = store.stat_chunk(slot) else {
            continue;
        };
        if meta.size < 20 {
            continue;
        }
        let Ok(raw) = store.read_chunk(slot, 0, meta.size as usize) else {
            continue;
        };
        if raw.len() < 20 || &raw[0..8] != AB_SNAP_MAGIC {
            continue;
        }
        let epoch = u64::from_le_bytes(raw[8..16].try_into().ok()?);
        let expected_crc = u32::from_le_bytes(raw[16..20].try_into().ok()?);
        let payload = &raw[20..];
        if crc32c(payload) != expected_crc {
            continue;
        }
        if best.as_ref().map(|(e, _)| epoch > *e).unwrap_or(true) {
            best = Some((epoch, payload.to_vec()));
        }
    }
    best
}

pub struct Encoder {
    buf: Vec<u8>,
}

impl Encoder {
    pub fn new() -> Self {
        Self {
            buf: Vec::with_capacity(256),
        }
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    pub fn u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    pub fn bool(&mut self, v: bool) {
        self.buf.push(if v { 1 } else { 0 });
    }

    pub fn u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn str(&mut self, s: &str) {
        let b = s.as_bytes();
        self.u32(b.len() as u32);
        self.buf.extend_from_slice(b);
    }

    pub fn bytes(&mut self, b: &[u8]) {
        self.u32(b.len() as u32);
        self.buf.extend_from_slice(b);
    }

    pub fn replica(&mut self, r: &ReplicaLoc) {
        self.u32(r.node_id);
        self.str(&r.data_addr);
        self.u32(r.disk_id);
        self.u64(r.chunk_id);
        self.u64(r.version);
    }

    pub fn chunk_stripe(&mut self, c: &ChunkStripe) {
        self.u32(c.chunk_index);
        self.u64(c.offset);
        self.u64(c.size);
        self.u32(c.replicas.len() as u32);
        for r in &c.replicas {
            self.replica(r);
        }
    }

    pub fn disk_info(&mut self, d: &DiskInfo) {
        self.u32(d.node_id);
        self.str(&d.rack);
        self.str(&d.data_addr);
        self.u32(d.disk_id);
        self.str(&d.profile);
        self.u64(d.capacity_bytes);
        self.u64(d.free_bytes);
        self.bool(d.alive);
        self.u64(d.last_heartbeat_ms);
        self.u8(d.role as u8);
    }

    pub fn meta_route(&mut self, r: &MetaShardRoute) {
        self.u32(r.shard_id);
        self.str(&r.start_key);
        self.str(&r.end_key);
        self.str(&r.leader_addr);
        self.u32(r.peer_addrs.len() as u32);
        for p in &r.peer_addrs {
            self.str(p);
        }
        self.u64(r.epoch);
        self.u32(r.placements.len() as u32);
        for pl in &r.placements {
            self.u32(pl.node_id);
            self.u32(pl.disk_id);
            self.str(&pl.raft_addr);
        }
    }

    pub fn cluster_view(&mut self, v: &ClusterView) {
        self.u64(v.epoch);
        self.str(&v.root_leader);
        self.u32(v.root_peers.len() as u32);
        for p in &v.root_peers {
            self.str(p);
        }
        self.str(&v.meta_storage_profile);
        self.u32(v.disks.len() as u32);
        for d in &v.disks {
            self.disk_info(d);
        }
        self.u32(v.meta_shards.len() as u32);
        for m in &v.meta_shards {
            self.meta_route(m);
        }
        self.u64(v.trash_ttl_ms);
    }

    pub fn blob_meta(&mut self, b: &BlobMeta) {
        self.str(&b.bucket);
        self.str(&b.key);
        self.u8(b.state as u8);
        self.u64(b.size);
        self.u64(b.version);
        self.u64(b.chunk_size);
        self.str(&b.storage_profile);
        self.u32(b.chunks.len() as u32);
        for c in &b.chunks {
            self.chunk_stripe(c);
        }
    }

    pub fn repair_task(&mut self, t: &RepairTask) {
        self.u64(t.task_id);
        self.u32(t.meta_shard_id);
        self.str(&t.meta_leader_addr);
        self.str(&t.bucket);
        self.str(&t.key);
        self.u32(t.chunk_index);
        self.str(&t.storage_profile);
        self.u8(t.priority as u8);
        self.replica(&t.bad_replica);
        self.u32(t.healthy_sources.len() as u32);
        for s in &t.healthy_sources {
            self.replica(s);
        }
    }

    pub fn trash_blob_info(&mut self, t: &TrashBlobInfo) {
        self.u64(t.trash_id);
        self.str(&t.bucket);
        self.str(&t.key);
        self.u64(t.size);
        self.u64(t.deleted_at_ms);
        self.u64(t.expire_at_ms);
        self.str(&t.storage_profile);
        self.u32(t.num_chunks);
    }

    pub fn gc_task(&mut self, g: &GcTask) {
        self.u64(g.trash_id);
        self.u32(g.meta_shard_id);
        self.str(&g.bucket);
        self.str(&g.key);
        self.u64(g.expire_at_ms);
        self.u32(g.replicas.len() as u32);
        for r in &g.replicas {
            self.replica(r);
        }
    }

    pub fn meta_metrics(&mut self, m: &MetaShardMetrics) {
        self.u32(m.shard_id);
        self.bool(m.is_leader);
        self.u64(m.epoch);
        self.u64(m.active_blobs);
        self.u64(m.open_blobs);
        self.u64(m.trash_blobs);
        self.u64(m.read_ops);
        self.u64(m.write_ops);
        self.u64(m.list_ops);
        self.u64(m.delete_ops);
        self.u64(m.err_ops);
        self.u64(m.raft_commit_batches);
        self.u64(m.raft_commit_us_sum);
        self.u64(m.create_ops);
        self.u64(m.create_us_sum);
        self.u64(m.commit_ops);
        self.u64(m.commit_us_sum);
        self.u64(m.get_ops);
        self.u64(m.get_us_sum);
        self.u64(m.del_ops);
        self.u64(m.del_us_sum);
        self.u64(m.rename_ops);
        self.u64(m.rename_us_sum);
        self.u64(m.restore_ops);
        self.u64(m.restore_us_sum);
        self.u64(m.list_lat_ops);
        self.u64(m.list_us_sum);
    }
}

pub struct Decoder<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Decoder<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos + n > self.buf.len() {
            return Err(XstorError::Protocol("unexpected EOF decoding RPC".into()));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub fn bool(&mut self) -> Result<bool> {
        Ok(self.u8()? != 0)
    }

    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    pub fn str(&mut self) -> Result<String> {
        let len = self.u32()? as usize;
        let b = self.take(len)?;
        Ok(String::from_utf8_lossy(b).to_string())
    }

    /// Zero-allocation borrowed UTF-8 string slice directly from the incoming RPC frame buffer.
    #[inline]
    pub fn str_ref(&mut self) -> Result<&'a str> {
        let len = self.u32()? as usize;
        let b = self.take(len)?;
        std::str::from_utf8(b)
            .map_err(|_| XstorError::Protocol("invalid UTF-8 string in RPC".into()))
    }

    pub fn bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }

    pub fn replica(&mut self) -> Result<ReplicaLoc> {
        Ok(ReplicaLoc {
            node_id: self.u32()?,
            data_addr: self.str()?,
            disk_id: self.u32()?,
            chunk_id: self.u64()?,
            version: self.u64()?,
        })
    }

    pub fn chunk_stripe(&mut self) -> Result<ChunkStripe> {
        let chunk_index = self.u32()?;
        let offset = self.u64()?;
        let size = self.u64()?;
        let n_r = self.u32()? as usize;
        let mut replicas = Vec::with_capacity(n_r);
        for _ in 0..n_r {
            replicas.push(self.replica()?);
        }
        Ok(ChunkStripe {
            chunk_index,
            offset,
            size,
            replicas,
        })
    }

    pub fn disk_info(&mut self) -> Result<DiskInfo> {
        Ok(DiskInfo {
            node_id: self.u32()?,
            rack: self.str()?,
            data_addr: self.str()?,
            disk_id: self.u32()?,
            profile: self.str()?,
            capacity_bytes: self.u64()?,
            free_bytes: self.u64()?,
            alive: self.bool()?,
            last_heartbeat_ms: self.u64()?,
            role: crate::types::DiskRole::from_u8(self.u8()?),
        })
    }

    pub fn meta_route(&mut self) -> Result<MetaShardRoute> {
        let shard_id = self.u32()?;
        let start_key = self.str()?;
        let end_key = self.str()?;
        let leader_addr = self.str()?;
        let n_peers = self.u32()? as usize;
        let mut peer_addrs = Vec::with_capacity(n_peers);
        for _ in 0..n_peers {
            peer_addrs.push(self.str()?);
        }
        let epoch = self.u64()?;
        let n_pl = self.u32().unwrap_or(0) as usize;
        let mut placements = Vec::with_capacity(n_pl);
        for _ in 0..n_pl {
            placements.push(MetaReplicaPlacement {
                node_id: self.u32()?,
                disk_id: self.u32()?,
                raft_addr: self.str()?,
            });
        }
        Ok(MetaShardRoute {
            shard_id,
            start_key,
            end_key,
            leader_addr,
            peer_addrs,
            placements,
            epoch,
        })
    }

    pub fn cluster_view(&mut self) -> Result<ClusterView> {
        let epoch = self.u64()?;
        let root_leader = self.str()?;
        let n_rp = self.u32()? as usize;
        let mut root_peers = Vec::with_capacity(n_rp);
        for _ in 0..n_rp {
            root_peers.push(self.str()?);
        }
        let meta_storage_profile = self.str()?;
        let n_d = self.u32()? as usize;
        let mut disks = Vec::with_capacity(n_d);
        for _ in 0..n_d {
            disks.push(self.disk_info()?);
        }
        let n_m = self.u32()? as usize;
        let mut meta_shards = Vec::with_capacity(n_m);
        for _ in 0..n_m {
            meta_shards.push(self.meta_route()?);
        }
        let trash_ttl_ms = self.u64().unwrap_or(0);
        Ok(ClusterView {
            epoch,
            root_leader,
            root_peers,
            meta_storage_profile,
            trash_ttl_ms,
            disks,
            meta_shards,
        })
    }

    pub fn blob_meta(&mut self) -> Result<BlobMeta> {
        let bucket = self.str()?;
        let key = self.str()?;
        let st = BlobState::from_u8(self.u8()?)
            .ok_or_else(|| XstorError::Protocol("invalid blob state".into()))?;
        let size = self.u64()?;
        let version = self.u64()?;
        let chunk_size = self.u64()?;
        let storage_profile = self.str()?;
        let n_c = self.u32()? as usize;
        let mut chunks = Vec::with_capacity(n_c);
        for _ in 0..n_c {
            chunks.push(self.chunk_stripe()?);
        }
        Ok(BlobMeta {
            bucket,
            key,
            state: st,
            size,
            version,
            chunk_size,
            storage_profile,
            chunks,
        })
    }

    pub fn repair_task(&mut self) -> Result<RepairTask> {
        let task_id = self.u64()?;
        let meta_shard_id = self.u32()?;
        let meta_leader_addr = self.str()?;
        let bucket = self.str()?;
        let key = self.str()?;
        let chunk_index = self.u32()?;
        let storage_profile = self.str()?;
        let prio = match self.u8()? {
            0 => RepairPriority::P0Critical,
            _ => RepairPriority::P1Normal,
        };
        let bad_replica = self.replica()?;
        let n_s = self.u32()? as usize;
        let mut healthy_sources = Vec::with_capacity(n_s);
        for _ in 0..n_s {
            healthy_sources.push(self.replica()?);
        }
        Ok(RepairTask {
            task_id,
            meta_shard_id,
            meta_leader_addr,
            bucket,
            key,
            chunk_index,
            storage_profile,
            priority: prio,
            bad_replica,
            healthy_sources,
        })
    }

    pub fn trash_blob_info(&mut self) -> Result<TrashBlobInfo> {
        Ok(TrashBlobInfo {
            trash_id: self.u64()?,
            bucket: self.str()?,
            key: self.str()?,
            size: self.u64()?,
            deleted_at_ms: self.u64()?,
            expire_at_ms: self.u64()?,
            storage_profile: self.str()?,
            num_chunks: self.u32()?,
        })
    }

    pub fn gc_task(&mut self) -> Result<GcTask> {
        let trash_id = self.u64()?;
        let meta_shard_id = self.u32()?;
        let bucket = self.str()?;
        let key = self.str()?;
        let expire_at_ms = self.u64()?;
        let n_r = self.u32()? as usize;
        let mut replicas = Vec::with_capacity(n_r);
        for _ in 0..n_r {
            replicas.push(self.replica()?);
        }
        Ok(GcTask {
            trash_id,
            meta_shard_id,
            bucket,
            key,
            expire_at_ms,
            replicas,
        })
    }

    pub fn meta_metrics(&mut self) -> Result<MetaShardMetrics> {
        Ok(MetaShardMetrics {
            shard_id: self.u32()?,
            is_leader: self.bool()?,
            epoch: self.u64()?,
            active_blobs: self.u64()?,
            open_blobs: self.u64()?,
            trash_blobs: self.u64()?,
            read_ops: self.u64()?,
            write_ops: self.u64()?,
            list_ops: self.u64()?,
            delete_ops: self.u64()?,
            err_ops: self.u64()?,
            raft_commit_batches: self.u64()?,
            raft_commit_us_sum: self.u64()?,
            create_ops: self.u64().unwrap_or(0),
            create_us_sum: self.u64().unwrap_or(0),
            commit_ops: self.u64().unwrap_or(0),
            commit_us_sum: self.u64().unwrap_or(0),
            get_ops: self.u64().unwrap_or(0),
            get_us_sum: self.u64().unwrap_or(0),
            del_ops: self.u64().unwrap_or(0),
            del_us_sum: self.u64().unwrap_or(0),
            rename_ops: self.u64().unwrap_or(0),
            rename_us_sum: self.u64().unwrap_or(0),
            restore_ops: self.u64().unwrap_or(0),
            restore_us_sum: self.u64().unwrap_or(0),
            list_lat_ops: self.u64().unwrap_or(0),
            list_us_sum: self.u64().unwrap_or(0),
        })
    }
}

pub fn write_frame(stream: &mut TcpStream, payload: &[u8]) -> Result<()> {
    stream.write_all(&(payload.len() as u32).to_le_bytes())?;
    stream.write_all(payload)?;
    stream.flush()?;
    Ok(())
}

pub fn read_frame(stream: &mut TcpStream) -> Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > 64 * 1024 * 1024 {
        return Err(XstorError::Protocol(format!("RPC frame too large: {}", len)));
    }
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf)?;
    Ok(buf)
}

/// Perform a synchronous control-plane RPC over TCP with short connect/read timeouts.
pub fn tcp_rpc_call(addr: &str, req: &[u8]) -> Result<Vec<u8>> {
    let mut stream = TcpStream::connect(addr)?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    write_frame(&mut stream, req)?;
    read_frame(&mut stream)
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
