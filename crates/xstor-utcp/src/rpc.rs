use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use xstor_core::{
    ChunkId, ChunkState, ChunkVersion, DeploymentProfile, DiskId, Result, XstorError,
};
use xstor_engine::{ChunkStore, MultiDiskStore};

use crate::connection::{UtcpConfig, UtcpListener, UtcpStream};

/// Per-operation D-Server throughput, IOPS, and latency counters (`RpcOp::GetStats`).
#[derive(Debug, Clone, Default)]
pub struct DServerStats {
    pub create_ops: u64,
    pub create_us_sum: u64,
    pub append_ops: u64,
    pub append_us_sum: u64,
    pub append_bytes: u64,
    pub read_ops: u64,
    pub read_us_sum: u64,
    pub read_bytes: u64,
    pub seal_ops: u64,
    pub seal_us_sum: u64,
    pub delete_ops: u64,
    pub delete_us_sum: u64,
    pub sync_ops: u64,
    pub sync_us_sum: u64,
    pub err_ops: u64,
    pub rss_bytes: u64,
}

fn current_process_rss_bytes() -> u64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(s) = std::fs::read_to_string("/proc/self/statm") {
            let mut parts = s.split_whitespace();
            let _size = parts.next();
            if let Some(rss_pages) = parts.next().and_then(|v| v.parse::<u64>().ok()) {
                let page_sz = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(4096) as u64;
                return rss_pages.saturating_mul(page_sz);
            }
        }
    }
    0
}

#[derive(Default)]
struct DServerCounters {
    create_ops: AtomicU64,
    create_us_sum: AtomicU64,
    append_ops: AtomicU64,
    append_us_sum: AtomicU64,
    append_bytes: AtomicU64,
    read_ops: AtomicU64,
    read_us_sum: AtomicU64,
    read_bytes: AtomicU64,
    seal_ops: AtomicU64,
    seal_us_sum: AtomicU64,
    delete_ops: AtomicU64,
    delete_us_sum: AtomicU64,
    sync_ops: AtomicU64,
    sync_us_sum: AtomicU64,
    err_ops: AtomicU64,
}

impl DServerCounters {
    fn snapshot(&self) -> DServerStats {
        DServerStats {
            create_ops: self.create_ops.load(Ordering::Relaxed),
            create_us_sum: self.create_us_sum.load(Ordering::Relaxed),
            append_ops: self.append_ops.load(Ordering::Relaxed),
            append_us_sum: self.append_us_sum.load(Ordering::Relaxed),
            append_bytes: self.append_bytes.load(Ordering::Relaxed),
            read_ops: self.read_ops.load(Ordering::Relaxed),
            read_us_sum: self.read_us_sum.load(Ordering::Relaxed),
            read_bytes: self.read_bytes.load(Ordering::Relaxed),
            seal_ops: self.seal_ops.load(Ordering::Relaxed),
            seal_us_sum: self.seal_us_sum.load(Ordering::Relaxed),
            delete_ops: self.delete_ops.load(Ordering::Relaxed),
            delete_us_sum: self.delete_us_sum.load(Ordering::Relaxed),
            sync_ops: self.sync_ops.load(Ordering::Relaxed),
            sync_us_sum: self.sync_us_sum.load(Ordering::Relaxed),
            err_ops: self.err_ops.load(Ordering::Relaxed),
            rss_bytes: current_process_rss_bytes(),
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RpcOp {
    CreateChunk = 1,
    AppendChunk = 2,
    ReadChunk = 3,
    SealChunk = 4,
    DeleteChunk = 5,
    StatChunk = 6,
    Sync = 7,
    Ping = 8,
    ListDisks = 9,
    GetStats = 10,
    WriteChunk = 11,
    BatchDeleteChunks = 12,
    /// P2P Direct-Pull Chunk Repair: target `xstor-server` pulls chunk directly from source
    /// `xstor-server` over uTCP (zero data-plane bytes cross Custodian!).
    PullChunk = 13,
}

impl RpcOp {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::CreateChunk),
            2 => Some(Self::AppendChunk),
            3 => Some(Self::ReadChunk),
            4 => Some(Self::SealChunk),
            5 => Some(Self::DeleteChunk),
            6 => Some(Self::StatChunk),
            7 => Some(Self::Sync),
            8 => Some(Self::Ping),
            9 => Some(Self::ListDisks),
            10 => Some(Self::GetStats),
            11 => Some(Self::WriteChunk),
            12 => Some(Self::BatchDeleteChunks),
            13 => Some(Self::PullChunk),
            _ => None,
        }
    }
}

const STATUS_OK: u8 = 0;
const STATUS_ERR: u8 = 1;

/// Colossus D-server RPC Server running over userspace uTCP.
///
/// Follows Colossus architecture: every data-plane RPC carries an explicit `disk_id: u32`
/// (resolved by Master/Curator) and routes in O(1) directly to `node.disk(disk_id)` with
/// ZERO global `chunk_id -> disk_id` memory map and ZERO cross-disk locks!
pub struct UtcpStorageServer {
    listener: UtcpListener,
    node: Arc<MultiDiskStore>,
    counters: Arc<DServerCounters>,
    stop: Arc<AtomicBool>,
}

impl UtcpStorageServer {
    /// Bind a uTCP RPC server backed by a single `ChunkStore` (as `disk_id = 0`).
    pub fn bind(addr: &str, store: Arc<ChunkStore>, cfg: UtcpConfig) -> Result<Self> {
        let node = Arc::new(MultiDiskStore::from_single(
            0,
            DeploymentProfile::RawIoUring,
            "disk0".into(),
            store,
        ));
        Self::bind_multi(addr, node, cfg)
    }

    /// Bind a uTCP RPC server backed by a heterogeneous `MultiDiskStore` in one process.
    pub fn bind_multi(addr: &str, node: Arc<MultiDiskStore>, cfg: UtcpConfig) -> Result<Self> {
        let listener = UtcpListener::bind(addr, cfg)?;
        Ok(Self {
            listener,
            node,
            counters: Arc::new(DServerCounters::default()),
            stop: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn local_addr(&self) -> Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub fn stop_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stop)
    }

    /// Run the accept loop, spawning a worker thread per uTCP connection.
    /// Per-connection transport/QP creation runs in parallel inside the worker thread so
    /// burst handshakes (e.g., 128+ concurrent `mlx5` QPs) never stall the accept loop!
    pub fn serve(&self) -> Result<()> {
        let cfg = UtcpConfig::default();
        while !self.stop.load(Ordering::Relaxed) {
            let (client_addr, conn_id) = match self.listener.try_recv_syn() {
                Ok(Some(pair)) => pair,
                Ok(None) | Err(_) => continue,
            };
            let node = Arc::clone(&self.node);
            let counters = Arc::clone(&self.counters);
            let stop = Arc::clone(&self.stop);
            let cfg_clone = cfg.clone();
            thread::spawn(move || {
                let conn_transport = match crate::mlx5::open_conn_transport(client_addr) {
                    Ok(t) => t,
                    Err(_) => return,
                };
                let syn_ack = crate::packet::UtcpHeader {
                    flags: crate::packet::flags::SYN | crate::packet::flags::ACK,
                    conn_id,
                    seq: 0,
                    ack: 1,
                    sack_mask: 0,
                    window: cfg_clone.max_window,
                    payload_len: 0,
                }
                .encode_packet(&[]);
                if conn_transport.send_to(&syn_ack, client_addr).is_err() {
                    return;
                }
                let mut stream = crate::connection::UtcpStream::new_established(
                    conn_transport,
                    client_addr,
                    conn_id,
                    cfg_clone,
                );
                // Reusable length-prefixed response buffer eliminates 3× 4KiB heap alloc+copy per ReadChunk!
                let mut resp_buf: Vec<u8> = Vec::with_capacity(8192);
                while !stop.load(Ordering::Relaxed) {
                    let req = match stream.recv_frame() {
                        Ok(f) => f,
                        Err(_) => break,
                    };
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    if req.len() >= 25 && req[0] == RpcOp::ReadChunk as u8 {
                        let t0 = Instant::now();
                        let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                        let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                        let offset = u64::from_le_bytes(req[13..21].try_into().unwrap());
                        let len = u32::from_le_bytes(req[21..25].try_into().unwrap()) as usize;
                        resp_buf.clear();
                        resp_buf.extend_from_slice(&[0u8, 0, 0, 0, STATUS_OK]);
                        match node.read_chunk_into(disk_id, chunk_id, offset, len, &mut resp_buf) {
                            Ok(n) => {
                                counters.read_bytes.fetch_add(n as u64, Ordering::Relaxed);
                            }
                            Err(e) => {
                                resp_buf.truncate(4);
                                resp_buf.push(STATUS_ERR);
                                resp_buf.extend_from_slice(e.to_string().as_bytes());
                                counters.err_ops.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        counters.read_ops.fetch_add(1, Ordering::Relaxed);
                        counters
                            .read_us_sum
                            .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                        let payload_len = (resp_buf.len() - 4) as u32;
                        resp_buf[0..4].copy_from_slice(&payload_len.to_le_bytes());
                        if stream.send_prefixed_frame_pipelined(&resp_buf).is_err() {
                            break;
                        }
                        continue;
                    }
                    let resp = Self::dispatch(&node, &counters, &req);
                    if stream.send_frame_pipelined(&resp).is_err() {
                        break;
                    }
                }
            });
        }
        Ok(())
    }

    fn dispatch(node: &MultiDiskStore, counters: &DServerCounters, req: &[u8]) -> Vec<u8> {
        if req.is_empty() {
            return Self::err_resp("empty rpc request");
        }
        let Some(op) = RpcOp::from_u8(req[0]) else {
            return Self::err_resp("unknown rpc opcode");
        };
        let t0 = Instant::now();

        // Wire layout for all chunk ops: [op(1B), disk_id(4B), chunk_id(8B), ...]
        let resp = match op {
            RpcOp::CreateChunk => {
                if req.len() < 21 {
                    return Self::err_resp("bad CreateChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                let version = u64::from_le_bytes(req[13..21].try_into().unwrap());
                let r = match node.create_chunk(disk_id, chunk_id, version) {
                    Ok(()) => vec![STATUS_OK],
                    Err(e) => Self::err_resp(&e.to_string()),
                };
                counters.create_ops.fetch_add(1, Ordering::Relaxed);
                counters
                    .create_us_sum
                    .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                r
            }
            RpcOp::AppendChunk => {
                if req.len() < 13 {
                    return Self::err_resp("bad AppendChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                let data = &req[13..];
                let r = match node.append_chunk(disk_id, chunk_id, data) {
                    Ok(off) => {
                        counters
                            .append_bytes
                            .fetch_add(data.len() as u64, Ordering::Relaxed);
                        let mut out = Vec::with_capacity(9);
                        out.push(STATUS_OK);
                        out.extend_from_slice(&off.to_le_bytes());
                        out
                    }
                    Err(e) => Self::err_resp(&e.to_string()),
                };
                counters.append_ops.fetch_add(1, Ordering::Relaxed);
                counters
                    .append_us_sum
                    .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                r
            }
            RpcOp::ReadChunk => {
                if req.len() < 25 {
                    return Self::err_resp("bad ReadChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                let offset = u64::from_le_bytes(req[13..21].try_into().unwrap());
                let len = u32::from_le_bytes(req[21..25].try_into().unwrap()) as usize;
                let r = match node.read_chunk(disk_id, chunk_id, offset, len) {
                    Ok(data) => {
                        counters
                            .read_bytes
                            .fetch_add(data.len() as u64, Ordering::Relaxed);
                        let mut out = Vec::with_capacity(1 + data.len());
                        out.push(STATUS_OK);
                        out.extend_from_slice(&data);
                        out
                    }
                    Err(e) => Self::err_resp(&e.to_string()),
                };
                counters.read_ops.fetch_add(1, Ordering::Relaxed);
                counters
                    .read_us_sum
                    .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                r
            }
            RpcOp::SealChunk => {
                if req.len() < 13 {
                    return Self::err_resp("bad SealChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                let r = match node.seal_chunk(disk_id, chunk_id) {
                    Ok(()) => vec![STATUS_OK],
                    Err(e) => Self::err_resp(&e.to_string()),
                };
                counters.seal_ops.fetch_add(1, Ordering::Relaxed);
                counters
                    .seal_us_sum
                    .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                r
            }
            RpcOp::DeleteChunk => {
                if req.len() < 13 {
                    return Self::err_resp("bad DeleteChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                let r = match node.delete_chunk(disk_id, chunk_id) {
                    Ok(()) => vec![STATUS_OK],
                    Err(e) => Self::err_resp(&e.to_string()),
                };
                counters.delete_ops.fetch_add(1, Ordering::Relaxed);
                counters
                    .delete_us_sum
                    .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                r
            }
            RpcOp::StatChunk => {
                if req.len() < 13 {
                    return Self::err_resp("bad StatChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                match node.stat_chunk_summary(disk_id, chunk_id) {
                    Ok((state, version, size)) => {
                        let mut out = Vec::with_capacity(18);
                        out.push(STATUS_OK);
                        out.push(state as u8);
                        out.extend_from_slice(&version.to_le_bytes());
                        out.extend_from_slice(&size.to_le_bytes());
                        out
                    }
                    Err(e) => Self::err_resp(&e.to_string()),
                }
            }
            RpcOp::ListDisks => {
                let mut out = vec![STATUS_OK];
                let summary: Vec<String> = node
                    .stats_per_disk()
                    .into_iter()
                    .map(|(id, prof, path, st)| {
                        format!(
                            "disk{}:{}({})={}[chunks={},extents={}]",
                            id,
                            prof.name(),
                            st.backend,
                            path,
                            st.chunk_count,
                            st.extent_count
                        )
                    })
                    .collect();
                out.extend_from_slice(summary.join(";").as_bytes());
                out
            }
            RpcOp::Sync => {
                let r = match node.sync_all() {
                    Ok(()) => vec![STATUS_OK],
                    Err(e) => Self::err_resp(&e.to_string()),
                };
                counters.sync_ops.fetch_add(1, Ordering::Relaxed);
                counters
                    .sync_us_sum
                    .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                r
            }
            RpcOp::Ping => {
                let mut out = Vec::with_capacity(5);
                out.push(STATUS_OK);
                out.extend_from_slice(b"PONG");
                out
            }
            RpcOp::WriteChunk => {
                // Combined 1-RTT WriteChunk: [op=11(1B), disk_id(4B), chunk_id(8B), version(8B), flags(1B), data...]
                // flags: bit0=create, bit1=seal, bit2=sync
                if req.len() < 22 {
                    return Self::err_resp("bad WriteChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                let version = u64::from_le_bytes(req[13..21].try_into().unwrap());
                let flags = req[21];
                let data = &req[22..];
                let do_create = (flags & 0x01) != 0;
                let do_seal = (flags & 0x02) != 0;
                let do_sync = (flags & 0x04) != 0;

                let mut off = 0u64;
                let mut res: Result<()> = Ok(());
                if do_create {
                    let tc = Instant::now();
                    res = node.create_chunk(disk_id, chunk_id, version);
                    counters.create_ops.fetch_add(1, Ordering::Relaxed);
                    counters
                        .create_us_sum
                        .fetch_add(tc.elapsed().as_micros() as u64, Ordering::Relaxed);
                }
                let mut used_fua_sync = false;
                if res.is_ok() && !data.is_empty() {
                    let ta = Instant::now();
                    let wres = if do_sync {
                        // 1× Single-Disk NVMe FUA (`RWF_DSYNC` / SPDK FUA):
                        // zero `fdatasync`, zero cross-disk `sync_all()` lock contention!
                        used_fua_sync = true;
                        node.append_chunk_sync(disk_id, chunk_id, data)
                    } else {
                        node.append_chunk(disk_id, chunk_id, data)
                    };
                    match wres {
                        Ok(o) => {
                            off = o;
                            counters
                                .append_bytes
                                .fetch_add(data.len() as u64, Ordering::Relaxed);
                        }
                        Err(e) => res = Err(e),
                    }
                    counters.append_ops.fetch_add(1, Ordering::Relaxed);
                    counters
                        .append_us_sum
                        .fetch_add(ta.elapsed().as_micros() as u64, Ordering::Relaxed);
                }
                if res.is_ok() && do_seal {
                    let ts = Instant::now();
                    res = node.seal_chunk(disk_id, chunk_id);
                    counters.seal_ops.fetch_add(1, Ordering::Relaxed);
                    counters
                        .seal_us_sum
                        .fetch_add(ts.elapsed().as_micros() as u64, Ordering::Relaxed);
                }
                if res.is_ok() && do_sync && !used_fua_sync {
                    let ty = Instant::now();
                    res = node.sync_disk(disk_id);
                    counters.sync_ops.fetch_add(1, Ordering::Relaxed);
                    counters
                        .sync_us_sum
                        .fetch_add(ty.elapsed().as_micros() as u64, Ordering::Relaxed);
                }
                match res {
                    Ok(()) => {
                        let mut out = Vec::with_capacity(9);
                        out.push(STATUS_OK);
                        out.extend_from_slice(&off.to_le_bytes());
                        out
                    }
                    Err(e) => Self::err_resp(&e.to_string()),
                }
            }
            RpcOp::BatchDeleteChunks => {
                if req.len() < 5 {
                    return Self::err_resp("bad BatchDeleteChunks args");
                }
                let count = u32::from_le_bytes(req[1..5].try_into().unwrap()) as usize;
                if req.len() < 5 + count * 12 {
                    return Self::err_resp("truncated BatchDeleteChunks payload");
                }
                let mut failed: Vec<u32> = Vec::new();
                for i in 0..count {
                    let base = 5 + i * 12;
                    let disk_id = u32::from_le_bytes(req[base..base + 4].try_into().unwrap());
                    let chunk_id = u64::from_le_bytes(req[base + 4..base + 12].try_into().unwrap());
                    let td = Instant::now();
                    match node.delete_chunk(disk_id, chunk_id) {
                        Ok(()) | Err(XstorError::ChunkNotFound(_)) => {}
                        Err(_) => failed.push(i as u32),
                    }
                    counters.delete_ops.fetch_add(1, Ordering::Relaxed);
                    counters
                        .delete_us_sum
                        .fetch_add(td.elapsed().as_micros() as u64, Ordering::Relaxed);
                }
                let mut out = Vec::with_capacity(5 + failed.len() * 4);
                out.push(STATUS_OK);
                out.extend_from_slice(&(failed.len() as u32).to_le_bytes());
                for idx in failed {
                    out.extend_from_slice(&idx.to_le_bytes());
                }
                out
            }
            RpcOp::PullChunk => {
                // P2P Direct-Pull: [op=13(1B), dst_disk(4B), chunk_id(8B), ver(8B), src_disk(4B), step(4B), addr_len(2B), src_addr...]
                if req.len() < 31 {
                    return Self::err_resp("bad PullChunk args");
                }
                let dst_disk = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                let version = u64::from_le_bytes(req[13..21].try_into().unwrap());
                let src_disk = u32::from_le_bytes(req[21..25].try_into().unwrap());
                let step = u32::from_le_bytes(req[25..29].try_into().unwrap()).max(4096) as u64;
                let addr_len = u16::from_le_bytes(req[29..31].try_into().unwrap()) as usize;
                if req.len() < 31 + addr_len {
                    return Self::err_resp("truncated PullChunk src_addr");
                }
                let Ok(src_addr) = std::str::from_utf8(&req[31..31 + addr_len]) else {
                    return Self::err_resp("invalid utf8 PullChunk src_addr");
                };
                let pull_res: Result<u64> = (|| {
                    let mut src_cli = UtcpStorageClient::connect(src_addr, UtcpConfig::default())?;
                    let (_, _, total_size) = src_cli.stat_chunk(src_disk, chunk_id)?;
                    let _ = node.delete_chunk(dst_disk, chunk_id);
                    node.create_chunk(dst_disk, chunk_id, version)?;
                    let mut offset = 0u64;
                    while offset < total_size {
                        let len = (total_size - offset).min(step) as usize;
                        let buf = src_cli.read_chunk(src_disk, chunk_id, offset, len)?;
                        if buf.is_empty() {
                            return Err(XstorError::Protocol("unexpected EOF in P2P PullChunk".into()));
                        }
                        if offset + buf.len() as u64 >= total_size {
                            node.append_chunk_sync(dst_disk, chunk_id, &buf)?;
                        } else {
                            node.append_chunk(dst_disk, chunk_id, &buf)?;
                        }
                        offset += buf.len() as u64;
                    }
                    node.seal_chunk(dst_disk, chunk_id)?;
                    if total_size == 0 {
                        let _ = node.sync_all();
                    }
                    let (_, _, dst_size) = node.stat_chunk_summary(dst_disk, chunk_id)?;
                    if dst_size != total_size {
                        let _ = node.delete_chunk(dst_disk, chunk_id);
                        return Err(XstorError::Protocol(format!(
                            "P2P PullChunk size mismatch: src={} dst={}",
                            total_size, dst_size
                        )));
                    }
                    Ok(total_size)
                })();
                match pull_res {
                    Ok(bytes) => {
                        let mut out = Vec::with_capacity(9);
                        out.push(STATUS_OK);
                        out.extend_from_slice(&bytes.to_le_bytes());
                        out
                    }
                    Err(e) => Self::err_resp(&e.to_string()),
                }
            }
            RpcOp::GetStats => {
                let s = counters.snapshot();
                let mut out = Vec::with_capacity(1 + 16 * 8);
                out.push(STATUS_OK);
                for v in [
                    s.create_ops,
                    s.create_us_sum,
                    s.append_ops,
                    s.append_us_sum,
                    s.append_bytes,
                    s.read_ops,
                    s.read_us_sum,
                    s.read_bytes,
                    s.seal_ops,
                    s.seal_us_sum,
                    s.delete_ops,
                    s.delete_us_sum,
                    s.sync_ops,
                    s.sync_us_sum,
                    s.err_ops,
                    s.rss_bytes,
                ] {
                    out.extend_from_slice(&v.to_le_bytes());
                }
                out
            }
        };
        if resp.first().copied() == Some(STATUS_ERR) {
            counters.err_ops.fetch_add(1, Ordering::Relaxed);
        }
        resp
    }

    fn err_resp(msg: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + msg.len());
        out.push(STATUS_ERR);
        out.extend_from_slice(msg.as_bytes());
        out
    }
}

/// Strongly-typed Colossus D-server RPC Client over uTCP (explicit `disk_id` per operation).
pub struct UtcpStorageClient {
    stream: UtcpStream,
}

impl UtcpStorageClient {
    pub fn connect(addr: &str, cfg: UtcpConfig) -> Result<Self> {
        let stream = UtcpStream::connect(addr, cfg)?;
        Ok(Self { stream })
    }

    fn call(&mut self, req: &[u8]) -> Result<Vec<u8>> {
        self.stream.send_frame_pipelined(req)?;
        let resp = self.stream.recv_frame()?;
        if resp.is_empty() {
            return Err(XstorError::Protocol("empty rpc response".into()));
        }
        if resp[0] == STATUS_OK {
            Ok(resp[1..].to_vec())
        } else {
            let msg = String::from_utf8_lossy(&resp[1..]).to_string();
            Err(XstorError::Protocol(msg))
        }
    }

    pub fn ping(&mut self) -> Result<()> {
        let res = self.call(&[RpcOp::Ping as u8])?;
        if res == b"PONG" {
            Ok(())
        } else {
            Err(XstorError::Protocol("invalid ping response".into()))
        }
    }

    pub fn list_disks(&mut self) -> Result<String> {
        let res = self.call(&[RpcOp::ListDisks as u8])?;
        Ok(String::from_utf8_lossy(&res).to_string())
    }

    pub fn create_chunk(
        &mut self,
        disk_id: DiskId,
        chunk_id: ChunkId,
        version: ChunkVersion,
    ) -> Result<()> {
        let mut req = Vec::with_capacity(21);
        req.push(RpcOp::CreateChunk as u8);
        req.extend_from_slice(&disk_id.to_le_bytes());
        req.extend_from_slice(&chunk_id.to_le_bytes());
        req.extend_from_slice(&version.to_le_bytes());
        self.call(&req)?;
        Ok(())
    }

    pub fn append_chunk(&mut self, disk_id: DiskId, chunk_id: ChunkId, data: &[u8]) -> Result<u64> {
        let mut req = Vec::with_capacity(13 + data.len());
        req.push(RpcOp::AppendChunk as u8);
        req.extend_from_slice(&disk_id.to_le_bytes());
        req.extend_from_slice(&chunk_id.to_le_bytes());
        req.extend_from_slice(data);
        let resp = self.call(&req)?;
        if resp.len() < 8 {
            return Err(XstorError::Protocol("short AppendChunk response".into()));
        }
        Ok(u64::from_le_bytes(resp[0..8].try_into().unwrap()))
    }

    pub fn read_chunk(
        &mut self,
        disk_id: DiskId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>> {
        let mut req = Vec::with_capacity(25);
        req.push(RpcOp::ReadChunk as u8);
        req.extend_from_slice(&disk_id.to_le_bytes());
        req.extend_from_slice(&chunk_id.to_le_bytes());
        req.extend_from_slice(&offset.to_le_bytes());
        req.extend_from_slice(&(len as u32).to_le_bytes());
        self.call(&req)
    }

    pub fn seal_chunk(&mut self, disk_id: DiskId, chunk_id: ChunkId) -> Result<()> {
        let mut req = Vec::with_capacity(13);
        req.push(RpcOp::SealChunk as u8);
        req.extend_from_slice(&disk_id.to_le_bytes());
        req.extend_from_slice(&chunk_id.to_le_bytes());
        self.call(&req)?;
        Ok(())
    }

    pub fn delete_chunk(&mut self, disk_id: DiskId, chunk_id: ChunkId) -> Result<()> {
        let mut req = Vec::with_capacity(13);
        req.push(RpcOp::DeleteChunk as u8);
        req.extend_from_slice(&disk_id.to_le_bytes());
        req.extend_from_slice(&chunk_id.to_le_bytes());
        self.call(&req)?;
        Ok(())
    }

    pub fn stat_chunk(
        &mut self,
        disk_id: DiskId,
        chunk_id: ChunkId,
    ) -> Result<(ChunkState, ChunkVersion, u64)> {
        let mut req = Vec::with_capacity(13);
        req.push(RpcOp::StatChunk as u8);
        req.extend_from_slice(&disk_id.to_le_bytes());
        req.extend_from_slice(&chunk_id.to_le_bytes());
        let resp = self.call(&req)?;
        if resp.len() < 17 {
            return Err(XstorError::Protocol("short StatChunk response".into()));
        }
        let state = ChunkState::from_u8(resp[0])
            .ok_or_else(|| XstorError::Protocol("invalid chunk state".into()))?;
        let version = u64::from_le_bytes(resp[1..9].try_into().unwrap());
        let size = u64::from_le_bytes(resp[9..17].try_into().unwrap());
        Ok((state, version, size))
    }

    pub fn sync(&mut self) -> Result<()> {
        self.call(&[RpcOp::Sync as u8])?;
        Ok(())
    }

    /// Combined 1-RTT WriteChunk RPC: optionally creates, appends `data`, seals, and syncs in ONE round-trip!
    #[allow(clippy::too_many_arguments)]
    pub fn write_chunk(
        &mut self,
        disk_id: DiskId,
        chunk_id: ChunkId,
        version: ChunkVersion,
        create: bool,
        seal: bool,
        sync: bool,
        data: &[u8],
    ) -> Result<u64> {
        let mut flags = 0u8;
        if create {
            flags |= 0x01;
        }
        if seal {
            flags |= 0x02;
        }
        if sync {
            flags |= 0x04;
        }
        let mut req = Vec::with_capacity(22 + data.len());
        req.push(RpcOp::WriteChunk as u8);
        req.extend_from_slice(&disk_id.to_le_bytes());
        req.extend_from_slice(&chunk_id.to_le_bytes());
        req.extend_from_slice(&version.to_le_bytes());
        req.push(flags);
        req.extend_from_slice(data);
        let resp = self.call(&req)?;
        if resp.len() < 8 {
            return Err(XstorError::Protocol("short WriteChunk response".into()));
        }
        Ok(u64::from_le_bytes(resp[0..8].try_into().unwrap()))
    }

    /// Batched physical chunk delete: deletes up to hundreds of `(disk_id, chunk_id)` in 1 uTCP RTT!
    /// Returns indices of any items that failed (idempotent: `ChunkNotFound` is treated as success).
    pub fn batch_delete_chunks(&mut self, items: &[(DiskId, ChunkId)]) -> Result<Vec<usize>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut req = Vec::with_capacity(5 + items.len() * 12);
        req.push(RpcOp::BatchDeleteChunks as u8);
        req.extend_from_slice(&(items.len() as u32).to_le_bytes());
        for &(disk_id, chunk_id) in items {
            req.extend_from_slice(&disk_id.to_le_bytes());
            req.extend_from_slice(&chunk_id.to_le_bytes());
        }
        let resp = self.call(&req)?;
        if resp.len() < 4 {
            return Err(XstorError::Protocol("short BatchDeleteChunks response".into()));
        }
        let n_fail = u32::from_le_bytes(resp[0..4].try_into().unwrap()) as usize;
        let mut out = Vec::with_capacity(n_fail);
        for i in 0..n_fail {
            let off = 4 + i * 4;
            if off + 4 <= resp.len() {
                out.push(u32::from_le_bytes(resp[off..off + 4].try_into().unwrap()) as usize);
            }
        }
        Ok(out)
    }

    /// P2P Direct-Pull Chunk Repair: instructs this target `xstor-server` to pull `chunk_id`
    /// directly from `src_addr` (`src_disk_id`), seal & FUA-sync locally, returning pulled bytes.
    pub fn pull_chunk(
        &mut self,
        dst_disk_id: DiskId,
        chunk_id: ChunkId,
        version: ChunkVersion,
        src_addr: &str,
        src_disk_id: DiskId,
        step_bytes: u32,
    ) -> Result<u64> {
        let ab = src_addr.as_bytes();
        let mut req = Vec::with_capacity(31 + ab.len());
        req.push(RpcOp::PullChunk as u8);
        req.extend_from_slice(&dst_disk_id.to_le_bytes());
        req.extend_from_slice(&chunk_id.to_le_bytes());
        req.extend_from_slice(&version.to_le_bytes());
        req.extend_from_slice(&src_disk_id.to_le_bytes());
        req.extend_from_slice(&step_bytes.to_le_bytes());
        req.extend_from_slice(&(ab.len() as u16).to_le_bytes());
        req.extend_from_slice(ab);
        let resp = self.call(&req)?;
        if resp.len() < 8 {
            return Err(XstorError::Protocol("short PullChunk response".into()));
        }
        Ok(u64::from_le_bytes(resp[0..8].try_into().unwrap()))
    }

    /// Query real-time per-operation throughput, IOPS, and latency counters from this D-Server.
    pub fn get_stats(&mut self) -> Result<DServerStats> {
        let resp = self.call(&[RpcOp::GetStats as u8])?;
        if resp.len() < 15 * 8 {
            return Err(XstorError::Protocol("short GetStats response".into()));
        }
        let u = |i: usize| -> u64 {
            u64::from_le_bytes(resp[i * 8..(i + 1) * 8].try_into().unwrap())
        };
        Ok(DServerStats {
            create_ops: u(0),
            create_us_sum: u(1),
            append_ops: u(2),
            append_us_sum: u(3),
            append_bytes: u(4),
            read_ops: u(5),
            read_us_sum: u(6),
            read_bytes: u(7),
            seal_ops: u(8),
            seal_us_sum: u(9),
            delete_ops: u(10),
            delete_us_sum: u(11),
            sync_ops: u(12),
            sync_us_sum: u(13),
            err_ops: u(14),
            rss_bytes: if resp.len() >= 16 * 8 { u(15) } else { 0 },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xstor_core::{DiskSpec, EngineConfig, IoBackendKind};

    #[test]
    fn test_utcp_storage_rpc_end_to_end() {
        let path = format!("/tmp/xstor_utcp_rpc_{}.img", std::process::id());
        let _ = std::fs::remove_file(&path);

        let cfg = EngineConfig {
            device_path: path.clone(),
            capacity_bytes: 32 * 1024 * 1024,
            num_shards: 2,
            backend: IoBackendKind::Spdk,
            ..EngineConfig::default()
        };
        let store = Arc::new(ChunkStore::open(cfg).unwrap());
        let server =
            UtcpStorageServer::bind("127.0.0.1:0", Arc::clone(&store), UtcpConfig::default())
                .unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let stop = server.stop_handle();

        let srv_handle = thread::spawn(move || {
            let _ = server.serve();
        });

        let mut client = UtcpStorageClient::connect(&addr, UtcpConfig::default()).unwrap();
        client.ping().unwrap();
        client.create_chunk(0, 777, 1).unwrap();

        let small = vec![0x5Au8; 4096];
        assert_eq!(client.append_chunk(0, 777, &small).unwrap(), 0);
        assert_eq!(client.read_chunk(0, 777, 0, 4096).unwrap(), small);

        let large: Vec<u8> = (0..256 * 1024).map(|i| (i * 29) as u8).collect();
        assert_eq!(client.append_chunk(0, 777, &large).unwrap(), 4096);
        assert_eq!(client.read_chunk(0, 777, 4096, large.len()).unwrap(), large);

        client.seal_chunk(0, 777).unwrap();
        let (st, ver, sz) = client.stat_chunk(0, 777).unwrap();
        assert_eq!(st, ChunkState::Sealed);
        assert_eq!(ver, 1);
        assert_eq!(sz, (small.len() + large.len()) as u64);

        client.delete_chunk(0, 777).unwrap();
        stop.store(true, Ordering::Relaxed);
        drop(client);
        let _ = srv_handle.join();
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_utcp_multi_disk_heterogeneous_rpc() {
        let pid = std::process::id();
        let p0 = format!("/tmp/xstor_utcp_md0_{}.img", pid);
        let p1 = format!("/tmp/xstor_utcp_md1_{}.img", pid);
        let p2 = format!("/tmp/xstor_utcp_md2_{}.img", pid);
        for p in [&p0, &p1, &p2] {
            let _ = std::fs::remove_file(p);
        }

        let specs = vec![
            DiskSpec::parse_cli(0, &format!("ext4:{}:16", p0), 2, 16, false, true).unwrap(),
            DiskSpec::parse_cli(1, &format!("iouring:{}:16", p1), 2, 16, false, true).unwrap(),
            DiskSpec::parse_cli(2, &format!("spdk:{}:16", p2), 2, 16, false, true).unwrap(),
        ];
        let node = Arc::new(MultiDiskStore::open(specs).unwrap());
        let server =
            UtcpStorageServer::bind_multi("127.0.0.1:0", Arc::clone(&node), UtcpConfig::default())
                .unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let stop = server.stop_handle();
        let srv_handle = thread::spawn(move || {
            let _ = server.serve();
        });

        let mut client = UtcpStorageClient::connect(&addr, UtcpConfig::default()).unwrap();
        let info = client.list_disks().unwrap();
        assert!(info.contains("disk0:") && info.contains("disk1:") && info.contains("disk2:"));

        // Explicit disk_id routing (zero global chunk_dir map in xstor-server!).
        for d in 0..3u32 {
            let cid = 5000 + d as u64;
            client.create_chunk(d, cid, 1).unwrap();
            let payload = vec![(0xA0 + d) as u8; 4096];
            client.append_chunk(d, cid, &payload).unwrap();
            assert_eq!(client.read_chunk(d, cid, 0, 4096).unwrap(), payload);
        }

        stop.store(true, Ordering::Relaxed);
        drop(client);
        let _ = srv_handle.join();
        for p in [&p0, &p1, &p2] {
            let _ = std::fs::remove_file(p);
        }
    }
}
