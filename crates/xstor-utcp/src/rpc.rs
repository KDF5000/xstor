use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

use xstor_core::{
    ChunkId, ChunkState, ChunkVersion, DeploymentProfile, DiskId, Result, XstorError,
};
use xstor_engine::{ChunkStore, MultiDiskStore};

use crate::connection::{UtcpConfig, UtcpListener, UtcpStream};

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
    pub fn serve(&self) -> Result<()> {
        while !self.stop.load(Ordering::Relaxed) {
            let mut stream = match self.listener.try_accept() {
                Ok(Some(s)) => s,
                Ok(None) | Err(_) => continue,
            };
            let node = Arc::clone(&self.node);
            let stop = Arc::clone(&self.stop);
            thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let req = match stream.recv_frame() {
                        Ok(f) => f,
                        Err(_) => break,
                    };
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let resp = Self::dispatch(&node, &req);
                    if stream.send_frame_pipelined(&resp).is_err() {
                        break;
                    }
                }
            });
        }
        Ok(())
    }

    fn dispatch(node: &MultiDiskStore, req: &[u8]) -> Vec<u8> {
        if req.is_empty() {
            return Self::err_resp("empty rpc request");
        }
        let Some(op) = RpcOp::from_u8(req[0]) else {
            return Self::err_resp("unknown rpc opcode");
        };

        // Wire layout for all chunk ops: [op(1B), disk_id(4B), chunk_id(8B), ...]
        match op {
            RpcOp::CreateChunk => {
                if req.len() < 21 {
                    return Self::err_resp("bad CreateChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                let version = u64::from_le_bytes(req[13..21].try_into().unwrap());
                match node.create_chunk(disk_id, chunk_id, version) {
                    Ok(()) => vec![STATUS_OK],
                    Err(e) => Self::err_resp(&e.to_string()),
                }
            }
            RpcOp::AppendChunk => {
                if req.len() < 13 {
                    return Self::err_resp("bad AppendChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                let data = &req[13..];
                match node.append_chunk(disk_id, chunk_id, data) {
                    Ok(off) => {
                        let mut out = Vec::with_capacity(9);
                        out.push(STATUS_OK);
                        out.extend_from_slice(&off.to_le_bytes());
                        out
                    }
                    Err(e) => Self::err_resp(&e.to_string()),
                }
            }
            RpcOp::ReadChunk => {
                if req.len() < 25 {
                    return Self::err_resp("bad ReadChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                let offset = u64::from_le_bytes(req[13..21].try_into().unwrap());
                let len = u32::from_le_bytes(req[21..25].try_into().unwrap()) as usize;
                match node.read_chunk(disk_id, chunk_id, offset, len) {
                    Ok(data) => {
                        let mut out = Vec::with_capacity(1 + data.len());
                        out.push(STATUS_OK);
                        out.extend_from_slice(&data);
                        out
                    }
                    Err(e) => Self::err_resp(&e.to_string()),
                }
            }
            RpcOp::SealChunk => {
                if req.len() < 13 {
                    return Self::err_resp("bad SealChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                match node.seal_chunk(disk_id, chunk_id) {
                    Ok(()) => vec![STATUS_OK],
                    Err(e) => Self::err_resp(&e.to_string()),
                }
            }
            RpcOp::DeleteChunk => {
                if req.len() < 13 {
                    return Self::err_resp("bad DeleteChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                match node.delete_chunk(disk_id, chunk_id) {
                    Ok(()) => vec![STATUS_OK],
                    Err(e) => Self::err_resp(&e.to_string()),
                }
            }
            RpcOp::StatChunk => {
                if req.len() < 13 {
                    return Self::err_resp("bad StatChunk args");
                }
                let disk_id = u32::from_le_bytes(req[1..5].try_into().unwrap());
                let chunk_id = u64::from_le_bytes(req[5..13].try_into().unwrap());
                match node.stat_chunk(disk_id, chunk_id) {
                    Ok(meta) => {
                        let mut out = Vec::with_capacity(18);
                        out.push(STATUS_OK);
                        out.push(meta.state as u8);
                        out.extend_from_slice(&meta.version.to_le_bytes());
                        out.extend_from_slice(&meta.size.to_le_bytes());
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
            RpcOp::Sync => match node.sync_all() {
                Ok(()) => vec![STATUS_OK],
                Err(e) => Self::err_resp(&e.to_string()),
            },
            RpcOp::Ping => {
                let mut out = Vec::with_capacity(5);
                out.push(STATUS_OK);
                out.extend_from_slice(b"PONG");
                out
            }
        }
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
