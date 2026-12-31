use super::*;

/// Full-duplex pipelined multiplexed TCP channel (`[len:4][0xFE][req_id:8][payload]`):
/// - **Lock-Free Direct-Indexed 2048-Slot Waiter Table** (ZERO `HashMap` Mutex contention!).
/// - **Writer thread**: coalesces up to 64 concurrent RPC frames from multiple business threads
///   into ONE `write_all()` syscall (1 SKB!) without waiting for prior responses.
/// - **Reader thread**: uses a 256 KiB `BufReader` to drain dozens of response frames per kernel
///   `read()` syscall and wakes each caller in O(1) directly via slot index `req_id & 2047`!
const MUX_SLOTS: usize = 2048;

struct MuxSlot {
    req_id: AtomicU64,
    resp: Mutex<Option<(u64, Result<Vec<u8>>)>>,
    cvar: Condvar,
}

struct MuxChannel {
    alive: Arc<AtomicBool>,
    next_req_id: AtomicU64,
    slots: Arc<Vec<MuxSlot>>,
    tx: mpsc::SyncSender<(u64, Vec<u8>)>,
}

impl MuxChannel {
    fn connect(addr: &str) -> Result<Arc<Self>> {
        let stream = TcpStream::connect(addr)?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
        let mut writer_stream = stream.try_clone()?;
        let mut reader = std::io::BufReader::with_capacity(256 * 1024, stream);

        let alive = Arc::new(AtomicBool::new(true));
        let slots: Arc<Vec<MuxSlot>> = Arc::new(
            (0..MUX_SLOTS)
                .map(|_| MuxSlot {
                    req_id: AtomicU64::new(0),
                    resp: Mutex::new(None),
                    cvar: Condvar::new(),
                })
                .collect(),
        );
        let (tx, rx) = mpsc::sync_channel::<(u64, Vec<u8>)>(2048);

        // Writer thread: drain up to 64 frames and flush in ONE TCP `write_all` syscall!
        let w_alive = Arc::clone(&alive);
        let w_slots = Arc::clone(&slots);
        thread::spawn(move || {
            let mut batch: Vec<(u64, Vec<u8>)> = Vec::with_capacity(64);
            let mut wire_buf: Vec<u8> = Vec::with_capacity(64 * 1024);
            while w_alive.load(Ordering::Relaxed) {
                let first = match rx.recv() {
                    Ok(item) => item,
                    Err(_) => break,
                };
                batch.clear();
                batch.push(first);
                while batch.len() < 64 {
                    match rx.try_recv() {
                        Ok(item) => batch.push(item),
                        Err(_) => break,
                    }
                }
                wire_buf.clear();
                for (rid, req) in &batch {
                    let frame_len = (9 + req.len()) as u32;
                    wire_buf.extend_from_slice(&frame_len.to_le_bytes());
                    wire_buf.push(MUX_OP);
                    wire_buf.extend_from_slice(&rid.to_le_bytes());
                    wire_buf.extend_from_slice(req);
                }
                if writer_stream.write_all(&wire_buf).is_err() {
                    w_alive.store(false, Ordering::Release);
                    for s in w_slots.iter() {
                        let rid = s.req_id.load(Ordering::Acquire);
                        if rid != 0 {
                            let mut g = s.resp.lock().unwrap();
                            *g = Some((rid, Err(XstorError::Protocol("mux write closed".into()))));
                            s.cvar.notify_all();
                        }
                    }
                    break;
                }
            }
        });

        // Reader thread: read frames from 256 KiB BufReader and demux in O(1) via slot index!
        let r_alive = Arc::clone(&alive);
        let r_slots = Arc::clone(&slots);
        thread::spawn(move || {
            let mut len_buf = [0u8; 4];
            let mut hdr_buf = [0u8; 9];
            while r_alive.load(Ordering::Relaxed) {
                if reader.read_exact(&mut len_buf).is_err() {
                    break;
                }
                let frame_len = u32::from_le_bytes(len_buf) as usize;
                if frame_len < 9 || frame_len > 64 * 1024 * 1024 {
                    break;
                }
                if reader.read_exact(&mut hdr_buf).is_err() || hdr_buf[0] != MUX_OP {
                    break;
                }
                let rid = u64::from_le_bytes(hdr_buf[1..9].try_into().unwrap());
                let mut payload = vec![0u8; frame_len - 9];
                if reader.read_exact(&mut payload).is_err() {
                    break;
                }
                let slot = &r_slots[(rid as usize) & (MUX_SLOTS - 1)];
                let mut g = slot.resp.lock().unwrap();
                *g = Some((rid, Ok(payload)));
                slot.cvar.notify_all();
            }
            r_alive.store(false, Ordering::Release);
            for s in r_slots.iter() {
                let rid = s.req_id.load(Ordering::Acquire);
                if rid != 0 {
                    let mut g = s.resp.lock().unwrap();
                    *g = Some((rid, Err(XstorError::Protocol("mux read closed".into()))));
                    s.cvar.notify_all();
                }
            }
        });

        Ok(Arc::new(Self {
            alive,
            next_req_id: AtomicU64::new(1),
            slots,
            tx,
        }))
    }

    fn call(&self, req: &[u8]) -> Result<Vec<u8>> {
        if !self.alive.load(Ordering::Acquire) {
            return Err(XstorError::Protocol("mux channel closed".into()));
        }
        let rid = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let slot = &self.slots[(rid as usize) & (MUX_SLOTS - 1)];
        let mut g = slot.resp.lock().unwrap();
        while slot.req_id.load(Ordering::Acquire) != 0 {
            g = slot.cvar.wait(g).unwrap();
        }
        *g = None;
        slot.req_id.store(rid, Ordering::Release);
        drop(g);

        if self.tx.send((rid, req.to_vec())).is_err() {
            slot.req_id.store(0, Ordering::Release);
            slot.cvar.notify_all();
            return Err(XstorError::Protocol("mux writer closed".into()));
        }
        let mut g = slot.resp.lock().unwrap();
        loop {
            if let Some((got_rid, _)) = g.as_ref() {
                if *got_rid == rid {
                    let (_, res) = g.take().unwrap();
                    slot.req_id.store(0, Ordering::Release);
                    slot.cvar.notify_all();
                    return res;
                }
            }
            if !self.alive.load(Ordering::Acquire) {
                slot.req_id.store(0, Ordering::Release);
                slot.cvar.notify_all();
                return Err(XstorError::Protocol("mux channel closed".into()));
            }
            g = slot.cvar.wait(g).unwrap();
        }
    }
}

struct MuxConnPool {
    num_conns: usize,
    rr: AtomicUsize,
    state: RwLock<(String, Vec<Arc<MuxChannel>>)>,
}

impl MuxConnPool {
    fn new(num_conns: usize) -> Arc<Self> {
        Arc::new(Self {
            num_conns: num_conns.max(1),
            rr: AtomicUsize::new(0),
            state: RwLock::new((String::new(), Vec::new())),
        })
    }

    fn get_or_connect(&self, target: &str) -> Result<Arc<MuxChannel>> {
        {
            let st = self.state.read().unwrap();
            if st.0 == target && !st.1.is_empty() {
                let idx = self.rr.fetch_add(1, Ordering::Relaxed) % st.1.len();
                let ch = &st.1[idx];
                if ch.alive.load(Ordering::Acquire) {
                    return Ok(Arc::clone(ch));
                }
            }
        }
        let mut st = self.state.write().unwrap();
        if st.0 != target || st.1.is_empty() || st.1.iter().any(|c| !c.alive.load(Ordering::Acquire))
        {
            let mut chans = Vec::with_capacity(self.num_conns);
            for _ in 0..self.num_conns {
                chans.push(MuxChannel::connect(target)?);
            }
            st.0 = target.to_string();
            st.1 = chans;
        }
        let idx = self.rr.fetch_add(1, Ordering::Relaxed) % st.1.len();
        Ok(Arc::clone(&st.1[idx]))
    }

    fn send(&self, target: &str, req: &[u8]) -> Result<Vec<u8>> {
        let ch = self.get_or_connect(target)?;
        ch.call(req)
    }
}

/// Lock-Free Slot-Table Batched `sendmmsg(64)` / `recvmmsg(64)` uTCP Meta-Shard Client Channel:
/// - ZERO `HashMap` lock contention: 1024 pre-allocated direct-indexed slots (`req_id & 1023`).
/// - Writer thread coalesces up to 64 concurrent RPCs into ONE `sendmmsg()` syscall.
/// - Reader thread drains up to 64 responses in ONE `recvmmsg()` syscall, verifies CRC32C, and
///   wakes callers directly via slot index!
const UTCP_CLIENT_SLOTS: usize = 1024;

struct UtcpSlot {
    req_id: AtomicU64,
    resp: Mutex<Option<(u64, Result<Vec<u8>>)>>,
    cvar: Condvar,
}

struct UtcpMetaChannel {
    alive: Arc<AtomicBool>,
    next_req_id: AtomicU64,
    slots: Arc<Vec<UtcpSlot>>,
    tx: mpsc::SyncSender<(u64, Vec<u8>)>,
}

impl UtcpMetaChannel {
    fn connect(addr: &str) -> Result<Arc<Self>> {
        let sa: std::net::SocketAddr = addr
            .parse()
            .map_err(|e| XstorError::Protocol(format!("invalid uTCP target {}: {}", addr, e)))?;
        let bind_addr = if sa.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" };
        let sock = std::net::UdpSocket::bind(bind_addr)?;
        sock.connect(sa)?;
        let fd = sock.as_raw_fd();
        unsafe {
            let buf_sz: libc::c_int = 8 * 1024 * 1024;
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                &buf_sz as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                &buf_sz as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
            let tv = libc::timeval {
                tv_sec: 0,
                tv_usec: 20_000,
            };
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_RCVTIMEO,
                &tv as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::timeval>() as libc::socklen_t,
            );
        }
        let sock_arc = Arc::new(sock);
        let alive = Arc::new(AtomicBool::new(true));
        let slots: Arc<Vec<UtcpSlot>> = Arc::new(
            (0..UTCP_CLIENT_SLOTS)
                .map(|_| UtcpSlot {
                    req_id: AtomicU64::new(0),
                    resp: Mutex::new(None),
                    cvar: Condvar::new(),
                })
                .collect(),
        );
        let (tx, rx) = mpsc::sync_channel::<(u64, Vec<u8>)>(2048);

        // Writer thread: drain up to 64 requests and flush via ONE `sendmmsg` syscall!
        let w_alive = Arc::clone(&alive);
        let w_sock = Arc::clone(&sock_arc);
        thread::spawn(move || {
            let w_fd = w_sock.as_raw_fd();
            let mut batch: Vec<(u64, Vec<u8>)> = Vec::with_capacity(UTCP_BATCH_MAX);
            let mut tx_bufs: Vec<Vec<u8>> = (0..UTCP_BATCH_MAX)
                .map(|_| Vec::with_capacity(256))
                .collect();
            let mut tx_iovs: Vec<libc::iovec> =
                vec![unsafe { std::mem::zeroed() }; UTCP_BATCH_MAX];
            let mut tx_msgs: Vec<libc::mmsghdr> =
                vec![unsafe { std::mem::zeroed() }; UTCP_BATCH_MAX];
            while w_alive.load(Ordering::Relaxed) {
                let first = match rx.recv() {
                    Ok(item) => item,
                    Err(_) => break,
                };
                batch.clear();
                batch.push(first);
                while batch.len() < UTCP_BATCH_MAX {
                    match rx.try_recv() {
                        Ok(item) => batch.push(item),
                        Err(_) => break,
                    }
                }
                for (i, (rid, req)) in batch.iter().enumerate() {
                    encode_utcp_meta_pkt(*rid, req, &mut tx_bufs[i]);
                    tx_iovs[i] = libc::iovec {
                        iov_base: tx_bufs[i].as_mut_ptr() as *mut libc::c_void,
                        iov_len: tx_bufs[i].len(),
                    };
                    tx_msgs[i].msg_hdr.msg_name = std::ptr::null_mut();
                    tx_msgs[i].msg_hdr.msg_namelen = 0;
                    tx_msgs[i].msg_hdr.msg_iov = &mut tx_iovs[i];
                    tx_msgs[i].msg_hdr.msg_iovlen = 1;
                    tx_msgs[i].msg_len = 0;
                }
                let rc = unsafe {
                    libc::sendmmsg(w_fd, tx_msgs.as_mut_ptr(), batch.len() as libc::c_uint, 0)
                };
                if rc < 0 {
                    w_alive.store(false, Ordering::Release);
                    break;
                }
            }
        });

        // Reader thread: drain up to 64 responses via ONE `recvmmsg` syscall + O(1) slot wakeup!
        let r_alive = Arc::clone(&alive);
        let r_sock = Arc::clone(&sock_arc);
        let r_slots = Arc::clone(&slots);
        thread::spawn(move || {
            let r_fd = r_sock.as_raw_fd();
            let mut rx_bufs: Vec<Vec<u8>> =
                (0..UTCP_BATCH_MAX).map(|_| vec![0u8; 65536]).collect();
            let mut rx_iovs: Vec<libc::iovec> = rx_bufs
                .iter_mut()
                .map(|b| libc::iovec {
                    iov_base: b.as_mut_ptr() as *mut libc::c_void,
                    iov_len: b.len(),
                })
                .collect();
            let mut rx_msgs: Vec<libc::mmsghdr> =
                vec![unsafe { std::mem::zeroed() }; UTCP_BATCH_MAX];
            while r_alive.load(Ordering::Relaxed) {
                for i in 0..UTCP_BATCH_MAX {
                    rx_msgs[i].msg_hdr.msg_name = std::ptr::null_mut();
                    rx_msgs[i].msg_hdr.msg_namelen = 0;
                    rx_msgs[i].msg_hdr.msg_iov = &mut rx_iovs[i];
                    rx_msgs[i].msg_hdr.msg_iovlen = 1;
                    rx_msgs[i].msg_len = 0;
                }
                let n = unsafe {
                    libc::recvmmsg(
                        r_fd,
                        rx_msgs.as_mut_ptr(),
                        UTCP_BATCH_MAX as libc::c_uint,
                        libc::MSG_WAITFORONE,
                        std::ptr::null_mut(),
                    )
                };
                if n <= 0 {
                    continue;
                }
                for i in 0..(n as usize) {
                    let len = rx_msgs[i].msg_len as usize;
                    if len < UTCP_META_HDR_LEN {
                        continue;
                    }
                    let pkt = &rx_bufs[i][..len];
                    if pkt[..4] != UTCP_META_MAGIC {
                        continue;
                    }
                    let rid = u64::from_le_bytes(pkt[4..12].try_into().unwrap());
                    let expected_crc = u32::from_le_bytes(pkt[12..16].try_into().unwrap());
                    let payload = &pkt[16..];
                    if crc32c(payload) != expected_crc {
                        continue;
                    }
                    let slot = &r_slots[(rid as usize) & (UTCP_CLIENT_SLOTS - 1)];
                    if slot.req_id.load(Ordering::Acquire) == rid {
                        let mut g = slot.resp.lock().unwrap();
                        *g = Some((rid, Ok(payload.to_vec())));
                        slot.cvar.notify_all();
                    }
                }
            }
            r_alive.store(false, Ordering::Release);
        });

        Ok(Arc::new(Self {
            alive,
            next_req_id: AtomicU64::new(1),
            slots,
            tx,
        }))
    }

    fn call(&self, req: &[u8]) -> Result<Vec<u8>> {
        if !self.alive.load(Ordering::Acquire) {
            return Err(XstorError::Protocol("utcp channel closed".into()));
        }
        let rid = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let slot = &self.slots[(rid as usize) & (UTCP_CLIENT_SLOTS - 1)];
        // Wait if this slot is still occupied by an older slow request (rare wrap-around).
        let mut g = slot.resp.lock().unwrap();
        while slot.req_id.load(Ordering::Acquire) != 0 {
            let (ng, _) = slot.cvar.wait_timeout(g, Duration::from_millis(5)).unwrap();
            g = ng;
        }
        *g = None;
        slot.req_id.store(rid, Ordering::Release);
        drop(g);

        // Reliable uTCP delivery: retransmit up to 3 times on packet loss / timeout.
        for attempt in 0..3 {
            if self.tx.send((rid, req.to_vec())).is_err() {
                slot.req_id.store(0, Ordering::Release);
                return Err(XstorError::Protocol("utcp writer closed".into()));
            }
            let wait = Duration::from_millis(30 << attempt);
            let mut g = slot.resp.lock().unwrap();
            let deadline = std::time::Instant::now() + wait;
            loop {
                if let Some((got_rid, _)) = g.as_ref() {
                    if *got_rid == rid {
                        let (_, res) = g.take().unwrap();
                        slot.req_id.store(0, Ordering::Release);
                        slot.cvar.notify_all();
                        return res;
                    }
                }
                let rem = deadline.saturating_duration_since(std::time::Instant::now());
                if rem.is_zero() {
                    break;
                }
                let (ng, _) = slot.cvar.wait_timeout(g, rem).unwrap();
                g = ng;
            }
        }
        slot.req_id.store(0, Ordering::Release);
        slot.cvar.notify_all();
        Err(XstorError::Protocol("utcp rpc timeout".into()))
    }
}

struct UtcpMetaPool {
    num_conns: usize,
    rr: AtomicUsize,
    state: RwLock<(String, Vec<Arc<UtcpMetaChannel>>)>,
}

impl UtcpMetaPool {
    fn new(num_conns: usize) -> Arc<Self> {
        Arc::new(Self {
            num_conns: num_conns.max(1),
            rr: AtomicUsize::new(0),
            state: RwLock::new((String::new(), Vec::new())),
        })
    }

    fn send(&self, target: &str, req: &[u8]) -> Result<Vec<u8>> {
        let ch = {
            let st = self.state.read().unwrap();
            if st.0 == target && !st.1.is_empty() {
                let idx = self.rr.fetch_add(1, Ordering::Relaxed) % st.1.len();
                let c = &st.1[idx];
                if c.alive.load(Ordering::Acquire) {
                    Some(Arc::clone(c))
                } else {
                    None
                }
            } else {
                None
            }
        };
        if let Some(c) = ch {
            return c.call(req);
        }
        let c = {
            let mut st = self.state.write().unwrap();
            if st.0 != target
                || st.1.is_empty()
                || st.1.iter().any(|c| !c.alive.load(Ordering::Acquire))
            {
                let mut chans = Vec::with_capacity(self.num_conns);
                for _ in 0..self.num_conns {
                    chans.push(UtcpMetaChannel::connect(target)?);
                }
                st.0 = target.to_string();
                st.1 = chans;
            }
            let idx = self.rr.fetch_add(1, Ordering::Relaxed) % st.1.len();
            Arc::clone(&st.1[idx])
        };
        c.call(req)
    }
}

/// Resilient Meta-Shard Client with persistent keep-alive TCP, full-duplex multiplexed TCP
/// (`MuxConnPool`), or ultra-fast `SO_REUSEPORT` batched `recvmmsg/sendmmsg` uTCP (`UtcpMetaPool`)!
#[inline]
fn wrap_idemp_req(client_id: u64, req_seq: u64, req: &[u8]) -> Vec<u8> {
    if req_seq == 0 {
        return req.to_vec();
    }
    let mut out = Vec::with_capacity(17 + req.len());
    out.push(IDEMP_OP);
    out.extend_from_slice(&client_id.to_le_bytes());
    out.extend_from_slice(&req_seq.to_le_bytes());
    out.extend_from_slice(req);
    out
}

#[derive(Clone)]
pub struct MetaShardClient {
    /// Active leader is always kept at `peers[0]` and promoted dynamically on `NOT_LEADER` or failover!
    peers: Arc<RwLock<Vec<String>>>,
    conn: Arc<Mutex<Option<(String, TcpStream)>>>,
    mux: Option<Arc<MuxConnPool>>,
    utcp: Option<Arc<UtcpMetaPool>>,
}

impl MetaShardClient {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            peers: Arc::new(RwLock::new(vec![addr.into()])),
            conn: Arc::new(Mutex::new(None)),
            mux: None,
            utcp: None,
        }
    }

    pub fn with_peers(leader: &str, peer_addrs: &[String]) -> Self {
        let mut peers = Vec::with_capacity(peer_addrs.len() + 1);
        if !leader.is_empty() {
            peers.push(leader.to_string());
        }
        for p in peer_addrs {
            if !peers.contains(p) {
                peers.push(p.clone());
            }
        }
        Self {
            peers: Arc::new(RwLock::new(peers)),
            conn: Arc::new(Mutex::new(None)),
            mux: None,
            utcp: None,
        }
    }

    /// Return the currently known active Leader address.
    pub fn active_leader(&self) -> String {
        self.peers
            .read()
            .unwrap()
            .first()
            .cloned()
            .unwrap_or_default()
    }

    pub(super) fn promote_leader(&self, leader: &str) {
        if leader.is_empty() {
            return;
        }
        if self.peers.read().unwrap().first().map(|s| s.as_str()) == Some(leader) {
            return;
        }
        let mut w = self.peers.write().unwrap();
        if let Some(pos) = w.iter().position(|p| p == leader) {
            if pos != 0 {
                let addr = w.remove(pos);
                w.insert(0, addr);
            }
        } else {
            w.insert(0, leader.to_string());
        }
    }

    /// Update the peer list dynamically (e.g. after `RootClient::get_cluster_view()` detects a
    /// Meta-Shard replica migration).
    pub fn update_peers(&self, leader: &str, peer_addrs: &[String]) {
        let mut next = Vec::with_capacity(peer_addrs.len() + 1);
        if !leader.is_empty() {
            next.push(leader.to_string());
        }
        for p in peer_addrs {
            if !next.contains(p) {
                next.push(p.clone());
            }
        }
        if !next.is_empty() {
            *self.peers.write().unwrap() = next;
        }
    }

    /// Create a high-throughput multiplexed pipelined TCP client (`num_conns` full-duplex TCP
    /// channels shared transparently across arbitrary business threads via `Clone`!).
    pub fn with_mux_pool(leader: &str, peer_addrs: &[String], num_conns: usize) -> Self {
        let mut cli = Self::with_peers(leader, peer_addrs);
        cli.mux = Some(MuxConnPool::new(num_conns));
        cli
    }

    /// Create an ultra-high-throughput batched `sendmmsg/recvmmsg` uTCP client (`num_conns`
    /// lock-free slot-table uTCP channels with automatic TCP fallback for oversized responses!).
    pub fn with_utcp_pool(leader: &str, peer_addrs: &[String], num_conns: usize) -> Self {
        let mut cli = Self::with_peers(leader, peer_addrs);
        cli.utcp = Some(UtcpMetaPool::new(num_conns));
        cli.mux = Some(MuxConnPool::new(num_conns.min(8).max(1)));
        cli
    }

    fn send_on_target(&self, target: &str, req: &[u8]) -> Result<Vec<u8>> {
        // Use uTCP fast path for single-datagram RPCs (GetBlob, CreateBlob, CommitBlob, etc.);
        // route ListPrefix (potentially large responses) over TCP MuxConnPool.
        if let Some(ref utcp) = self.utcp {
            if req.len() <= 3800 && req.first().copied() != Some(MetaOp::ListPrefix as u8) {
                if let Ok(resp) = utcp.send(target, req) {
                    return Ok(resp);
                }
            }
        }
        if let Some(ref mux) = self.mux {
            return mux.send(target, req);
        }
        let mut guard = self.conn.lock().unwrap();
        if let Some((ref cur_addr, ref mut stream)) = *guard {
            if cur_addr == target {
                if write_frame(stream, req).is_ok() {
                    if let Ok(resp) = read_frame(stream) {
                        return Ok(resp);
                    }
                }
            }
            *guard = None;
        }
        let mut stream = TcpStream::connect(target)?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
        write_frame(&mut stream, req)?;
        let resp = read_frame(&mut stream)?;
        *guard = Some((target.to_string(), stream));
        Ok(resp)
    }

    fn call(&self, req: &[u8]) -> Result<Vec<u8>> {
        let mut candidates = self.peers.read().unwrap().clone();
        let mut last_err = XstorError::Protocol("no meta peers".into());

        for round in 0..4 {
            let mut idx = 0;
            while idx < candidates.len() {
                let target = candidates[idx].clone();
                match self.send_on_target(&target, req) {
                    Ok(resp) if !resp.is_empty() => {
                        if resp[0] == OK {
                            self.promote_leader(&target);
                            return Ok(resp[1..].to_vec());
                        }
                        let mut dec = Decoder::new(&resp[1..]);
                        let msg = dec.str().unwrap_or_else(|_| "meta error".into());
                        if let Some(leader) = msg.strip_prefix("NOT_LEADER:") {
                            if !leader.is_empty() {
                                self.promote_leader(leader);
                                if !candidates.contains(&leader.to_string()) {
                                    candidates.insert(idx + 1, leader.to_string());
                                } else if leader != target {
                                    if let Ok(r2) = self.send_on_target(leader, req) {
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
                    Ok(_) => last_err = XstorError::Protocol("empty meta response".into()),
                    Err(e) => last_err = e,
                }
                idx += 1;
            }
            // Exponential backoff across failover rounds (50ms, 100ms, 200ms)
            thread::sleep(Duration::from_millis(50u64 << round.min(2)));
        }
        Err(last_err)
    }

    /// Execute a linearizable Exactly-Once RPC wrapped in `[IDEMP_OP][client_id:8][req_seq:8][req]`.
    /// Safe to retry across timeouts, TCP resets, and Meta-Shard Leader failovers!
    fn call_idempotent(&self, client_id: u64, req_seq: u64, req: &[u8]) -> Result<Vec<u8>> {
        let wrapped = wrap_idemp_req(client_id, req_seq, req);
        self.call(&wrapped)
    }

    pub fn renew_client_lease(&self, client_id: u64, ttl_ms: u64) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::RenewClientLease as u8);
        enc.u64(client_id);
        enc.u64(ttl_ms);
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_blob(
        &self,
        bucket: &str,
        key: &str,
        replicas: u32,
        chunk_size: u64,
        client_id: u64,
        lease_ttl_ms: u64,
        storage_profile: &str,
    ) -> Result<BlobMeta> {
        self.create_blob_idempotent(
            bucket,
            key,
            replicas,
            chunk_size,
            client_id,
            0,
            lease_ttl_ms,
            storage_profile,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_blob_idempotent(
        &self,
        bucket: &str,
        key: &str,
        replicas: u32,
        chunk_size: u64,
        client_id: u64,
        req_seq: u64,
        lease_ttl_ms: u64,
        storage_profile: &str,
    ) -> Result<BlobMeta> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::CreateBlob as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u32(replicas);
        enc.u64(chunk_size);
        enc.u64(client_id);
        enc.u64(lease_ttl_ms);
        enc.str(storage_profile);
        let resp = self.call_idempotent(client_id, req_seq, &enc.into_bytes())?;
        Decoder::new(&resp).blob_meta()
    }

    pub fn allocate_stripe(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        replicas: u32,
        prev_chunk_size: u64,
        exclude_nodes: &[NodeId],
    ) -> Result<ChunkStripe> {
        self.allocate_stripe_idempotent(
            bucket,
            key,
            client_id,
            0,
            replicas,
            prev_chunk_size,
            exclude_nodes,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn allocate_stripe_idempotent(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        req_seq: u64,
        replicas: u32,
        prev_chunk_size: u64,
        exclude_nodes: &[NodeId],
    ) -> Result<ChunkStripe> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::AllocateStripe as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u64(client_id);
        enc.u32(replicas);
        enc.u64(prev_chunk_size);
        enc.u32(exclude_nodes.len() as u32);
        for &nid in exclude_nodes {
            enc.u32(nid);
        }
        let resp = self.call_idempotent(client_id, req_seq, &enc.into_bytes())?;
        Decoder::new(&resp).chunk_stripe()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn reopen_blob(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        lease_ttl_ms: u64,
        force: bool,
        prev_chunk_size: u64,
        replicas: u32,
    ) -> Result<BlobMeta> {
        self.reopen_blob_idempotent(
            bucket,
            key,
            client_id,
            0,
            lease_ttl_ms,
            force,
            prev_chunk_size,
            replicas,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn reopen_blob_idempotent(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        req_seq: u64,
        lease_ttl_ms: u64,
        force: bool,
        prev_chunk_size: u64,
        replicas: u32,
    ) -> Result<BlobMeta> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::ReopenBlob as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u64(client_id);
        enc.u64(lease_ttl_ms);
        enc.bool(force);
        enc.u64(prev_chunk_size);
        enc.u32(replicas);
        let resp = self.call_idempotent(client_id, req_seq, &enc.into_bytes())?;
        Decoder::new(&resp).blob_meta()
    }

    pub fn replace_last_stripe(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        replicas: u32,
        exclude_nodes: &[NodeId],
    ) -> Result<ChunkStripe> {
        self.replace_last_stripe_idempotent(bucket, key, client_id, 0, replicas, exclude_nodes)
    }

    pub fn replace_last_stripe_idempotent(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        req_seq: u64,
        replicas: u32,
        exclude_nodes: &[NodeId],
    ) -> Result<ChunkStripe> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::ReplaceLastStripe as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u64(client_id);
        enc.u32(replicas);
        enc.u32(exclude_nodes.len() as u32);
        for &nid in exclude_nodes {
            enc.u32(nid);
        }
        let resp = self.call_idempotent(client_id, req_seq, &enc.into_bytes())?;
        Decoder::new(&resp).chunk_stripe()
    }

    pub fn update_blob_size(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        size: u64,
        stripe_sizes: &[u64],
    ) -> Result<()> {
        self.update_blob_size_idempotent(bucket, key, client_id, 0, size, stripe_sizes)
    }

    pub fn update_blob_size_idempotent(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        req_seq: u64,
        size: u64,
        stripe_sizes: &[u64],
    ) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::UpdateBlobSize as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u64(client_id);
        enc.u64(size);
        enc.u32(stripe_sizes.len() as u32);
        for &sz in stripe_sizes {
            enc.u64(sz);
        }
        self.call_idempotent(client_id, req_seq, &enc.into_bytes())?;
        Ok(())
    }

    pub fn commit_blob(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        size: u64,
        stripe_sizes: &[u64],
    ) -> Result<()> {
        self.commit_blob_idempotent(bucket, key, client_id, 0, size, stripe_sizes)
    }

    pub fn commit_blob_idempotent(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        req_seq: u64,
        size: u64,
        stripe_sizes: &[u64],
    ) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::CommitBlob as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u64(client_id);
        enc.u64(size);
        enc.u32(stripe_sizes.len() as u32);
        for &sz in stripe_sizes {
            enc.u64(sz);
        }
        self.call_idempotent(client_id, req_seq, &enc.into_bytes())?;
        Ok(())
    }

    pub fn get_blob(&self, bucket: &str, key: &str) -> Result<BlobMeta> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::GetBlob as u8);
        enc.str(bucket);
        enc.str(key);
        let resp = self.call(&enc.into_bytes())?;
        Decoder::new(&resp).blob_meta()
    }

    pub fn list_prefix(&self, bucket: &str, prefix: &str, limit: u32) -> Result<Vec<BlobMeta>> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::ListPrefix as u8);
        enc.str(bucket);
        enc.str(prefix);
        enc.u32(limit);
        let resp = self.call(&enc.into_bytes())?;
        let mut dec = Decoder::new(&resp);
        let n = dec.u32()? as usize;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(dec.blob_meta()?);
        }
        Ok(out)
    }

    pub fn delete_blob(&self, bucket: &str, key: &str) -> Result<()> {
        self.delete_blob_idempotent(bucket, key, 0, 0)
    }

    pub fn delete_blob_idempotent(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        req_seq: u64,
    ) -> Result<()> {
        self.delete_blob_with_options(bucket, key, false, client_id, req_seq)
    }

    pub fn delete_blob_with_options(
        &self,
        bucket: &str,
        key: &str,
        skip_trash: bool,
        client_id: u64,
        req_seq: u64,
    ) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::DeleteBlob as u8);
        enc.str(bucket);
        enc.str(key);
        enc.bool(skip_trash);
        self.call_idempotent(client_id, req_seq, &enc.into_bytes())?;
        Ok(())
    }

    pub fn list_trash(
        &self,
        bucket: &str,
        prefix: &str,
        limit: u32,
    ) -> Result<Vec<TrashBlobInfo>> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::ListTrash as u8);
        enc.str(bucket);
        enc.str(prefix);
        enc.u32(limit);
        let resp = self.call(&enc.into_bytes())?;
        let mut dec = Decoder::new(&resp);
        let n = dec.u32()? as usize;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(dec.trash_blob_info()?);
        }
        Ok(out)
    }

    pub fn restore_trash_idempotent(
        &self,
        bucket: &str,
        key: &str,
        trash_id: u64,
        overwrite: bool,
        client_id: u64,
        req_seq: u64,
    ) -> Result<BlobMeta> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::RestoreTrash as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u64(trash_id);
        enc.bool(overwrite);
        let resp = self.call_idempotent(client_id, req_seq, &enc.into_bytes())?;
        Decoder::new(&resp).blob_meta()
    }

    pub fn scan_gc_tasks(&self, now_ms: u64, limit: u32) -> Result<Vec<GcTask>> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::ScanGcTasks as u8);
        enc.u64(now_ms);
        enc.u32(limit);
        let resp = self.call(&enc.into_bytes())?;
        let mut dec = Decoder::new(&resp);
        let n = dec.u32()? as usize;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(dec.gc_task()?);
        }
        Ok(out)
    }

    pub fn ack_gc_done(&self, bucket: &str, key: &str, trash_id: u64) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::AckGcDone as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u64(trash_id);
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn batch_ack_gc_done(&self, items: &[(String, String, u64)]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let mut enc = Encoder::new();
        enc.u8(MetaOp::BatchAckGcDone as u8);
        enc.u32(items.len() as u32);
        for (bucket, key, trash_id) in items {
            enc.str(bucket);
            enc.str(key);
            enc.u64(*trash_id);
        }
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn scan_expired_open_blobs(&self, now_ms: u64, limit: u32) -> Result<Vec<BlobMeta>> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::ScanExpiredOpenBlobs as u8);
        enc.u64(now_ms);
        enc.u32(limit);
        let resp = self.call(&enc.into_bytes())?;
        let mut dec = Decoder::new(&resp);
        let n = dec.u32()? as usize;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(dec.blob_meta()?);
        }
        Ok(out)
    }

    pub fn recover_expired_blob(
        &self,
        bucket: &str,
        key: &str,
        expected_version: u64,
        size: u64,
        stripe_sizes: &[u64],
    ) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::RecoverExpiredBlob as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u64(expected_version);
        enc.u64(size);
        enc.u32(stripe_sizes.len() as u32);
        for &sz in stripe_sizes {
            enc.u64(sz);
        }
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn rename_blob(
        &self,
        bucket: &str,
        src_key: &str,
        dst_key: &str,
        overwrite: bool,
    ) -> Result<()> {
        self.rename_blob_idempotent(bucket, src_key, dst_key, overwrite, 0, 0)
    }

    pub fn rename_blob_idempotent(
        &self,
        bucket: &str,
        src_key: &str,
        dst_key: &str,
        overwrite: bool,
        client_id: u64,
        req_seq: u64,
    ) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::RenameBlob as u8);
        enc.str(bucket);
        enc.str(src_key);
        enc.str(dst_key);
        enc.bool(overwrite);
        self.call_idempotent(client_id, req_seq, &enc.into_bytes())?;
        Ok(())
    }

    pub fn report_bad_chunk(
        &self,
        bucket: &str,
        key: &str,
        chunk_index: u32,
        node_id: NodeId,
        disk_id: DiskId,
    ) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::ReportBadChunk as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u32(chunk_index);
        enc.u32(node_id);
        enc.u32(disk_id);
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn scan_repair_tasks(&self, dead_disks: &[(NodeId, DiskId)]) -> Result<Vec<RepairTask>> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::ScanRepairTasks as u8);
        enc.u32(dead_disks.len() as u32);
        for &(nid, did) in dead_disks {
            enc.u32(nid);
            enc.u32(did);
        }
        let resp = self.call(&enc.into_bytes())?;
        let mut dec = Decoder::new(&resp);
        let n = dec.u32()? as usize;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(dec.repair_task()?);
        }
        Ok(out)
    }

    pub fn apply_repair_done(
        &self,
        bucket: &str,
        key: &str,
        chunk_index: u32,
        old_node_id: NodeId,
        old_disk_id: DiskId,
        new_replica: &ReplicaLoc,
    ) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::ApplyRepairDone as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u32(chunk_index);
        enc.u32(old_node_id);
        enc.u32(old_disk_id);
        enc.replica(new_replica);
        self.call(&enc.into_bytes())?;
        Ok(())
    }

    pub fn get_metrics(&self) -> Result<MetaShardMetrics> {
        let resp = self.call(&[MetaOp::GetMetrics as u8])?;
        Decoder::new(&resp).meta_metrics()
    }
}

/// Production Async Multiplexed `tokio` Meta-Shard Client (`AsyncMetaClient`):
/// - Zero OS-thread `Condvar`/`futex` overhead: thousands of lightweight `tokio` coroutines share
///   `num_conns` persistent full-duplex pipelined TCP connections (`[len:4][0xFE][req_id:8][payload]`).
/// - Writer task coalesces up to 64 concurrent requests into ONE `write_all()` syscall (1 SKB!).
/// - Reader task uses a 256 KiB `BytesMut` to drain dozens of responses per `read()` syscall and
///   wakes callers via `tokio::sync::oneshot` in pure user space!
const ASYNC_MUX_SLOTS: usize = 4096;

struct AsyncMuxChannel {
    alive: Arc<AtomicBool>,
    next_req_id: AtomicU64,
    tx: tokio::sync::mpsc::UnboundedSender<(
        u64,
        Vec<u8>,
        tokio::sync::oneshot::Sender<Result<Vec<u8>>>,
    )>,
}

impl AsyncMuxChannel {
    async fn connect(addr: &str) -> Result<Arc<Self>> {
        let stream = tokio::net::TcpStream::connect(addr).await?;
        let _ = stream.set_nodelay(true);
        // Lock-free `into_split()` (zero `BiLock` mutex contention between Reader & Writer tasks!)
        let (mut rd, mut wr) = stream.into_split();

        let alive = Arc::new(AtomicBool::new(true));
        let slots: Arc<Vec<Mutex<Option<(u64, tokio::sync::oneshot::Sender<Result<Vec<u8>>>)>>>> =
            Arc::new((0..ASYNC_MUX_SLOTS).map(|_| Mutex::new(None)).collect());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(
            u64,
            Vec<u8>,
            tokio::sync::oneshot::Sender<Result<Vec<u8>>>,
        )>();

        let w_alive = Arc::clone(&alive);
        let w_slots = Arc::clone(&slots);
        tokio::spawn(async move {
            let mut wbuf: Vec<u8> = Vec::with_capacity(64 * 1024);
            while let Some((rid, req, resp_tx)) = rx.recv().await {
                wbuf.clear();
                {
                    let mut slot = w_slots[(rid as usize) & (ASYNC_MUX_SLOTS - 1)]
                        .lock()
                        .unwrap();
                    *slot = Some((rid, resp_tx));
                }
                let frame_len = (9 + req.len()) as u32;
                wbuf.extend_from_slice(&frame_len.to_le_bytes());
                wbuf.push(MUX_OP);
                wbuf.extend_from_slice(&rid.to_le_bytes());
                wbuf.extend_from_slice(&req);
                let mut cnt = 1usize;
                while cnt < 64 {
                    match rx.try_recv() {
                        Ok((rid2, req2, resp_tx2)) => {
                            {
                                let mut slot = w_slots[(rid2 as usize) & (ASYNC_MUX_SLOTS - 1)]
                                    .lock()
                                    .unwrap();
                                *slot = Some((rid2, resp_tx2));
                            }
                            let fl = (9 + req2.len()) as u32;
                            wbuf.extend_from_slice(&fl.to_le_bytes());
                            wbuf.push(MUX_OP);
                            wbuf.extend_from_slice(&rid2.to_le_bytes());
                            wbuf.extend_from_slice(&req2);
                            cnt += 1;
                        }
                        Err(_) => break,
                    }
                }
                if wr.write_all(&wbuf).await.is_err() {
                    w_alive.store(false, Ordering::Release);
                    break;
                }
            }
            w_alive.store(false, Ordering::Release);
        });

        let r_alive = Arc::clone(&alive);
        let r_slots = Arc::clone(&slots);
        tokio::spawn(async move {
            let mut rbuf = BytesMut::with_capacity(256 * 1024);
            while r_alive.load(Ordering::Relaxed) {
                match rd.read_buf(&mut rbuf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
                loop {
                    if rbuf.len() < 4 {
                        break;
                    }
                    let frame_len = u32::from_le_bytes(rbuf[..4].try_into().unwrap()) as usize;
                    if frame_len < 9 || frame_len > 64 * 1024 * 1024 {
                        r_alive.store(false, Ordering::Release);
                        break;
                    }
                    if rbuf.len() < 4 + frame_len {
                        break;
                    }
                    if rbuf[4] != MUX_OP {
                        r_alive.store(false, Ordering::Release);
                        break;
                    }
                    let rid = u64::from_le_bytes(rbuf[5..13].try_into().unwrap());
                    let payload = rbuf[13..4 + frame_len].to_vec();
                    rbuf.advance(4 + frame_len);

                    let sender_opt = {
                        let mut slot = r_slots[(rid as usize) & (ASYNC_MUX_SLOTS - 1)]
                            .lock()
                            .unwrap();
                        if slot.as_ref().map(|(id, _)| *id) == Some(rid) {
                            slot.take().map(|(_, s)| s)
                        } else {
                            None
                        }
                    };
                    if let Some(s) = sender_opt {
                        let _ = s.send(Ok(payload));
                    }
                }
            }
            r_alive.store(false, Ordering::Release);
            for slot_lock in r_slots.iter() {
                if let Some((_, s)) = slot_lock.lock().unwrap().take() {
                    let _ = s.send(Err(XstorError::Protocol("async mux closed".into())));
                }
            }
        });

        Ok(Arc::new(Self {
            alive,
            next_req_id: AtomicU64::new(1),
            tx,
        }))
    }

    async fn call(&self, req: Vec<u8>) -> Result<Vec<u8>> {
        if !self.alive.load(Ordering::Acquire) {
            return Err(XstorError::Protocol("async mux channel closed".into()));
        }
        let rid = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
        self.tx
            .send((rid, req, resp_tx))
            .map_err(|_| XstorError::Protocol("async mux writer closed".into()))?;
        resp_rx
            .await
            .map_err(|_| XstorError::Protocol("async mux dropped".into()))?
    }
}

#[derive(Clone)]
pub struct AsyncMetaClient {
    peers: Arc<RwLock<Vec<String>>>,
    num_conns: usize,
    pool: Arc<RwLock<(String, Arc<Vec<Arc<AsyncMuxChannel>>>)>>,
    reconnect_lock: Arc<tokio::sync::Mutex<()>>,
    rr: Arc<AtomicUsize>,
}

impl AsyncMetaClient {
    pub async fn connect_pool(leader: &str, num_conns: usize) -> Result<Self> {
        Self::connect_pool_with_peers(leader, &[leader.to_string()], num_conns).await
    }

    /// Connect an async multiplexed connection pool with full multi-peer Leader Failover!
    pub async fn connect_pool_with_peers(
        leader: &str,
        peer_addrs: &[String],
        num_conns: usize,
    ) -> Result<Self> {
        let n = num_conns.max(1);
        let mut peers = Vec::with_capacity(peer_addrs.len() + 1);
        if !leader.is_empty() {
            peers.push(leader.to_string());
        }
        for p in peer_addrs {
            if !peers.contains(p) {
                peers.push(p.clone());
            }
        }
        let mut last_err = XstorError::Protocol("no meta peers".into());
        for target in &peers {
            match Self::open_channels(target, n).await {
                Ok(chans) => {
                    let active = target.clone();
                    return Ok(Self {
                        peers: Arc::new(RwLock::new(peers)),
                        num_conns: n,
                        pool: Arc::new(RwLock::new((active, Arc::new(chans)))),
                        reconnect_lock: Arc::new(tokio::sync::Mutex::new(())),
                        rr: Arc::new(AtomicUsize::new(0)),
                    });
                }
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    async fn open_channels(target: &str, n: usize) -> Result<Vec<Arc<AsyncMuxChannel>>> {
        let mut chans = Vec::with_capacity(n);
        for _ in 0..n {
            chans.push(AsyncMuxChannel::connect(target).await?);
        }
        Ok(chans)
    }

    async fn switch_leader(&self, preferred: Option<&str>) -> Result<()> {
        let _guard = self.reconnect_lock.lock().await;
        if let Some(pref) = preferred {
            if !pref.is_empty() {
                let already = {
                    let g = self.pool.read().unwrap();
                    g.0 == pref && g.1.iter().all(|c| c.alive.load(Ordering::Acquire))
                };
                if already {
                    return Ok(());
                }
                if let Ok(chans) = Self::open_channels(pref, self.num_conns).await {
                    {
                        let mut p = self.peers.write().unwrap();
                        if !p.contains(&pref.to_string()) {
                            p.insert(0, pref.to_string());
                        }
                    }
                    *self.pool.write().unwrap() = (pref.to_string(), Arc::new(chans));
                    return Ok(());
                }
            }
        }
        let candidates = self.peers.read().unwrap().clone();
        let cur = self.pool.read().unwrap().0.clone();
        for target in candidates.iter().filter(|a| *a != &cur).chain(candidates.iter()) {
            if let Ok(chans) = Self::open_channels(target, self.num_conns).await {
                *self.pool.write().unwrap() = (target.clone(), Arc::new(chans));
                return Ok(());
            }
        }
        Err(XstorError::Protocol("all async meta peers unreachable".into()))
    }

    async fn call_raw(&self, req: Vec<u8>) -> Result<Vec<u8>> {
        let mut last_err = XstorError::Protocol("async meta call failed".into());
        for attempt in 0..3 {
            let channels = Arc::clone(&self.pool.read().unwrap().1);
            // Thread-local round-robin avoids cross-core cache-line bouncing on `self.rr`!
            let idx = {
                thread_local! {
                    static TL_RR: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
                }
                let n = channels.len();
                if n == 1 {
                    0
                } else {
                    TL_RR.with(|c| {
                        let v = c.get();
                        if v == 0 {
                            let seed = self.rr.fetch_add(1, Ordering::Relaxed);
                            c.set(seed.wrapping_add(1));
                            seed % n
                        } else {
                            c.set(v.wrapping_add(1));
                            v % n
                        }
                    })
                }
            };
            match channels[idx].call(req.clone()).await {
                Ok(resp) if !resp.is_empty() => {
                    if resp[0] == OK {
                        return Ok(resp);
                    }
                    let mut dec = Decoder::new(&resp[1..]);
                    let msg = dec.str().unwrap_or_else(|_| "meta error".into());
                    if let Some(new_leader) = msg.strip_prefix("NOT_LEADER:") {
                        let _ = self.switch_leader(Some(new_leader)).await;
                        last_err = XstorError::Protocol(msg);
                        continue;
                    }
                    return Err(XstorError::Protocol(msg));
                }
                Ok(_) => {
                    last_err = XstorError::Protocol("empty meta response".into());
                    let _ = self.switch_leader(None).await;
                }
                Err(e) => {
                    last_err = e;
                    let _ = self.switch_leader(None).await;
                }
            }
            if attempt < 2 {
                tokio::time::sleep(Duration::from_millis(50u64 << attempt)).await;
            }
        }
        Err(last_err)
    }

    pub async fn renew_client_lease(&self, client_id: u64, ttl_ms: u64) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::RenewClientLease as u8);
        enc.u64(client_id);
        enc.u64(ttl_ms);
        self.call_raw(enc.into_bytes()).await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_blob(
        &self,
        bucket: &str,
        key: &str,
        replicas: u32,
        chunk_size: u64,
        client_id: u64,
        lease_ttl_ms: u64,
        storage_profile: &str,
    ) -> Result<BlobMeta> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::CreateBlob as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u32(replicas);
        enc.u64(chunk_size);
        enc.u64(client_id);
        enc.u64(lease_ttl_ms);
        enc.str(storage_profile);
        let resp = self.call_raw(enc.into_bytes()).await?;
        Decoder::new(&resp[1..]).blob_meta()
    }

    pub async fn commit_blob(
        &self,
        bucket: &str,
        key: &str,
        client_id: u64,
        size: u64,
        stripe_sizes: &[u64],
    ) -> Result<()> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::CommitBlob as u8);
        enc.str(bucket);
        enc.str(key);
        enc.u64(client_id);
        enc.u64(size);
        enc.u32(stripe_sizes.len() as u32);
        for &sz in stripe_sizes {
            enc.u64(sz);
        }
        self.call_raw(enc.into_bytes()).await?;
        Ok(())
    }

    pub async fn get_blob(&self, bucket: &str, key: &str) -> Result<BlobMeta> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::GetBlob as u8);
        enc.str(bucket);
        enc.str(key);
        let resp = self.call_raw(enc.into_bytes()).await?;
        Decoder::new(&resp[1..]).blob_meta()
    }

    pub async fn list_prefix(
        &self,
        bucket: &str,
        prefix: &str,
        limit: u32,
    ) -> Result<Vec<BlobMeta>> {
        let mut enc = Encoder::new();
        enc.u8(MetaOp::ListPrefix as u8);
        enc.str(bucket);
        enc.str(prefix);
        enc.u32(limit);
        let resp = self.call_raw(enc.into_bytes()).await?;
        let mut dec = Decoder::new(&resp[1..]);
        let n = dec.u32()? as usize;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(dec.blob_meta()?);
        }
        Ok(out)
    }
}

