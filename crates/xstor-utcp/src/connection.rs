use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use xstor_core::{Result, XstorError};

use crate::packet::{flags, UtcpHeader, DEFAULT_UTCP_MSS, UTCP_HEADER_LEN};
use crate::transport::{PacketTransport, UdpTransport};

static NEXT_CONN_ID: AtomicU32 = AtomicU32::new(1000);

/// Tuning parameters for a uTCP connection.
#[derive(Debug, Clone)]
pub struct UtcpConfig {
    /// Maximum segment payload size (8192B default for datacenter Jumbo Frame / single-packet 4KiB RPC).
    pub mss: usize,
    /// Initial congestion window (in segments).
    pub init_cwnd: u32,
    /// Maximum congestion / receive window (in segments).
    pub max_window: u32,
    /// Initial retransmission timeout (ms).
    pub initial_rto_ms: u64,
    /// Handshake / I/O operation timeout.
    pub io_timeout: Duration,
}

impl Default for UtcpConfig {
    fn default() -> Self {
        Self {
            mss: DEFAULT_UTCP_MSS,
            init_cwnd: 128,
            max_window: 1024,
            initial_rto_ms: 15,
            io_timeout: Duration::from_secs(10),
        }
    }
}

struct InFlightSeg {
    packet: Vec<u8>,
    sent_at: Instant,
    retransmits: u32,
}

/// Congestion & RTT estimator (Jacobson/Karels SRTT + AIMD cwnd).
struct CongestionState {
    cwnd: f64,
    ssthresh: f64,
    max_cwnd: f64,
    srtt_ms: f64,
    rttvar_ms: f64,
    rto_ms: u64,
    dup_acks: u32,
    last_ack: u32,
}

impl CongestionState {
    fn new(cfg: &UtcpConfig) -> Self {
        Self {
            cwnd: cfg.init_cwnd as f64,
            ssthresh: (cfg.max_window / 2) as f64,
            max_cwnd: cfg.max_window as f64,
            srtt_ms: cfg.initial_rto_ms as f64 / 2.0,
            rttvar_ms: cfg.initial_rto_ms as f64 / 4.0,
            rto_ms: cfg.initial_rto_ms,
            dup_acks: 0,
            last_ack: 0,
        }
    }

    fn on_rtt_sample(&mut self, rtt_ms: f64) {
        let diff = (self.srtt_ms - rtt_ms).abs();
        self.rttvar_ms = 0.75 * self.rttvar_ms + 0.25 * diff;
        self.srtt_ms = 0.875 * self.srtt_ms + 0.125 * rtt_ms;
        self.rto_ms = ((self.srtt_ms + 4.0 * self.rttvar_ms).ceil() as u64).clamp(5, 2000);
    }

    fn on_new_ack(&mut self, ack: u32, acked_segs: u32) {
        self.last_ack = ack;
        self.dup_acks = 0;
        if self.cwnd < self.ssthresh {
            self.cwnd = (self.cwnd + acked_segs as f64).min(self.max_cwnd);
        } else {
            self.cwnd = (self.cwnd + (acked_segs as f64) / self.cwnd).min(self.max_cwnd);
        }
    }

    fn on_loss(&mut self) {
        self.ssthresh = (self.cwnd / 2.0).max(8.0);
        self.cwnd = self.ssthresh;
    }

    #[inline]
    fn window_segs(&self) -> usize {
        (self.cwnd as usize).max(1)
    }
}

/// Ultra-low-latency Poll-Mode Userspace uTCP Stream.
///
/// Uses non-blocking socket polling (zero `setsockopt` syscalls and zero kernel jiffy sleeps
/// on the data path), sliding window + 32-bit SACK + Fast Retransmit + RTO + CRC32C.
pub struct UtcpStream {
    transport: Arc<dyn PacketTransport>,
    peer: SocketAddr,
    conn_id: u32,
    cfg: UtcpConfig,
    next_seq: u32,
    recv_next: u32,
    in_flight: BTreeMap<u32, InFlightSeg>,
    reorder_buf: BTreeMap<u32, Vec<u8>>,
    recv_queue: VecDeque<u8>,
    cc: CongestionState,
    rx_batch_bufs: Vec<Vec<u8>>,
    rx_batch_meta: Vec<(usize, SocketAddr)>,
    /// Reusable packet buffer pool (eliminates per-segment `malloc/free` on hot TX path!).
    pkt_pool: Vec<Vec<u8>>,
    closed: bool,
}

impl UtcpStream {
    /// Establish a client uTCP connection to `remote_addr` via 3-way handshake.
    pub fn connect(remote_addr: &str, cfg: UtcpConfig) -> Result<Self> {
        let peer: SocketAddr = remote_addr
            .parse()
            .map_err(|e| XstorError::InvalidArgument(format!("bad remote addr: {}", e)))?;
        let transport: Arc<dyn PacketTransport> = crate::mlx5::open_conn_transport(peer)?;

        let conn_id = NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
        let syn_hdr = UtcpHeader {
            flags: flags::SYN,
            conn_id,
            seq: 0,
            ack: 0,
            sack_mask: 0,
            window: cfg.max_window,
            payload_len: 0,
        };
        let syn_pkt = syn_hdr.encode_packet(&[]);

        let deadline = Instant::now() + cfg.io_timeout;
        let mut rx = vec![0u8; UTCP_HEADER_LEN + cfg.mss + 64];
        let mut last_send = Instant::now() - Duration::from_secs(1);

        loop {
            if Instant::now() >= deadline {
                return Err(XstorError::Timeout("uTCP SYN handshake timed out".into()));
            }
            if last_send.elapsed() >= Duration::from_millis(100) {
                transport.send_to(&syn_pkt, peer)?;
                last_send = Instant::now();
            }
            if let Some((n, from)) = transport.recv_from(&mut rx)? {
                if let Some((hdr, _)) = UtcpHeader::decode_packet(&rx[..n]) {
                    if hdr.conn_id == conn_id
                        && (hdr.flags & (flags::SYN | flags::ACK)) == (flags::SYN | flags::ACK)
                    {
                        let established_peer = from;
                        let ack_hdr = UtcpHeader {
                            flags: flags::ACK,
                            conn_id,
                            seq: 1,
                            ack: 1,
                            sack_mask: 0,
                            window: cfg.max_window,
                            payload_len: 0,
                        };
                        let ack_pkt = ack_hdr.encode_packet(&[]);
                        transport.send_to(&ack_pkt, established_peer)?;

                        return Ok(Self::new_established(
                            transport,
                            established_peer,
                            conn_id,
                            cfg,
                        ));
                    }
                }
            } else {
                std::hint::spin_loop();
                std::thread::yield_now();
            }
        }
    }

    pub(crate) fn new_established(
        transport: Arc<dyn PacketTransport>,
        peer: SocketAddr,
        conn_id: u32,
        cfg: UtcpConfig,
    ) -> Self {
        let _ = transport.set_nonblocking(true);
        let rx_cap = UTCP_HEADER_LEN + cfg.mss + 256;
        let cc = CongestionState::new(&cfg);
        Self {
            transport,
            peer,
            conn_id,
            cfg,
            next_seq: 1,
            recv_next: 1,
            in_flight: BTreeMap::new(),
            reorder_buf: BTreeMap::new(),
            recv_queue: VecDeque::with_capacity(128 * 1024),
            cc,
            rx_batch_bufs: (0..64).map(|_| vec![0u8; rx_cap]).collect(),
            rx_batch_meta: Vec::with_capacity(64),
            pkt_pool: Vec::with_capacity(64),
            closed: false,
        }
    }

    pub fn peer_addr(&self) -> SocketAddr {
        self.peer
    }

    pub fn conn_id(&self) -> u32 {
        self.conn_id
    }

    /// Reliably transmit a length-prefixed binary frame over uTCP, waiting for full ACK.
    pub fn send_frame(&mut self, payload: &[u8]) -> Result<()> {
        let len_prefix = (payload.len() as u32).to_le_bytes();
        let mut framed = Vec::with_capacity(4 + payload.len());
        framed.extend_from_slice(&len_prefix);
        framed.extend_from_slice(payload);
        self.send_all(&framed)
    }

    /// Pipelined RPC frame transmit: pushes all segments into the sliding window without
    /// waiting for the tail ACK (which is piggybacked on the peer's RPC response in `recv_frame`).
    pub fn send_frame_pipelined(&mut self, payload: &[u8]) -> Result<()> {
        let len_prefix = (payload.len() as u32).to_le_bytes();
        let mut framed = Vec::with_capacity(4 + payload.len());
        framed.extend_from_slice(&len_prefix);
        framed.extend_from_slice(payload);
        self.send_prefixed_frame_pipelined(&framed)
    }

    /// Zero-copy pipelined transmit for a buffer that ALREADY begins with its 4-byte LE length prefix.
    pub fn send_prefixed_frame_pipelined(&mut self, framed: &[u8]) -> Result<()> {
        if self.closed {
            return Err(XstorError::Protocol("uTCP stream closed".into()));
        }

        let mut offset = 0usize;
        let deadline = Instant::now() + self.cfg.io_timeout;
        let mut idle_spins: u32 = 0;

        while offset < framed.len() {
            let mut progressed = false;
            let burst_now = Instant::now();
            let sack_mask = self.compute_sack_mask();
            let avail_win = self.cc.window_segs().saturating_sub(self.in_flight.len());
            let mut batch_pkts: Vec<(u32, usize, Vec<u8>)> = Vec::with_capacity(avail_win.min(64));
            let mut tmp_off = offset;
            let mut tmp_seq = self.next_seq;
            while tmp_off < framed.len() && batch_pkts.len() < avail_win.min(64) {
                let end = (tmp_off + self.cfg.mss).min(framed.len());
                let chunk = &framed[tmp_off..end];
                let hdr = UtcpHeader {
                    flags: flags::DATA | flags::ACK,
                    conn_id: self.conn_id,
                    seq: tmp_seq,
                    ack: self.recv_next,
                    sack_mask,
                    window: self.cfg.max_window,
                    payload_len: chunk.len() as u32,
                };
                let mut pkt = self
                    .pkt_pool
                    .pop()
                    .unwrap_or_else(|| Vec::with_capacity(UTCP_HEADER_LEN + self.cfg.mss));
                hdr.encode_packet_into(chunk, &mut pkt);
                batch_pkts.push((tmp_seq, end, pkt));
                tmp_seq = tmp_seq.wrapping_add(1);
                tmp_off = end;
            }
            if !batch_pkts.is_empty() {
                let tx_refs: Vec<(&[u8], SocketAddr)> = batch_pkts
                    .iter()
                    .map(|(_, _, p)| (p.as_slice(), self.peer))
                    .collect();
                let sent = self.transport.send_batch(&tx_refs)?;
                for (idx, (seq, end, pkt)) in batch_pkts.into_iter().enumerate() {
                    if idx < sent {
                        self.in_flight.insert(
                            seq,
                            InFlightSeg {
                                packet: pkt,
                                sent_at: burst_now,
                                retransmits: 0,
                            },
                        );
                        self.next_seq = seq.wrapping_add(1);
                        offset = end;
                        progressed = true;
                    } else if self.pkt_pool.len() < 256 {
                        self.pkt_pool.push(pkt);
                    }
                }
            }
            if offset < framed.len() {
                if self.poll_nonblocking()? > 0 {
                    progressed = true;
                }
                if progressed {
                    idle_spins = 0;
                } else {
                    // Throttle clock_gettime + RTO scans to once per 64 empty spins (eliminates ~13% CPU!)
                    if idle_spins > 0 && (idle_spins & 63) == 0 {
                        if !self.in_flight.is_empty() {
                            self.retransmit_expired()?;
                        }
                        if Instant::now() >= deadline {
                            return Err(XstorError::Timeout(
                                "uTCP send_frame_pipelined timed out".into(),
                            ));
                        }
                    }
                    self.wait_io(&mut idle_spins, true);
                }
            }
        }
        Ok(())
    }

    /// Reliably receive a length-prefixed binary frame over uTCP.
    pub fn recv_frame(&mut self) -> Result<Vec<u8>> {
        let mut len_buf = [0u8; 4];
        self.recv_exact(&mut len_buf)?;
        let len = u32::from_le_bytes(len_buf) as usize;
        if len > 128 * 1024 * 1024 {
            return Err(XstorError::Protocol(format!("frame too large: {}", len)));
        }
        let mut payload = vec![0u8; len];
        self.recv_exact(&mut payload)?;
        Ok(payload)
    }

    /// Reliably send all bytes in `data` using non-blocking poll-mode sliding window + SACK + RTO.
    pub fn send_all(&mut self, data: &[u8]) -> Result<()> {
        if self.closed {
            return Err(XstorError::Protocol("uTCP stream closed".into()));
        }
        let mut offset = 0usize;
        let deadline = Instant::now() + self.cfg.io_timeout;
        let mut idle_spins: u32 = 0;

        while offset < data.len() || !self.in_flight.is_empty() {
            let mut progressed = false;

            // 1. Fill congestion window with new DATA segments.
            while offset < data.len() && self.in_flight.len() < self.cc.window_segs() {
                let end = (offset + self.cfg.mss).min(data.len());
                let chunk = &data[offset..end];
                let seq = self.next_seq;
                self.next_seq = self.next_seq.wrapping_add(1);

                let hdr = UtcpHeader {
                    flags: flags::DATA | flags::ACK,
                    conn_id: self.conn_id,
                    seq,
                    ack: self.recv_next,
                    sack_mask: self.compute_sack_mask(),
                    window: self.cfg.max_window,
                    payload_len: chunk.len() as u32,
                };
                let pkt = hdr.encode_packet(chunk);
                match self.transport.send_to(&pkt, self.peer) {
                    Ok(_) => {
                        self.in_flight.insert(
                            seq,
                            InFlightSeg {
                                packet: pkt,
                                sent_at: Instant::now(),
                                retransmits: 0,
                            },
                        );
                        offset = end;
                        progressed = true;
                    }
                    Err(XstorError::Io(ref e))
                        if e.kind() == std::io::ErrorKind::WouldBlock =>
                    {
                        self.next_seq = self.next_seq.wrapping_sub(1);
                        break;
                    }
                    Err(e) => return Err(e),
                }
            }

            // 2. Non-blocking drain of incoming ACKs / SACKs / piggybacked DATA.
            if self.poll_nonblocking()? > 0 {
                progressed = true;
            }

            // 3. Check RTO retransmissions if still waiting.
            if !self.in_flight.is_empty() {
                self.retransmit_expired()?;
            }

            if progressed {
                idle_spins = 0;
            } else {
                if Instant::now() >= deadline {
                    return Err(XstorError::Timeout("uTCP send_all timed out".into()));
                }
                self.wait_io(&mut idle_spins, true);
            }
        }

        Ok(())
    }

    /// Reliably read exactly `out.len()` bytes from the uTCP byte stream.
    pub fn recv_exact(&mut self, out: &mut [u8]) -> Result<()> {
        let deadline = Instant::now() + self.cfg.io_timeout;
        let mut filled = 0usize;
        let mut idle_spins: u32 = 0;

        while filled < out.len() {
            if !self.recv_queue.is_empty() {
                let need = out.len() - filled;
                let take = need.min(self.recv_queue.len());
                let (s1, s2) = self.recv_queue.as_slices();
                let n1 = take.min(s1.len());
                out[filled..filled + n1].copy_from_slice(&s1[..n1]);
                let n2 = take - n1;
                if n2 > 0 {
                    out[filled + n1..filled + take].copy_from_slice(&s2[..n2]);
                }
                self.recv_queue.drain(..take);
                filled += take;
            }
            if filled == out.len() {
                break;
            }
            if self.closed {
                return Err(XstorError::Protocol("peer closed uTCP stream (EOF)".into()));
            }
            if self.poll_nonblocking()? > 0 {
                idle_spins = 0;
            } else {
                let has_inflight = !self.in_flight.is_empty();
                // Check clock_gettime & RTO only every 64 spins (cuts __vdso_clock_gettime by 64×!)
                if idle_spins > 0 && (idle_spins & 63) == 0 {
                    if has_inflight {
                        self.retransmit_expired()?;
                    }
                    if Instant::now() >= deadline {
                        return Err(XstorError::Timeout("uTCP recv_exact timed out".into()));
                    }
                }
                self.wait_io(&mut idle_spins, has_inflight);
            }
        }

        Ok(())
    }

    #[inline]
    fn wait_io(&self, idle_spins: &mut u32, has_inflight: bool) {
        *idle_spins = idle_spins.saturating_add(1);
        if *idle_spins < 64 {
            std::hint::spin_loop();
        } else {
            let wait = if has_inflight {
                Duration::from_millis(2)
            } else {
                Duration::from_millis(10)
            };
            self.transport.wait_readable(wait);
        }
    }

    /// Gracefully close the uTCP connection with a FIN packet.
    pub fn close(&mut self) -> Result<()> {
        if !self.closed {
            self.closed = true;
            let fin_hdr = UtcpHeader {
                flags: flags::FIN | flags::ACK,
                conn_id: self.conn_id,
                seq: self.next_seq,
                ack: self.recv_next,
                sack_mask: 0,
                window: self.cfg.max_window,
                payload_len: 0,
            };
            let pkt = fin_hdr.encode_packet(&[]);
            let _ = self.transport.send_to(&pkt, self.peer);
        }
        Ok(())
    }

    fn compute_sack_mask(&self) -> u32 {
        let mut mask = 0u32;
        for bit in 0..32u32 {
            let seq = self.recv_next.wrapping_add(1 + bit);
            if self.reorder_buf.contains_key(&seq) {
                mask |= 1u32 << bit;
            }
        }
        mask
    }

    fn send_ack(&self) -> Result<()> {
        let sack = self.compute_sack_mask();
        let f = if sack != 0 {
            flags::ACK | flags::SACK
        } else {
            flags::ACK
        };
        let hdr = UtcpHeader {
            flags: f,
            conn_id: self.conn_id,
            seq: self.next_seq,
            ack: self.recv_next,
            sack_mask: sack,
            window: self.cfg.max_window,
            payload_len: 0,
        };
        let pkt = hdr.encode_packet(&[]);
        self.transport.send_to(&pkt, self.peer)?;
        Ok(())
    }

    /// Non-blocking burst drain of up to 128 incoming packets via `recvmmsg` / PMD burst!
    fn poll_nonblocking(&mut self) -> Result<usize> {
        let mut count = 0usize;
        let mut need_ack = false;

        for _ in 0..2 {
            let got = self
                .transport
                .recv_batch(&mut self.rx_batch_bufs, &mut self.rx_batch_meta)?;
            if got == 0 {
                break;
            }
            for i in 0..got {
                let n = self.rx_batch_meta[i].0;
                let pkt = &self.rx_batch_bufs[i][..n];
                let Some((hdr, _)) = UtcpHeader::decode_packet(pkt) else {
                    continue;
                };
                if hdr.conn_id != self.conn_id {
                    continue;
                }
                count += 1;

                if (hdr.flags & flags::ACK) != 0 {
                    self.process_ack(hdr.ack, hdr.sack_mask)?;
                }

                if (hdr.flags & flags::DATA) != 0 {
                    let payload = &self.rx_batch_bufs[i]
                        [UTCP_HEADER_LEN..UTCP_HEADER_LEN + hdr.payload_len as usize];
                    need_ack = true;
                    if hdr.seq == self.recv_next {
                        self.recv_queue.extend(payload);
                        self.recv_next = self.recv_next.wrapping_add(1);
                        while let Some(seg) = self.reorder_buf.remove(&self.recv_next) {
                            self.recv_queue.extend(seg);
                            self.recv_next = self.recv_next.wrapping_add(1);
                        }
                    } else if hdr.seq > self.recv_next {
                        self.reorder_buf
                            .entry(hdr.seq)
                            .or_insert_with(|| payload.to_vec());
                    }
                }

                if (hdr.flags & (flags::FIN | flags::RST)) != 0 {
                    self.closed = true;
                    let _ = self.send_ack();
                    break;
                }
            }
            if self.closed || got < self.rx_batch_bufs.len() {
                break;
            }
        }

        if need_ack {
            self.send_ack()?;
        }
        Ok(count)
    }

    fn process_ack(&mut self, ack: u32, sack_mask: u32) -> Result<()> {
        let mut acked = 0u32;
        let mut sample_rtt: Option<f64> = None;

        let to_remove: Vec<u32> = self
            .in_flight
            .keys()
            .copied()
            .take_while(|&s| s < ack)
            .collect();
        for seq in to_remove {
            if let Some(seg) = self.in_flight.remove(&seq) {
                if seg.retransmits == 0 {
                    sample_rtt = Some(seg.sent_at.elapsed().as_secs_f64() * 1000.0);
                }
                if self.pkt_pool.len() < 256 {
                    self.pkt_pool.push(seg.packet);
                }
                acked += 1;
            }
        }

        if sack_mask != 0 {
            for bit in 0..32u32 {
                if (sack_mask & (1u32 << bit)) != 0 {
                    let s = ack.wrapping_add(1 + bit);
                    if let Some(seg) = self.in_flight.remove(&s) {
                        if self.pkt_pool.len() < 256 {
                            self.pkt_pool.push(seg.packet);
                        }
                        acked += 1;
                    }
                }
            }
        }

        if let Some(rtt) = sample_rtt {
            self.cc.on_rtt_sample(rtt);
        }

        if acked > 0 {
            self.cc.on_new_ack(ack, acked);
        } else if !self.in_flight.is_empty() && ack == self.cc.last_ack {
            self.cc.dup_acks += 1;
            if self.cc.dup_acks == 3 {
                self.cc.on_loss();
                if let Some(seg) = self.in_flight.get_mut(&ack) {
                    self.transport.send_to(&seg.packet, self.peer)?;
                    seg.sent_at = Instant::now();
                    seg.retransmits += 1;
                }
            }
        }
        Ok(())
    }

    fn retransmit_expired(&mut self) -> Result<()> {
        let rto = Duration::from_millis(self.cc.rto_ms);
        let now = Instant::now();
        let mut had_timeout = false;

        for seg in self.in_flight.values_mut() {
            if now.duration_since(seg.sent_at) >= rto {
                self.transport.send_to(&seg.packet, self.peer)?;
                seg.sent_at = now;
                seg.retransmits += 1;
                had_timeout = true;
            }
        }
        if had_timeout {
            self.cc.on_loss();
        }
        Ok(())
    }
}

impl Drop for UtcpStream {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// uTCP Server Listener: accepts incoming SYN handshakes and spawns per-connection
/// dedicated UDP/uTCP (or `mlx5` bifurcated) sockets for full multi-core parallelism
/// without head-of-line blocking.
pub struct UtcpListener {
    transport: UdpTransport,
    cfg: UtcpConfig,
    recent_syns: std::sync::Mutex<std::collections::HashMap<(SocketAddr, u32), Instant>>,
}

impl UtcpListener {
    pub fn bind(addr: &str, cfg: UtcpConfig) -> Result<Self> {
        let transport = UdpTransport::bind(addr)?;
        transport.set_read_timeout(Some(Duration::from_millis(50)))?;
        Ok(Self {
            transport,
            cfg,
            recent_syns: std::sync::Mutex::new(std::collections::HashMap::new()),
        })
    }

    pub fn local_addr(&self) -> Result<SocketAddr> {
        self.transport.local_addr()
    }

    pub fn accept(&self) -> Result<UtcpStream> {
        loop {
            if let Some(stream) = self.try_accept()? {
                return Ok(stream);
            }
        }
    }

    /// Receive a deduplicated `(client_addr, conn_id)` SYN request without blocking on
    /// per-connection transport/QP creation (so `UtcpStorageServer` can create `mlx5` QPs in parallel!).
    pub fn try_recv_syn(&self) -> Result<Option<(SocketAddr, u32)>> {
        let mut buf = vec![0u8; UTCP_HEADER_LEN + 256];
        let Some((n, client_addr)) = self.transport.recv_from(&mut buf)? else {
            return Ok(None);
        };
        let Some((hdr, _)) = UtcpHeader::decode_packet(&buf[..n]) else {
            return Ok(None);
        };
        if (hdr.flags & flags::SYN) == 0 {
            return Ok(None);
        }
        let now = Instant::now();
        let mut seen = self.recent_syns.lock().unwrap();
        if seen.len() > 4096 {
            seen.retain(|_, t| now.duration_since(*t) < Duration::from_secs(10));
        }
        if let Some(prev) = seen.get(&(client_addr, hdr.conn_id)) {
            if now.duration_since(*prev) < Duration::from_secs(10) {
                return Ok(None); // Duplicate retransmitted SYN — ignore!
            }
        }
        seen.insert((client_addr, hdr.conn_id), now);
        Ok(Some((client_addr, hdr.conn_id)))
    }

    /// Complete the server-side handshake for a received `(client_addr, conn_id)` on a dedicated
    /// per-connection transport (UDP or `mlx5` bifurcated QP). Safe to run in parallel across threads!
    pub fn complete_accept(&self, client_addr: SocketAddr, conn_id: u32) -> Result<UtcpStream> {
        let conn_transport: Arc<dyn PacketTransport> =
            crate::mlx5::open_conn_transport(client_addr)?;

        let syn_ack = UtcpHeader {
            flags: flags::SYN | flags::ACK,
            conn_id,
            seq: 0,
            ack: 1,
            sack_mask: 0,
            window: self.cfg.max_window,
            payload_len: 0,
        }
        .encode_packet(&[]);
        conn_transport.send_to(&syn_ack, client_addr)?;

        let mut stream = UtcpStream::new_established(
            conn_transport,
            client_addr,
            conn_id,
            self.cfg.clone(),
        );
        let _ = stream.poll_nonblocking();
        Ok(stream)
    }

    /// Wait up to 50ms for a new uTCP client handshake; returns `Ok(None)` on timeout.
    pub fn try_accept(&self) -> Result<Option<UtcpStream>> {
        let Some((client_addr, conn_id)) = self.try_recv_syn()? else {
            return Ok(None);
        };
        Ok(Some(self.complete_accept(client_addr, conn_id)?))
    }
}
