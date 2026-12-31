//! Mellanox `mlx5` Bifurcated Driver (`libibverbs` Raw Packet QP + Hardware Flow Steering)
//! transport for `xstor-utcp`.
//!
//! - **Zero NIC unbinding**: `eth0`/`bond0` stays in Linux kernel for SSH/management traffic.
//! - **Zero eBPF**: uses ConnectX-5/6 hardware `IBV_FLOW_SPEC_ETH + IPV6 + UDP` flow steering
//!   to DMA matching uTCP packets directly into user-space `IBV_QPT_RAW_PACKET` rings.
//! - **Zero syscalls on hot path**: `send_batch` chains WRs into 1 `ibv_post_send` doorbell;
//!   `recv_batch` polls `ibv_poll_cq` in user space and refills RX ring in 1 `ibv_post_recv`.
//! - **100% wire-compatible** with standard Ethernet + IPv6 + UDP (`UdpTransport`).

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr, SocketAddr, SocketAddrV6, UdpSocket};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;

use xstor_core::{Result, XstorError};

use crate::transport::PacketTransport;

const ETH_HDR_LEN: usize = 14;
const IPV6_HDR_LEN: usize = 40;
const UDP_HDR_LEN: usize = 8;
const TOTAL_HDR_LEN: usize = ETH_HDR_LEN + IPV6_HDR_LEN + UDP_HDR_LEN; // 62 bytes
const MAX_FRAME_LEN: usize = 2048;
const MAX_BATCH: usize = 64;

/// Check whether `XSTOR_UTCP_TRANSPORT=mlx5` is enabled in the environment.
#[inline]
pub fn mlx5_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var("XSTOR_UTCP_TRANSPORT")
            .map(|v| v.eq_ignore_ascii_case("mlx5") || v.eq_ignore_ascii_case("bifurcated"))
            .unwrap_or(false)
    })
}

#[derive(Clone, Copy, Debug)]
struct RouteInfo {
    local_ip: Ipv6Addr,
    local_mac: [u8; 6],
    next_hop_mac: [u8; 6],
}

static ROUTE_CACHE: OnceLock<RwLock<HashMap<Ipv6Addr, Option<RouteInfo>>>> = OnceLock::new();

fn route_cache() -> &'static RwLock<HashMap<Ipv6Addr, Option<RouteInfo>>> {
    ROUTE_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

fn parse_mac(s: &str) -> Option<[u8; 6]> {
    let mut out = [0u8; 6];
    let parts: Vec<&str> = s.trim().split(':').collect();
    if parts.len() != 6 {
        return None;
    }
    for (i, p) in parts.iter().enumerate() {
        out[i] = u8::from_str_radix(p, 16).ok()?;
    }
    Some(out)
}

fn resolve_route_ipv6(peer_ip: Ipv6Addr) -> Result<RouteInfo> {
    if let Some(cached) = route_cache().read().unwrap().get(&peer_ip).copied() {
        return cached.ok_or_else(|| XstorError::Protocol("local loopback route".into()));
    }

    let out = std::process::Command::new("ip")
        .args(["-6", "route", "get", &peer_ip.to_string()])
        .output()
        .map_err(|e| XstorError::Protocol(format!("ip -6 route get failed: {}", e)))?;
    let text = String::from_utf8_lossy(&out.stdout);
    let tokens: Vec<&str> = text.split_whitespace().collect();

    let mut via_ip: Option<String> = None;
    let mut dev_name: Option<String> = None;
    let mut src_ip: Option<Ipv6Addr> = None;
    for w in tokens.windows(2) {
        match w[0] {
            "via" => via_ip = Some(w[1].to_string()),
            "dev" => dev_name = Some(w[1].to_string()),
            "src" => src_ip = w[1].parse().ok(),
            _ => {}
        }
    }
    let dev = dev_name.ok_or_else(|| XstorError::Protocol(format!("no dev in route: {}", text)))?;
    if dev == "lo" {
        route_cache().write().unwrap().insert(peer_ip, None);
        return Err(XstorError::Protocol("local loopback route".into()));
    }
    let local_ip =
        src_ip.ok_or_else(|| XstorError::Protocol(format!("no src in route: {}", text)))?;

    let mac_str = std::fs::read_to_string(format!("/sys/class/net/{}/address", dev))
        .map_err(|e| XstorError::Protocol(format!("read local MAC for {}: {}", dev, e)))?;
    let local_mac = parse_mac(&mac_str)
        .ok_or_else(|| XstorError::Protocol(format!("bad local MAC: {}", mac_str)))?;

    let target_neigh = via_ip.unwrap_or_else(|| peer_ip.to_string());
    let mut next_hop_mac: Option<[u8; 6]> = None;

    for attempt in 0..2 {
        let nout = std::process::Command::new("ip")
            .args(["-6", "neigh", "show", "dev", &dev])
            .output()
            .map_err(|e| XstorError::Protocol(format!("ip -6 neigh failed: {}", e)))?;
        let ntext = String::from_utf8_lossy(&nout.stdout);
        for line in ntext.lines() {
            let cols: Vec<&str> = line.split_whitespace().collect();
            if cols.first().copied() == Some(target_neigh.as_str()) {
                if let Some(pos) = cols.iter().position(|&c| c == "lladdr") {
                    if let Some(m) = cols.get(pos + 1).and_then(|s| parse_mac(s)) {
                        next_hop_mac = Some(m);
                        break;
                    }
                }
            }
        }
        if next_hop_mac.is_some() {
            break;
        }
        if attempt == 0 {
            // Trigger NDP resolution with a single ephemeral UDP probe
            if let Ok(s) = UdpSocket::bind("[::]:0") {
                let _ = s.send_to(b"", SocketAddr::V6(SocketAddrV6::new(peer_ip, 9, 0, 0)));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    let next_hop_mac = next_hop_mac.ok_or_else(|| {
        XstorError::Protocol(format!(
            "no NDP lladdr for next-hop {} on {}",
            target_neigh, dev
        ))
    })?;

    let info = RouteInfo {
        local_ip,
        local_mac,
        next_hop_mac,
    };
    route_cache().write().unwrap().insert(peer_ip, Some(info));
    Ok(info)
}

/// Fast RFC 2460 IPv6 + UDP checksum (mandatory for IPv6 UDP).
#[inline]
fn ipv6_udp_checksum(
    src_ip: &[u8; 16],
    dst_ip: &[u8; 16],
    src_port: u16,
    dst_port: u16,
    payload: &[u8],
) -> u16 {
    let udp_len = (UDP_HDR_LEN + payload.len()) as u32;
    let mut sum: u64 = 0;

    // Pseudo-header: src_ip (16B) + dst_ip (16B) + udp_len (4B) + next_hdr=17
    for chunk in src_ip.chunks_exact(2) {
        sum += u16::from_be_bytes([chunk[0], chunk[1]]) as u64;
    }
    for chunk in dst_ip.chunks_exact(2) {
        sum += u16::from_be_bytes([chunk[0], chunk[1]]) as u64;
    }
    sum += (udp_len >> 16) as u64;
    sum += (udp_len & 0xFFFF) as u64;
    sum += 17u64; // IPPROTO_UDP

    // UDP header (checksum field = 0)
    sum += src_port as u64;
    sum += dst_port as u64;
    sum += (udp_len & 0xFFFF) as u64;

    // Payload (16-bit big-endian words)
    let mut i = 0;
    let len = payload.len();
    while i + 1 < len {
        sum += u16::from_be_bytes([payload[i], payload[i + 1]]) as u64;
        i += 2;
    }
    if i < len {
        sum += (payload[i] as u64) << 8;
    }

    while (sum >> 16) != 0 {
        sum = (sum & 0xFFFF) + (sum >> 16);
    }
    let csum = !(sum as u16);
    if csum == 0 {
        0xFFFF
    } else {
        csum
    }
}

#[cfg(has_mlx5_ibverbs)]
mod ffi {
    use std::ffi::c_void;

    extern "C" {
        pub fn mlx5_dev_open() -> *mut c_void;
        pub fn mlx5_dev_close(dev: *mut c_void);
        pub fn mlx5_qp_create(
            dev: *mut c_void,
            dst_ip6: *const u8,
            dst_port_host: u16,
        ) -> *mut c_void;
        pub fn mlx5_qp_destroy(qp: *mut c_void);
        pub fn mlx5_qp_send_batch(
            qp: *mut c_void,
            frames: *const *const u8,
            lens: *const u32,
            count: u32,
        ) -> i32;
        pub fn mlx5_qp_recv_batch(
            qp: *mut c_void,
            out_bufs: *const *mut u8,
            out_caps: *const u32,
            out_lens: *mut u32,
            max_count: u32,
        ) -> i32;
        pub fn mlx5_qp_wait_rx(qp: *mut c_void, timeout_ms: i32);
    }
}

#[cfg(has_mlx5_ibverbs)]
struct Mlx5Device(*mut std::ffi::c_void);
#[cfg(has_mlx5_ibverbs)]
unsafe impl Send for Mlx5Device {}
#[cfg(has_mlx5_ibverbs)]
unsafe impl Sync for Mlx5Device {}

#[cfg(has_mlx5_ibverbs)]
impl Drop for Mlx5Device {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { ffi::mlx5_dev_close(self.0) };
        }
    }
}

#[cfg(has_mlx5_ibverbs)]
fn global_mlx5_dev() -> Result<Arc<Mlx5Device>> {
    static DEV: OnceLock<Option<Arc<Mlx5Device>>> = OnceLock::new();
    let opt = DEV.get_or_init(|| {
        let ptr = unsafe { ffi::mlx5_dev_open() };
        if ptr.is_null() {
            None
        } else {
            Some(Arc::new(Mlx5Device(ptr)))
        }
    });
    opt.clone()
        .ok_or_else(|| XstorError::Protocol("mlx5_dev_open failed (no mlx5 HCA)".into()))
}

#[cfg(has_mlx5_ibverbs)]
struct RawQp(*mut std::ffi::c_void);
#[cfg(has_mlx5_ibverbs)]
unsafe impl Send for RawQp {}

#[cfg(has_mlx5_ibverbs)]
impl Drop for RawQp {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { ffi::mlx5_qp_destroy(self.0) };
        }
    }
}

#[cfg(has_mlx5_ibverbs)]
struct Mlx5Scratch {
    tx_frames: Vec<[u8; MAX_FRAME_LEN]>,
    rx_frames: Vec<[u8; MAX_FRAME_LEN]>,
}

#[cfg(has_mlx5_ibverbs)]
impl Mlx5Scratch {
    fn new() -> Self {
        Self {
            tx_frames: vec![[0u8; MAX_FRAME_LEN]; MAX_BATCH],
            rx_frames: vec![[0u8; MAX_FRAME_LEN]; MAX_BATCH],
        }
    }
}

/// Production Mellanox `mlx5` Bifurcated Driver `PacketTransport`:
/// Each uTCP connection owns an isolated `IBV_QPT_RAW_PACKET` QP + hardware Flow Steering rule
/// for `(local_ip, local_port)`, sharing the process-wide `ibv_pd`.
#[cfg(has_mlx5_ibverbs)]
pub struct Mlx5BifurcatedTransport {
    _dev: Arc<Mlx5Device>,
    /// Holds the ephemeral UDP port reserved in the kernel so no other process reuses it
    /// and kernel never emits ICMPv6 Port Unreachable.
    _port_guard: UdpSocket,
    local_addr: SocketAddr,
    route: RouteInfo,
    qp: Mutex<(RawQp, Mlx5Scratch)>,
}

#[cfg(has_mlx5_ibverbs)]
impl Mlx5BifurcatedTransport {
    /// Open a bifurcated `mlx5` Raw Packet QP for communicating with `peer` (non-loopback IPv6).
    pub fn bind_for_peer(peer: SocketAddr) -> Result<Self> {
        let peer_ip = match peer.ip() {
            IpAddr::V6(v6) if !v6.is_loopback() => v6,
            _ => {
                return Err(XstorError::Protocol(
                    "mlx5 bifurcated transport requires non-loopback IPv6 peer".into(),
                ))
            }
        };
        let route = resolve_route_ipv6(peer_ip)?;
        let dev = global_mlx5_dev()?;

        // Reserve an ephemeral UDP port on local_ip
        let guard = UdpSocket::bind(SocketAddr::V6(SocketAddrV6::new(route.local_ip, 0, 0, 0)))?;
        let local_addr = guard.local_addr()?;
        let local_port = local_addr.port();

        let ip_bytes = route.local_ip.octets();
        let qp_ptr = unsafe { ffi::mlx5_qp_create(dev.0, ip_bytes.as_ptr(), local_port) };
        if qp_ptr.is_null() {
            return Err(XstorError::Protocol(format!(
                "mlx5_qp_create failed for [{}]:{}",
                route.local_ip, local_port
            )));
        }

        Ok(Self {
            _dev: dev,
            _port_guard: guard,
            local_addr,
            route,
            qp: Mutex::new((RawQp(qp_ptr), Mlx5Scratch::new())),
        })
    }

    #[inline]
    fn encode_frame(&self, dst: &mut [u8; MAX_FRAME_LEN], payload: &[u8], target: SocketAddr) -> usize {
        let dst_ip = match target.ip() {
            IpAddr::V6(v6) => v6.octets(),
            IpAddr::V4(_) => [0u8; 16],
        };
        let src_ip = self.route.local_ip.octets();
        let src_port = self.local_addr.port();
        let dst_port = target.port();
        let udp_len = (UDP_HDR_LEN + payload.len()) as u16;

        // 1. Ethernet header (14B)
        dst[0..6].copy_from_slice(&self.route.next_hop_mac);
        dst[6..12].copy_from_slice(&self.route.local_mac);
        dst[12] = 0x86;
        dst[13] = 0xDD;

        // 2. IPv6 header (40B)
        dst[14] = 0x60;
        dst[15] = 0x00;
        dst[16] = 0x00;
        dst[17] = 0x00;
        dst[18..20].copy_from_slice(&udp_len.to_be_bytes());
        dst[20] = 17; // IPPROTO_UDP
        dst[21] = 64; // Hop Limit
        dst[22..38].copy_from_slice(&src_ip);
        dst[38..54].copy_from_slice(&dst_ip);

        // 3. UDP header (8B)
        dst[54..56].copy_from_slice(&src_port.to_be_bytes());
        dst[56..58].copy_from_slice(&dst_port.to_be_bytes());
        dst[58..60].copy_from_slice(&udp_len.to_be_bytes());
        let csum = ipv6_udp_checksum(&src_ip, &dst_ip, src_port, dst_port, payload);
        dst[60..62].copy_from_slice(&csum.to_be_bytes());

        // 4. uTCP payload
        let total = TOTAL_HDR_LEN + payload.len();
        dst[TOTAL_HDR_LEN..total].copy_from_slice(payload);
        total
    }

    #[inline]
    fn decode_frame(frame: &[u8], out_buf: &mut [u8]) -> Option<(usize, SocketAddr)> {
        if frame.len() < TOTAL_HDR_LEN {
            return None;
        }
        // Check EtherType == IPv6 (0x86DD) and Next Header == UDP (17)
        if frame[12] != 0x86 || frame[13] != 0xDD || frame[20] != 17 {
            return None;
        }
        let mut src_ip = [0u8; 16];
        src_ip.copy_from_slice(&frame[22..38]);
        let src_port = u16::from_be_bytes([frame[54], frame[55]]);
        let udp_len = u16::from_be_bytes([frame[58], frame[59]]) as usize;
        if udp_len < UDP_HDR_LEN {
            return None;
        }
        let payload_len = (udp_len - UDP_HDR_LEN).min(frame.len() - TOTAL_HDR_LEN);
        if payload_len > out_buf.len() {
            return None;
        }
        out_buf[..payload_len].copy_from_slice(&frame[TOTAL_HDR_LEN..TOTAL_HDR_LEN + payload_len]);
        let peer = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::from(src_ip), src_port, 0, 0));
        Some((payload_len, peer))
    }
}

#[cfg(has_mlx5_ibverbs)]
impl PacketTransport for Mlx5BifurcatedTransport {
    fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.local_addr)
    }

    #[inline]
    fn send_to(&self, buf: &[u8], target: SocketAddr) -> Result<usize> {
        let sent = self.send_batch(&[(buf, target)])?;
        if sent == 0 {
            return Err(XstorError::Io(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "mlx5 tx ring full",
            )));
        }
        Ok(buf.len())
    }

    #[inline]
    fn recv_from(&self, buf: &mut [u8]) -> Result<Option<(usize, SocketAddr)>> {
        let mut guard = self.qp.lock().unwrap();
        let (ref qp, ref mut scratch) = *guard;
        let mut ptr = scratch.rx_frames[0].as_mut_ptr();
        let cap = MAX_FRAME_LEN as u32;
        let mut len = 0u32;
        let n = unsafe { ffi::mlx5_qp_recv_batch(qp.0, &mut ptr, &cap, &mut len, 1) };
        if n <= 0 {
            return Ok(None);
        }
        Ok(Self::decode_frame(&scratch.rx_frames[0][..len as usize], buf))
    }

    #[inline]
    fn send_batch(&self, pkts: &[(&[u8], SocketAddr)]) -> Result<usize> {
        if pkts.is_empty() {
            return Ok(0);
        }
        let n = pkts.len().min(MAX_BATCH);
        let mut guard = self.qp.lock().unwrap();
        let (ref qp, ref mut scratch) = *guard;
        let mut ptrs = [std::ptr::null::<u8>(); MAX_BATCH];
        let mut lens = [0u32; MAX_BATCH];
        for i in 0..n {
            let flen = self.encode_frame(&mut scratch.tx_frames[i], pkts[i].0, pkts[i].1);
            ptrs[i] = scratch.tx_frames[i].as_ptr();
            lens[i] = flen as u32;
        }
        let rc = unsafe { ffi::mlx5_qp_send_batch(qp.0, ptrs.as_ptr(), lens.as_ptr(), n as u32) };
        if rc < 0 {
            return Err(XstorError::Protocol("mlx5_qp_send_batch failed".into()));
        }
        Ok(rc as usize)
    }

    #[inline]
    fn recv_batch(&self, bufs: &mut [Vec<u8>], out: &mut Vec<(usize, SocketAddr)>) -> Result<usize> {
        out.clear();
        if bufs.is_empty() {
            return Ok(0);
        }
        let n = bufs.len().min(MAX_BATCH);
        let mut guard = self.qp.lock().unwrap();
        let (ref qp, ref mut scratch) = *guard;
        let mut ptrs = [std::ptr::null_mut::<u8>(); MAX_BATCH];
        let caps = [MAX_FRAME_LEN as u32; MAX_BATCH];
        let mut lens = [0u32; MAX_BATCH];
        for i in 0..n {
            ptrs[i] = scratch.rx_frames[i].as_mut_ptr();
        }
        let rc = unsafe {
            ffi::mlx5_qp_recv_batch(
                qp.0,
                ptrs.as_ptr(),
                caps.as_ptr(),
                lens.as_mut_ptr(),
                n as u32,
            )
        };
        if rc <= 0 {
            return Ok(0);
        }
        let mut idx = 0usize;
        for i in 0..(rc as usize) {
            if let Some(parsed) =
                Self::decode_frame(&scratch.rx_frames[i][..lens[i] as usize], &mut bufs[idx])
            {
                out.push(parsed);
                idx += 1;
            }
        }
        Ok(out.len())
    }

    fn set_read_timeout(&self, _dur: Option<Duration>) -> Result<()> {
        Ok(())
    }

    fn set_nonblocking(&self, _nonblocking: bool) -> Result<()> {
        Ok(())
    }

    #[inline]
    fn wait_readable(&self, timeout: Duration) {
        // Hybrid poll/interrupt: after connection.rs hot-spins (~20us) with 0 syscalls,
        // arm the ConnectX-6 RX CQ completion interrupt and sleep cleanly in poll(rx_ch->fd)
        // so idle/waiting mlx5 workers consume 0% CPU and never starve Meta-Shard Raft!
        let ms = (timeout.as_millis() as i32).clamp(1, 2);
        let guard = self.qp.lock().unwrap();
        unsafe { ffi::mlx5_qp_wait_rx(guard.0 .0, ms) };
    }
}

/// Helper to create a per-connection `PacketTransport` — uses `Mlx5BifurcatedTransport` when
/// `XSTOR_UTCP_TRANSPORT=mlx5` is set and the peer is non-loopback IPv6, otherwise `UdpTransport`.
pub fn open_conn_transport(peer: SocketAddr) -> Result<Arc<dyn PacketTransport>> {
    #[cfg(has_mlx5_ibverbs)]
    if mlx5_enabled() {
        if let IpAddr::V6(v6) = peer.ip() {
            if !v6.is_loopback() {
                match Mlx5BifurcatedTransport::bind_for_peer(peer) {
                    Ok(t) => return Ok(Arc::new(t)),
                    Err(e) => {
                        let msg = e.to_string();
                        if !msg.contains("local loopback route") {
                            eprintln!(
                                "[xstor-utcp] mlx5 bifurcated init failed ({}), falling back to UdpTransport",
                                msg
                            );
                        }
                    }
                }
            }
        }
    }
    let bind_addr = if peer.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" };
    let t = crate::transport::UdpTransport::bind(bind_addr)?;
    t.set_nonblocking(true)?;
    Ok(Arc::new(t))
}
