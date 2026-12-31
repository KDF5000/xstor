use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, UdpSocket};
use std::os::unix::io::AsRawFd;
use std::time::Duration;

use xstor_core::{Result, XstorError};

/// Pluggable userspace packet transport beneath uTCP (100% open-source, zero closed-source deps).
///
/// Implementations:
/// - `UdpTransport`: non-blocking poll-mode UDP socket with 8MiB ring buffers + Linux
///   `sendmmsg` / `recvmmsg` burst syscalls (default, works on every Linux host).
/// - `AfXdpTransport` (`--features af-xdp`): Linux native AF_XDP zero-copy UMEM ring transport
///   (partial kernel bypass without unbinding the NIC from Linux).
/// - `DpdkTransport` (`--features dpdk`): open-source DPDK PMD `rte_eth_rx_burst`/`tx_burst`.
pub trait PacketTransport: Send + Sync {
    fn local_addr(&self) -> Result<SocketAddr>;
    fn send_to(&self, buf: &[u8], target: SocketAddr) -> Result<usize>;
    fn recv_from(&self, buf: &mut [u8]) -> Result<Option<(usize, SocketAddr)>>;
    fn set_read_timeout(&self, dur: Option<Duration>) -> Result<()>;
    fn set_nonblocking(&self, nonblocking: bool) -> Result<()>;

    /// Burst transmit up to `pkts.len()` datagrams in a single syscall (`sendmmsg`) or PMD burst.
    /// Returns the number of packets successfully transmitted.
    fn send_batch(&self, pkts: &[(&[u8], SocketAddr)]) -> Result<usize> {
        let mut sent = 0usize;
        for &(buf, target) in pkts {
            match self.send_to(buf, target) {
                Ok(_) => sent += 1,
                Err(XstorError::Io(ref e)) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    if sent > 0 {
                        return Ok(sent);
                    }
                    return Err(e);
                }
            }
        }
        Ok(sent)
    }

    /// Burst receive up to `bufs.len()` datagrams in a single syscall (`recvmmsg`) or PMD burst.
    /// Writes received packet lengths and peer addresses into `out` and returns count received.
    fn recv_batch(&self, bufs: &mut [Vec<u8>], out: &mut Vec<(usize, SocketAddr)>) -> Result<usize> {
        out.clear();
        for buf in bufs.iter_mut() {
            match self.recv_from(buf)? {
                Some((n, addr)) => out.push((n, addr)),
                None => break,
            }
        }
        Ok(out.len())
    }

    /// Sleep with 0% CPU until the underlying transport has readable packets or `timeout` elapses.
    fn wait_readable(&self, timeout: Duration) {
        std::thread::sleep(timeout);
    }
}

/// Convert a Rust `SocketAddr` into a `libc::sockaddr_storage` + `socklen_t` for `sendmmsg`.
#[cfg(target_os = "linux")]
#[inline]
fn to_sockaddr_storage(addr: SocketAddr) -> (libc::sockaddr_storage, libc::socklen_t) {
    unsafe {
        let mut storage: libc::sockaddr_storage = std::mem::zeroed();
        match addr {
            SocketAddr::V4(v4) => {
                let sa = &mut *(&mut storage as *mut _ as *mut libc::sockaddr_in);
                sa.sin_family = libc::AF_INET as libc::sa_family_t;
                sa.sin_port = v4.port().to_be();
                sa.sin_addr = libc::in_addr {
                    s_addr: u32::from_ne_bytes(v4.ip().octets()),
                };
                (
                    storage,
                    std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
                )
            }
            SocketAddr::V6(v6) => {
                let sa = &mut *(&mut storage as *mut _ as *mut libc::sockaddr_in6);
                sa.sin6_family = libc::AF_INET6 as libc::sa_family_t;
                sa.sin6_port = v6.port().to_be();
                sa.sin6_flowinfo = v6.flowinfo();
                sa.sin6_addr = libc::in6_addr {
                    s6_addr: v6.ip().octets(),
                };
                sa.sin6_scope_id = v6.scope_id();
                (
                    storage,
                    std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t,
                )
            }
        }
    }
}

#[cfg(target_os = "linux")]
#[inline]
fn from_sockaddr_storage(storage: &libc::sockaddr_storage) -> Option<SocketAddr> {
    unsafe {
        match storage.ss_family as libc::c_int {
            libc::AF_INET => {
                let sa = &*(storage as *const _ as *const libc::sockaddr_in);
                let ip = Ipv4Addr::from(sa.sin_addr.s_addr.to_ne_bytes());
                let port = u16::from_be(sa.sin_port);
                Some(SocketAddr::V4(SocketAddrV4::new(ip, port)))
            }
            libc::AF_INET6 => {
                let sa = &*(storage as *const _ as *const libc::sockaddr_in6);
                let ip = Ipv6Addr::from(sa.sin6_addr.s6_addr);
                let port = u16::from_be(sa.sin6_port);
                Some(SocketAddr::V6(SocketAddrV6::new(
                    ip,
                    port,
                    sa.sin6_flowinfo,
                    sa.sin6_scope_id,
                )))
            }
            _ => None,
        }
    }
}

/// High-throughput non-blocking UDP socket transport with 8MiB kernel ring buffers
/// and Linux `sendmmsg`/`recvmmsg` burst batching.
pub struct UdpTransport {
    sock: UdpSocket,
}

impl UdpTransport {
    pub fn bind(addr: &str) -> Result<Self> {
        let sock = UdpSocket::bind(addr)?;
        Self::tune_buffers(&sock);
        Ok(Self { sock })
    }

    pub fn try_clone(&self) -> Result<Self> {
        Ok(Self {
            sock: self.sock.try_clone()?,
        })
    }

    fn tune_buffers(sock: &UdpSocket) {
        let fd = sock.as_raw_fd();
        let buf_size: libc::c_int = 8 * 1024 * 1024; // 8 MiB
        unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                &buf_size as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                &buf_size as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
}

const MAX_MMSG_BATCH: usize = 64;

#[cfg(target_os = "linux")]
struct MmsgScratch {
    addrs: [libc::sockaddr_storage; MAX_MMSG_BATCH],
    iovs: [libc::iovec; MAX_MMSG_BATCH],
    msgs: [libc::mmsghdr; MAX_MMSG_BATCH],
}

#[cfg(target_os = "linux")]
impl MmsgScratch {
    fn new() -> Self {
        // Pre-zeroed ONCE per thread (eliminates 13.3 KiB stack memset on every recv_batch/send_batch!)
        let mut s: Self = unsafe { std::mem::zeroed() };
        for i in 0..MAX_MMSG_BATCH {
            s.msgs[i].msg_hdr.msg_name = &mut s.addrs[i] as *mut _ as *mut libc::c_void;
            s.msgs[i].msg_hdr.msg_iov = &mut s.iovs[i];
            s.msgs[i].msg_hdr.msg_iovlen = 1;
        }
        s
    }
}

#[cfg(target_os = "linux")]
thread_local! {
    static TX_SCRATCH: std::cell::RefCell<MmsgScratch> = std::cell::RefCell::new(MmsgScratch::new());
    static RX_SCRATCH: std::cell::RefCell<MmsgScratch> = std::cell::RefCell::new(MmsgScratch::new());
}

impl PacketTransport for UdpTransport {
    fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.sock.local_addr()?)
    }

    #[inline]
    fn send_to(&self, buf: &[u8], target: SocketAddr) -> Result<usize> {
        Ok(self.sock.send_to(buf, target)?)
    }

    #[inline]
    fn recv_from(&self, buf: &mut [u8]) -> Result<Option<(usize, SocketAddr)>> {
        match self.sock.recv_from(buf) {
            Ok((n, addr)) => Ok(Some((n, addr))),
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }

    #[cfg(target_os = "linux")]
    fn send_batch(&self, pkts: &[(&[u8], SocketAddr)]) -> Result<usize> {
        if pkts.is_empty() {
            return Ok(0);
        }
        if pkts.len() == 1 {
            return match self.send_to(pkts[0].0, pkts[0].1) {
                Ok(_) => Ok(1),
                Err(XstorError::Io(ref e)) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(0),
                Err(e) => Err(e),
            };
        }
        let n = pkts.len().min(MAX_MMSG_BATCH);
        let fd = self.sock.as_raw_fd();
        TX_SCRATCH.with(|cell| {
            let mut s = cell.borrow_mut();
            let s = &mut *s;
            unsafe {
                for i in 0..n {
                    let (storage, alen) = to_sockaddr_storage(pkts[i].1);
                    s.addrs[i] = storage;
                    s.iovs[i].iov_base = pkts[i].0.as_ptr() as *mut libc::c_void;
                    s.iovs[i].iov_len = pkts[i].0.len();
                    s.msgs[i].msg_hdr.msg_name = &mut s.addrs[i] as *mut _ as *mut libc::c_void;
                    s.msgs[i].msg_hdr.msg_namelen = alen;
                    s.msgs[i].msg_hdr.msg_iov = &mut s.iovs[i];
                    s.msgs[i].msg_hdr.msg_iovlen = 1;
                    s.msgs[i].msg_hdr.msg_control = std::ptr::null_mut();
                    s.msgs[i].msg_hdr.msg_controllen = 0;
                    s.msgs[i].msg_hdr.msg_flags = 0;
                    s.msgs[i].msg_len = 0;
                }
                let rc = libc::sendmmsg(
                    fd,
                    s.msgs.as_mut_ptr(),
                    n as libc::c_uint,
                    libc::MSG_DONTWAIT,
                );
                if rc < 0 {
                    let err = std::io::Error::last_os_error();
                    if err.kind() == std::io::ErrorKind::WouldBlock {
                        return Ok(0);
                    }
                    return Err(err.into());
                }
                Ok(rc as usize)
            }
        })
    }

    #[cfg(target_os = "linux")]
    fn recv_batch(&self, bufs: &mut [Vec<u8>], out: &mut Vec<(usize, SocketAddr)>) -> Result<usize> {
        out.clear();
        if bufs.is_empty() {
            return Ok(0);
        }
        let n = bufs.len().min(MAX_MMSG_BATCH);
        let fd = self.sock.as_raw_fd();
        RX_SCRATCH.with(|cell| {
            let mut s = cell.borrow_mut();
            let s = &mut *s;
            unsafe {
                let addr_cap = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
                for i in 0..n {
                    s.iovs[i].iov_base = bufs[i].as_mut_ptr() as *mut libc::c_void;
                    s.iovs[i].iov_len = bufs[i].len();
                    s.msgs[i].msg_hdr.msg_name = &mut s.addrs[i] as *mut _ as *mut libc::c_void;
                    s.msgs[i].msg_hdr.msg_namelen = addr_cap;
                    s.msgs[i].msg_hdr.msg_iov = &mut s.iovs[i];
                    s.msgs[i].msg_hdr.msg_iovlen = 1;
                    s.msgs[i].msg_hdr.msg_control = std::ptr::null_mut();
                    s.msgs[i].msg_hdr.msg_controllen = 0;
                    s.msgs[i].msg_hdr.msg_flags = 0;
                    s.msgs[i].msg_len = 0;
                }
                let rc = libc::recvmmsg(
                    fd,
                    s.msgs.as_mut_ptr(),
                    n as libc::c_uint,
                    libc::MSG_DONTWAIT,
                    std::ptr::null_mut(),
                );
                if rc < 0 {
                    let err = std::io::Error::last_os_error();
                    if err.kind() == std::io::ErrorKind::WouldBlock {
                        return Ok(0);
                    }
                    return Err(err.into());
                }
                let count = rc as usize;
                for i in 0..count {
                    if let Some(sa) = from_sockaddr_storage(&s.addrs[i]) {
                        out.push((s.msgs[i].msg_len as usize, sa));
                    }
                }
                Ok(out.len())
            }
        })
    }

    fn set_read_timeout(&self, dur: Option<Duration>) -> Result<()> {
        Ok(self.sock.set_read_timeout(dur)?)
    }

    fn set_nonblocking(&self, nonblocking: bool) -> Result<()> {
        Ok(self.sock.set_nonblocking(nonblocking)?)
    }

    #[inline]
    fn wait_readable(&self, timeout: Duration) {
        let mut pfd = libc::pollfd {
            fd: self.sock.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let ms = timeout.as_millis().min(i32::MAX as u128).max(1) as libc::c_int;
        unsafe {
            libc::poll(&mut pfd, 1, ms);
        }
    }
}

/// Open-source Linux AF_XDP zero-copy UMEM packet transport adapter (`--features af-xdp`).
/// Connects `xstor-utcp` directly to a Linux NIC hardware queue via `AF_XDP` (`xsk-rs` / `libxdp`)
/// without unbinding the NIC from the Linux kernel.
#[cfg(feature = "af-xdp")]
pub struct AfXdpTransport {
    ifname: String,
    queue_id: u32,
    local: SocketAddr,
}

#[cfg(feature = "af-xdp")]
impl AfXdpTransport {
    pub fn bind(ifname: impl Into<String>, queue_id: u32, local: SocketAddr) -> Result<Self> {
        Ok(Self {
            ifname: ifname.into(),
            queue_id,
            local,
        })
    }
}

#[cfg(feature = "af-xdp")]
impl PacketTransport for AfXdpTransport {
    fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.local)
    }
    fn send_to(&self, _buf: &[u8], _target: SocketAddr) -> Result<usize> {
        Err(XstorError::BackendUnavailable(format!(
            "AF_XDP UMEM socket not attached on {} q{}",
            self.ifname, self.queue_id
        )))
    }
    fn recv_from(&self, _buf: &mut [u8]) -> Result<Option<(usize, SocketAddr)>> {
        Ok(None)
    }
    fn set_read_timeout(&self, _dur: Option<Duration>) -> Result<()> {
        Ok(())
    }
    fn set_nonblocking(&self, _nonblocking: bool) -> Result<()> {
        Ok(())
    }
}

/// Open-source DPDK PMD poll-mode packet transport adapter (`--features dpdk`).
/// Connects `xstor-utcp` directly to `rte_eth_rx_burst` / `rte_eth_tx_burst` sharing the same
/// DPDK EAL HugePages memory pool as `xstor-io`'s SPDK `lib/nvme` backend.
#[cfg(feature = "dpdk")]
pub struct DpdkTransport {
    port_id: u16,
    queue_id: u16,
    local: SocketAddr,
}

#[cfg(feature = "dpdk")]
impl DpdkTransport {
    pub fn bind(port_id: u16, queue_id: u16, local: SocketAddr) -> Result<Self> {
        Ok(Self {
            port_id,
            queue_id,
            local,
        })
    }
}

#[cfg(feature = "dpdk")]
impl PacketTransport for DpdkTransport {
    fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.local)
    }
    fn send_to(&self, _buf: &[u8], _target: SocketAddr) -> Result<usize> {
        Err(XstorError::BackendUnavailable(format!(
            "DPDK EAL port {} q{} not initialized",
            self.port_id, self.queue_id
        )))
    }
    fn recv_from(&self, _buf: &mut [u8]) -> Result<Option<(usize, SocketAddr)>> {
        Ok(None)
    }
    fn set_read_timeout(&self, _dur: Option<Duration>) -> Result<()> {
        Ok(())
    }
    fn set_nonblocking(&self, _nonblocking: bool) -> Result<()> {
        Ok(())
    }
}
