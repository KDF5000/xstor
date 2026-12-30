use std::net::{SocketAddr, UdpSocket};
use std::os::unix::io::AsRawFd;
use std::time::Duration;

use xstor_core::Result;

/// Pluggable userspace packet transport beneath uTCP.
///
/// Implementations:
/// - `UdpTransport`: non-blocking poll-mode UDP socket with 8MiB ring buffers (default).
/// - Extensible to DPDK `rte_eth_tx_burst`/`rx_burst`, Linux `AF_XDP`, or RDMA UD QPs.
pub trait PacketTransport: Send + Sync {
    fn local_addr(&self) -> Result<SocketAddr>;
    fn send_to(&self, buf: &[u8], target: SocketAddr) -> Result<usize>;
    fn recv_from(&self, buf: &mut [u8]) -> Result<Option<(usize, SocketAddr)>>;
    fn set_read_timeout(&self, dur: Option<Duration>) -> Result<()>;
    fn set_nonblocking(&self, nonblocking: bool) -> Result<()>;
}

/// High-throughput non-blocking UDP socket transport with enlarged 8MiB kernel ring buffers.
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

    fn set_read_timeout(&self, dur: Option<Duration>) -> Result<()> {
        Ok(self.sock.set_read_timeout(dur)?)
    }

    fn set_nonblocking(&self, nonblocking: bool) -> Result<()> {
        Ok(self.sock.set_nonblocking(nonblocking)?)
    }
}
