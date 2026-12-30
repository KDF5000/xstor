use std::sync::Arc;

use xstor_core::{EngineConfig, IoBackendKind, Result, BLOCK_SIZE};

use crate::posix::DirectPosixBackend;
use crate::spdk::SpdkBackend;
use crate::uring::IoUringBackend;

/// Type of block-level NVMe operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoOpKind {
    Read,
    Write,
    /// Hardware durable write (NVMe FUA / `RWF_DSYNC` via native `io_uring` SQE or SPDK FUA flag).
    WriteSync,
}

/// Single operation inside a batched submission (for `io_uring` SQE batching or SPDK qpair batching).
pub struct IoBatchOp {
    pub user_data: u64,
    pub kind: IoOpKind,
    /// Byte offset on the block device (must be 4KiB aligned).
    pub offset: u64,
    /// Raw pointer to 4KiB-aligned DMA buffer.
    pub buf_ptr: *mut u8,
    /// Length in bytes (must be a multiple of 4KiB).
    pub len: usize,
}

// Safety: caller guarantees DMA buffer validity until `submit_batch` returns.
unsafe impl Send for IoBatchOp {}

/// Completion result for one operation in a batch.
#[derive(Debug, Clone, Copy)]
pub struct IoCompletion {
    pub user_data: u64,
    /// Number of bytes transferred on success, or negative errno on failure.
    pub result: i32,
}

/// Unified asynchronous/batched NVMe block device abstraction.
/// All offsets and lengths MUST be 4KiB (`BLOCK_SIZE`) aligned for NVMe O_DIRECT / DMA.
pub trait BlockDevice: Send + Sync {
    /// Human-readable backend name (e.g. "io_uring", "spdk-poll", "direct-posix").
    fn backend_name(&self) -> &'static str;

    /// Total capacity in bytes.
    fn capacity_bytes(&self) -> u64;

    /// Native NVMe LBA size (4096).
    fn block_size(&self) -> usize {
        BLOCK_SIZE
    }

    /// Read `buf.len()` bytes at `offset` (both 4KiB aligned).
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.read_at_shard(0, offset, buf)
    }

    /// Write `buf.len()` bytes at `offset` (both 4KiB aligned).
    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        self.write_at_shard(0, offset, buf)
    }

    /// Shard-pinned read (routes to dedicated per-shard `io_uring` ring or SPDK NVMe qpair).
    fn read_at_shard(&self, shard_id: usize, offset: u64, buf: &mut [u8]) -> Result<usize>;

    /// Shard-pinned write (routes to dedicated per-shard `io_uring` ring or SPDK NVMe qpair).
    fn write_at_shard(&self, shard_id: usize, offset: u64, buf: &[u8]) -> Result<usize>;

    /// Single-IO hardware durable write (Linux `pwritev2(..., RWF_DSYNC)` -> NVMe FUA):
    /// combines Data Write + PLP Persist into 1 NVMe command without a separate `fdatasync`!
    fn write_at_sync_shard(&self, shard_id: usize, offset: u64, buf: &[u8]) -> Result<usize> {
        let n = self.write_at_shard(shard_id, offset, buf)?;
        self.flush()?;
        Ok(n)
    }

    /// Submit a batch of read/write operations on shard 0.
    fn submit_batch(&self, ops: &[IoBatchOp]) -> Result<Vec<IoCompletion>> {
        self.submit_batch_shard(0, ops)
    }

    /// Submit a batch of read/write operations on a specific shard's dedicated ring/qpair.
    fn submit_batch_shard(&self, shard_id: usize, ops: &[IoBatchOp]) -> Result<Vec<IoCompletion>>;

    /// Continuous sliding-window pipelined submission: keeps `max_in_flight` SQEs continuously
    /// active in the NVMe hardware queue (refilling immediately as CQEs arrive, zero QD=0 bubbles!).
    fn submit_pipelined_shard(
        &self,
        shard_id: usize,
        ops: &[IoBatchOp],
        max_in_flight: usize,
    ) -> Result<usize> {
        let mut ok_bytes = 0usize;
        for chunk in ops.chunks(max_in_flight.max(1)) {
            let cpls = self.submit_batch_shard(shard_id, chunk)?;
            for cpl in cpls {
                if cpl.result < 0 {
                    return Err(std::io::Error::from_raw_os_error(-cpl.result).into());
                }
                ok_bytes += cpl.result as usize;
            }
        }
        Ok(ok_bytes)
    }

    /// Flush volatile NVMe write cache (fsync / FUA barrier).
    fn flush(&self) -> Result<()>;

    /// Issue NVMe Dataset Management Deallocate (TRIM) for `[offset, offset + len)`.
    fn trim(&self, offset: u64, len: u64) -> Result<()>;
}

/// Open the configured NVMe block device backend.
pub fn open_device(cfg: &EngineConfig) -> Result<Arc<dyn BlockDevice>> {
    match cfg.backend {
        IoBackendKind::IoUring => match IoUringBackend::open(cfg) {
            Ok(dev) => Ok(Arc::new(dev)),
            Err(e) => {
                eprintln!(
                    "[xstor-io] io_uring init failed ({}), falling back to DirectPosixBackend",
                    e
                );
                Ok(Arc::new(DirectPosixBackend::open(cfg)?))
            }
        },
        IoBackendKind::Spdk => {
            #[cfg(feature = "spdk")]
            if cfg.device_path.starts_with("trtype:") {
                return Ok(Arc::new(crate::spdk::SpdkNativeBackend::open(cfg)?));
            }
            Ok(Arc::new(SpdkBackend::open(cfg)?))
        }
        IoBackendKind::DirectPosix => Ok(Arc::new(DirectPosixBackend::open(cfg)?)),
    }
}

/// Helper to open a file or raw block device with `O_DIRECT` and pre-allocate extents
/// via `fallocate` so regular backing files do not incur filesystem allocation stalls.
pub(crate) fn open_fd_direct(
    path: &str,
    capacity_bytes: u64,
    want_direct: bool,
) -> Result<(i32, u64, bool)> {
    use std::ffi::CString;
    let c_path = CString::new(path)
        .map_err(|_| xstor_core::XstorError::InvalidArgument("invalid device path".into()))?;

    let mut flags = libc::O_RDWR | libc::O_CREAT;
    if want_direct {
        flags |= libc::O_DIRECT;
    }

    let mut is_direct = want_direct;
    let mut fd = unsafe { libc::open(c_path.as_ptr(), flags, 0o644) };
    if fd < 0 && want_direct {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINVAL) {
            is_direct = false;
            fd = unsafe { libc::open(c_path.as_ptr(), libc::O_RDWR | libc::O_CREAT, 0o644) };
        }
    }
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }

    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd, &mut st) } < 0 {
        let err = std::io::Error::last_os_error();
        unsafe { libc::close(fd) };
        return Err(err.into());
    }

    let actual_cap = if (st.st_mode & libc::S_IFMT) == libc::S_IFBLK {
        let mut dev_size: u64 = 0;
        const BLKGETSIZE64: libc::c_ulong = 0x8008_1272;
        if unsafe { libc::ioctl(fd, BLKGETSIZE64 as _, &mut dev_size) } < 0 {
            let err = std::io::Error::last_os_error();
            unsafe { libc::close(fd) };
            return Err(err.into());
        }
        dev_size
    } else {
        let current_size = st.st_size as u64;
        if current_size >= capacity_bytes && current_size > 0 {
            current_size
        } else {
            // Preallocate physical extents with fallocate to avoid ext4/xfs unwritten-extent
            // conversion stalls during O_DIRECT writes (fallback to ftruncate if unsupported).
            let rc = unsafe { libc::fallocate(fd, 0, 0, capacity_bytes as libc::off_t) };
            if rc < 0 {
                if unsafe { libc::ftruncate(fd, capacity_bytes as libc::off_t) } < 0 {
                    let err = std::io::Error::last_os_error();
                    unsafe { libc::close(fd) };
                    return Err(err.into());
                }
            }
            capacity_bytes
        }
    };

    Ok((fd, actual_cap, is_direct))
}

/// Single-IO hardware durable write via Linux `pwritev2(..., RWF_DSYNC)` (NVMe FUA).
/// Combines Data Write + PLP Persist in 1 NVMe command; falls back transparently to
/// `pwrite + fdatasync` on filesystems that don't support `RWF_DSYNC` (e.g. tmpfs).
pub(crate) fn pwrite_dsync_fd(fd: i32, offset: u64, buf: &[u8]) -> Result<usize> {
    debug_assert_eq!(offset as usize % BLOCK_SIZE, 0);
    debug_assert_eq!(buf.len() % BLOCK_SIZE, 0);
    let iov = libc::iovec {
        iov_base: buf.as_ptr() as *mut libc::c_void,
        iov_len: buf.len(),
    };
    const RWF_DSYNC_FLAG: libc::c_int = 0x0000_0002;
    // Direct kernel syscall `SYS_pwritev2` (works on any glibc version; kernel splits offset on 32-bit, full 64-bit on x86_64).
    let off_lo = (offset as u64 & 0xFFFF_FFFF_FFFF_FFFF) as libc::c_long;
    let rc = unsafe {
        libc::syscall(
            libc::SYS_pwritev2,
            fd,
            &iov as *const libc::iovec,
            1usize,
            off_lo,
            0usize,
            RWF_DSYNC_FLAG,
        )
    };
    if rc >= 0 {
        return Ok(rc as usize);
    }
    let err = std::io::Error::last_os_error();
    let raw = err.raw_os_error().unwrap_or(0);
    if raw == libc::EOPNOTSUPP || raw == libc::EINVAL || raw == libc::ENOSYS {
        let w = unsafe {
            libc::pwrite(
                fd,
                buf.as_ptr() as *const libc::c_void,
                buf.len(),
                offset as libc::off_t,
            )
        };
        if w < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let s = unsafe { libc::fdatasync(fd) };
        if s < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        return Ok(w as usize);
    }
    Err(err.into())
}

/// Issue TRIM / punch-hole on a regular file or `BLKDISCARD` on a raw NVMe block device.
pub(crate) fn trim_fd(fd: i32, offset: u64, len: u64) -> Result<()> {
    if len == 0 {
        return Ok(());
    }
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd, &mut st) } < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if (st.st_mode & libc::S_IFMT) == libc::S_IFBLK {
        const BLKDISCARD: libc::c_ulong = 0x1277;
        let range: [u64; 2] = [offset, len];
        let _ = unsafe { libc::ioctl(fd, BLKDISCARD as _, range.as_ptr()) };
    } else {
        let mode = libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;
        let _ = unsafe { libc::fallocate(fd, mode, offset as libc::off_t, len as libc::off_t) };
    }
    Ok(())
}
