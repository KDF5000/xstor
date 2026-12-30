use xstor_core::{EngineConfig, Result, BLOCK_SIZE};

use crate::device::{open_fd_direct, trim_fd, BlockDevice, IoBatchOp, IoCompletion, IoOpKind};

/// Synchronous `O_DIRECT` POSIX `pread`/`pwrite` fallback backend.
pub struct DirectPosixBackend {
    fd: i32,
    capacity: u64,
    is_direct: bool,
}

unsafe impl Send for DirectPosixBackend {}
unsafe impl Sync for DirectPosixBackend {}

impl DirectPosixBackend {
    pub fn open(cfg: &EngineConfig) -> Result<Self> {
        let (fd, capacity, is_direct) =
            open_fd_direct(&cfg.device_path, cfg.capacity_bytes, cfg.direct_io)?;
        Ok(Self {
            fd,
            capacity,
            is_direct,
        })
    }
}

impl Drop for DirectPosixBackend {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.fd);
        }
    }
}

impl BlockDevice for DirectPosixBackend {
    fn backend_name(&self) -> &'static str {
        if self.is_direct {
            "direct-posix(O_DIRECT)"
        } else {
            "posix"
        }
    }

    fn capacity_bytes(&self) -> u64 {
        self.capacity
    }

    fn read_at_shard(&self, _shard_id: usize, offset: u64, buf: &mut [u8]) -> Result<usize> {
        debug_assert_eq!(offset as usize % BLOCK_SIZE, 0);
        debug_assert_eq!(buf.len() % BLOCK_SIZE, 0);
        let rc = unsafe {
            libc::pread(
                self.fd,
                buf.as_mut_ptr() as *mut libc::c_void,
                buf.len(),
                offset as libc::off_t,
            )
        };
        if rc < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(rc as usize)
    }

    fn write_at_shard(&self, _shard_id: usize, offset: u64, buf: &[u8]) -> Result<usize> {
        debug_assert_eq!(offset as usize % BLOCK_SIZE, 0);
        debug_assert_eq!(buf.len() % BLOCK_SIZE, 0);
        let rc = unsafe {
            libc::pwrite(
                self.fd,
                buf.as_ptr() as *const libc::c_void,
                buf.len(),
                offset as libc::off_t,
            )
        };
        if rc < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(rc as usize)
    }

    fn submit_batch_shard(&self, _shard_id: usize, ops: &[IoBatchOp]) -> Result<Vec<IoCompletion>> {
        let mut results = Vec::with_capacity(ops.len());
        for op in ops {
            let rc = match op.kind {
                IoOpKind::Read => unsafe {
                    libc::pread(
                        self.fd,
                        op.buf_ptr as *mut libc::c_void,
                        op.len,
                        op.offset as libc::off_t,
                    )
                },
                IoOpKind::Write => unsafe {
                    libc::pwrite(
                        self.fd,
                        op.buf_ptr as *const libc::c_void,
                        op.len,
                        op.offset as libc::off_t,
                    )
                },
                IoOpKind::WriteSync => {
                    match crate::device::pwrite_dsync_fd(
                        self.fd,
                        op.offset,
                        unsafe { std::slice::from_raw_parts(op.buf_ptr as *const u8, op.len) },
                    ) {
                        Ok(n) => n as isize,
                        Err(_) => -1,
                    }
                }
            };
            let res = if rc < 0 {
                -std::io::Error::last_os_error()
                    .raw_os_error()
                    .unwrap_or(libc::EIO)
            } else {
                rc as i32
            };
            results.push(IoCompletion {
                user_data: op.user_data,
                result: res,
            });
        }
        Ok(results)
    }

    fn write_at_sync_shard(&self, _shard_id: usize, offset: u64, buf: &[u8]) -> Result<usize> {
        crate::device::pwrite_dsync_fd(self.fd, offset, buf)
    }

    fn flush(&self) -> Result<()> {
        let rc = unsafe { libc::fdatasync(self.fd) };
        if rc < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(())
    }

    fn trim(&self, offset: u64, len: u64) -> Result<()> {
        trim_fd(self.fd, offset, len)
    }
}
