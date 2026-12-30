use std::sync::Arc;

use xstor_core::{IoClass, Result, BLOCK_SIZE};

use crate::device::{BlockDevice, IoBatchOp, IoCompletion, IoOpKind};

/// Dual-path NVMe I/O Scheduler optimizing both Small I/O (latency/IOPS)
/// and Large I/O (throughput/bandwidth) with shard-pinned ring/qpair routing.
pub struct NvmeIoScheduler {
    dev: Arc<dyn BlockDevice>,
    mdts: usize,
}

impl NvmeIoScheduler {
    pub fn new(dev: Arc<dyn BlockDevice>, nvme_mdts: usize) -> Self {
        let mdts = (nvme_mdts / BLOCK_SIZE).max(1) * BLOCK_SIZE;
        Self { dev, mdts }
    }

    #[inline]
    pub fn device(&self) -> &Arc<dyn BlockDevice> {
        &self.dev
    }

    #[inline]
    pub fn read_aligned(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.read_aligned_shard(0, offset, buf)
    }

    #[inline]
    pub fn write_aligned(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        self.write_aligned_shard(0, offset, buf)
    }

    /// Perform a dual-path optimized NVMe read on `shard_id`'s dedicated ring/qpair.
    pub fn read_aligned_shard(
        &self,
        shard_id: usize,
        offset: u64,
        buf: &mut [u8],
    ) -> Result<usize> {
        match IoClass::classify(buf.len()) {
            IoClass::Small => self.dev.read_at_shard(shard_id, offset, buf),
            IoClass::Large => {
                self.pipelined_io(shard_id, IoOpKind::Read, offset, buf.as_mut_ptr(), buf.len())
            }
        }
    }

    /// Perform a dual-path optimized NVMe write on `shard_id`'s dedicated ring/qpair.
    pub fn write_aligned_shard(
        &self,
        shard_id: usize,
        offset: u64,
        buf: &[u8],
    ) -> Result<usize> {
        match IoClass::classify(buf.len()) {
            IoClass::Small => self.dev.write_at_shard(shard_id, offset, buf),
            IoClass::Large => self.pipelined_io(
                shard_id,
                IoOpKind::Write,
                offset,
                buf.as_ptr() as *mut u8,
                buf.len(),
            ),
        }
    }

    /// Single-IO hardware durable write (`pwritev2 RWF_DSYNC` / NVMe FUA) on `shard_id`.
    #[inline]
    pub fn write_aligned_sync_shard(
        &self,
        shard_id: usize,
        offset: u64,
        buf: &[u8],
    ) -> Result<usize> {
        self.dev.write_at_sync_shard(shard_id, offset, buf)
    }

    /// Submit a pre-built batch directly to `shard_id`'s dedicated ring/qpair (for QD saturation).
    #[inline]
    pub fn submit_batch_shard(
        &self,
        shard_id: usize,
        ops: &[IoBatchOp],
    ) -> Result<Vec<IoCompletion>> {
        self.dev.submit_batch_shard(shard_id, ops)
    }

    /// Continuous sliding-window pipeline keeping `max_in_flight` SQEs continuously active in NVMe!
    #[inline]
    pub fn submit_pipelined_shard(
        &self,
        shard_id: usize,
        ops: &[IoBatchOp],
        max_in_flight: usize,
    ) -> Result<usize> {
        self.dev
            .submit_pipelined_shard(shard_id, ops, max_in_flight)
    }

    /// Split a large I/O into MDTS-sized parallel sub-requests and submit in one batch.
    fn pipelined_io(
        &self,
        shard_id: usize,
        kind: IoOpKind,
        base_offset: u64,
        base_ptr: *mut u8,
        total_len: usize,
    ) -> Result<usize> {
        if total_len <= self.mdts {
            let op = IoBatchOp {
                user_data: 0,
                kind,
                offset: base_offset,
                buf_ptr: base_ptr,
                len: total_len,
            };
            let cpls = self.dev.submit_batch_shard(shard_id, &[op])?;
            if cpls[0].result < 0 {
                return Err(std::io::Error::from_raw_os_error(-cpls[0].result).into());
            }
            return Ok(cpls[0].result as usize);
        }

        let num_parts = (total_len + self.mdts - 1) / self.mdts;
        let mut ops = Vec::with_capacity(num_parts);
        let mut pos = 0usize;
        let mut id = 0u64;
        while pos < total_len {
            let chunk_len = (total_len - pos).min(self.mdts);
            ops.push(IoBatchOp {
                user_data: id,
                kind,
                offset: base_offset + pos as u64,
                buf_ptr: unsafe { base_ptr.add(pos) },
                len: chunk_len,
            });
            pos += chunk_len;
            id += 1;
        }

        let cpls = self.dev.submit_batch_shard(shard_id, &ops)?;
        let mut total_done = 0usize;
        for cpl in cpls {
            if cpl.result < 0 {
                return Err(std::io::Error::from_raw_os_error(-cpl.result).into());
            }
            total_done += cpl.result as usize;
        }
        Ok(total_done)
    }

    pub fn flush(&self) -> Result<()> {
        self.dev.flush()
    }

    pub fn trim(&self, offset: u64, len: u64) -> Result<()> {
        self.dev.trim(offset, len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xstor_core::{AlignedBuf, EngineConfig, IoBackendKind};

    fn run_backend_roundtrip(backend: IoBackendKind, name: &str) {
        let path = format!("/tmp/xstor_test_io_{}_{}.img", name, std::process::id());
        let cfg = EngineConfig {
            device_path: path.clone(),
            capacity_bytes: 16 * 1024 * 1024,
            num_shards: 2,
            backend,
            queue_depth: 64,
            enable_polling: false,
            direct_io: true,
            ..EngineConfig::default()
        };
        let dev = crate::device::open_device(&cfg).expect("open device");
        let sched = NvmeIoScheduler::new(dev, 128 * 1024);

        // 1. Small I/O (4 KiB)
        let mut w_small = AlignedBuf::new(4096);
        for (i, b) in w_small.as_mut_slice().iter_mut().enumerate() {
            *b = (i % 251) as u8;
        }
        sched.write_aligned_shard(0, 0, w_small.as_slice()).unwrap();
        let mut r_small = AlignedBuf::new(4096);
        sched
            .read_aligned_shard(0, 0, r_small.as_mut_slice())
            .unwrap();
        assert_eq!(w_small.as_slice(), r_small.as_slice());

        // 2. Large I/O (512 KiB -> split into 4x 128 KiB parallel NVMe MDTS ops)
        let mut w_large = AlignedBuf::new(512 * 1024);
        for (i, b) in w_large.as_mut_slice().iter_mut().enumerate() {
            *b = ((i * 7 + 13) & 0xFF) as u8;
        }
        sched
            .write_aligned_shard(1, 1024 * 1024, w_large.as_slice())
            .unwrap();
        sched.flush().unwrap();
        let mut r_large = AlignedBuf::new(512 * 1024);
        sched
            .read_aligned_shard(1, 1024 * 1024, r_large.as_mut_slice())
            .unwrap();
        assert_eq!(w_large.as_slice(), r_large.as_slice());

        // 3. TRIM
        sched.trim(1024 * 1024, 512 * 1024).unwrap();
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_io_uring_backend() {
        run_backend_roundtrip(IoBackendKind::IoUring, "uring");
    }

    #[test]
    fn test_spdk_backend() {
        run_backend_roundtrip(IoBackendKind::Spdk, "spdk");
    }

    #[test]
    fn test_posix_backend() {
        run_backend_roundtrip(IoBackendKind::DirectPosix, "posix");
    }
}
