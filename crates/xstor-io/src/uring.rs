use std::sync::Mutex;

use io_uring::{opcode, types, IoUring};
use xstor_core::{AlignedBuf, EngineConfig, Result, XstorError, BLOCK_SIZE};

use crate::device::{open_fd_direct, trim_fd, BlockDevice, IoBatchOp, IoCompletion, IoOpKind};

/// Fixed DMA buffer registration parameters for Path A (`io_uring` `ReadFixed`/`WriteFixed`).
/// 64 slots * 16 KiB = 1 MiB per shard: eliminates kernel `pin_user_pages`/`unpin_user_pages`
/// page-table walks on latency-critical small I/O (<= 16 KiB), while large I/O (> 16 KiB)
/// uses direct zero-copy `Read`/`Write` to avoid extra memory copies.
const FIXED_SLOTS: usize = 64;
const FIXED_SLOT_SIZE: usize = 16 * 1024;

/// Per-shard `io_uring` instance with:
/// - Dedicated private `fd` (eliminates cross-core `struct file` refcount bouncing)
/// - Registered fixed file (`types::Fixed(0)`)
/// - Registered fixed DMA buffer pool (`ReadFixed`/`WriteFixed` for small I/O)
/// - Optional `IORING_SETUP_SQPOLL`
struct UringShard {
    fd: i32,
    ring: IoUring,
    fixed_fd: bool,
    fixed_bufs: Vec<AlignedBuf>,
    has_fixed_bufs: bool,
    queue_depth: usize,
}

impl UringShard {
    fn new(
        path: &str,
        capacity_bytes: u64,
        direct_io: bool,
        qd: u32,
        enable_polling: bool,
    ) -> Result<Self> {
        let (fd, _, _) = open_fd_direct(path, capacity_bytes, direct_io)?;
        let ring = if enable_polling {
            match IoUring::builder().setup_sqpoll(1000).build(qd) {
                Ok(r) => r,
                Err(_) => IoUring::new(qd).map_err(|e| {
                    unsafe { libc::close(fd) };
                    XstorError::BackendUnavailable(format!("io_uring_setup failed: {}", e))
                })?,
            }
        } else {
            IoUring::new(qd).map_err(|e| {
                unsafe { libc::close(fd) };
                XstorError::BackendUnavailable(format!("io_uring_setup failed: {}", e))
            })?
        };

        let fixed_fd = ring.submitter().register_files(&[fd]).is_ok();

        // Allocate and register 64 x 16KiB pinned DMA buffers for ReadFixed/WriteFixed.
        let mut fixed_bufs = Vec::with_capacity(FIXED_SLOTS);
        let mut iovecs = Vec::with_capacity(FIXED_SLOTS);
        for _ in 0..FIXED_SLOTS {
            let mut b = AlignedBuf::new(FIXED_SLOT_SIZE);
            iovecs.push(libc::iovec {
                iov_base: b.as_mut_ptr() as *mut libc::c_void,
                iov_len: FIXED_SLOT_SIZE,
            });
            fixed_bufs.push(b);
        }
        let has_fixed_bufs = unsafe { ring.submitter().register_buffers(&iovecs).is_ok() };
        if !has_fixed_bufs {
            fixed_bufs.clear();
        }

        Ok(Self {
            fd,
            ring,
            fixed_fd,
            fixed_bufs,
            has_fixed_bufs,
            queue_depth: qd as usize,
        })
    }

    #[inline]
    fn build_sqe(&self, op: &IoBatchOp, user_data: u64) -> io_uring::squeue::Entry {
        const RWF_DSYNC: i32 = 0x0000_0002;
        if self.fixed_fd {
            match op.kind {
                IoOpKind::Read => opcode::Read::new(types::Fixed(0), op.buf_ptr, op.len as u32)
                    .offset(op.offset as _)
                    .build()
                    .user_data(user_data),
                IoOpKind::Write => opcode::Write::new(types::Fixed(0), op.buf_ptr, op.len as u32)
                    .offset(op.offset as _)
                    .build()
                    .user_data(user_data),
                IoOpKind::WriteSync => {
                    opcode::Write::new(types::Fixed(0), op.buf_ptr, op.len as u32)
                        .offset(op.offset as _)
                        .rw_flags(RWF_DSYNC)
                        .build()
                        .user_data(user_data)
                }
            }
        } else {
            match op.kind {
                IoOpKind::Read => opcode::Read::new(types::Fd(self.fd), op.buf_ptr, op.len as u32)
                    .offset(op.offset as _)
                    .build()
                    .user_data(user_data),
                IoOpKind::Write => {
                    opcode::Write::new(types::Fd(self.fd), op.buf_ptr, op.len as u32)
                        .offset(op.offset as _)
                        .build()
                        .user_data(user_data)
                }
                IoOpKind::WriteSync => {
                    opcode::Write::new(types::Fd(self.fd), op.buf_ptr, op.len as u32)
                        .offset(op.offset as _)
                        .rw_flags(RWF_DSYNC)
                        .build()
                        .user_data(user_data)
                }
            }
        }
    }

    #[inline]
    fn build_fixed_sqe(
        &mut self,
        op: &IoBatchOp,
        slot: usize,
        user_data: u64,
    ) -> io_uring::squeue::Entry {
        const RWF_DSYNC: i32 = 0x0000_0002;
        let slot_ptr = self.fixed_bufs[slot].as_mut_ptr();
        if matches!(op.kind, IoOpKind::Write | IoOpKind::WriteSync) {
            unsafe {
                std::ptr::copy_nonoverlapping(op.buf_ptr, slot_ptr, op.len);
            }
        }
        if self.fixed_fd {
            match op.kind {
                IoOpKind::Read => {
                    opcode::ReadFixed::new(types::Fixed(0), slot_ptr, op.len as u32, slot as u16)
                        .offset(op.offset as _)
                        .build()
                        .user_data(user_data)
                }
                IoOpKind::Write => {
                    opcode::WriteFixed::new(types::Fixed(0), slot_ptr, op.len as u32, slot as u16)
                        .offset(op.offset as _)
                        .build()
                        .user_data(user_data)
                }
                IoOpKind::WriteSync => {
                    opcode::WriteFixed::new(types::Fixed(0), slot_ptr, op.len as u32, slot as u16)
                        .offset(op.offset as _)
                        .rw_flags(RWF_DSYNC)
                        .build()
                        .user_data(user_data)
                }
            }
        } else {
            match op.kind {
                IoOpKind::Read => {
                    opcode::ReadFixed::new(types::Fd(self.fd), slot_ptr, op.len as u32, slot as u16)
                        .offset(op.offset as _)
                        .build()
                        .user_data(user_data)
                }
                IoOpKind::Write => opcode::WriteFixed::new(
                    types::Fd(self.fd),
                    slot_ptr,
                    op.len as u32,
                    slot as u16,
                )
                .offset(op.offset as _)
                .build()
                .user_data(user_data),
                IoOpKind::WriteSync => {
                    const RWF_DSYNC: i32 = 0x0000_0002;
                    opcode::WriteFixed::new(
                        types::Fd(self.fd),
                        slot_ptr,
                        op.len as u32,
                        slot as u16,
                    )
                    .offset(op.offset as _)
                    .rw_flags(RWF_DSYNC)
                    .build()
                    .user_data(user_data)
                }
            }
        }
    }

    #[inline]
    fn submit_batch(&mut self, ops: &[IoBatchOp]) -> Result<Vec<IoCompletion>> {
        if ops.is_empty() {
            return Ok(Vec::new());
        }
        let mut results = Vec::with_capacity(ops.len());

        for chunk in ops.chunks(self.queue_depth) {
            for op in chunk {
                let sqe = self.build_sqe(op, op.user_data);
                unsafe {
                    self.ring.submission().push(&sqe).map_err(|_| {
                        XstorError::Io(std::io::Error::new(
                            std::io::ErrorKind::WouldBlock,
                            "io_uring SQ full",
                        ))
                    })?;
                }
            }

            self.ring.submit_and_wait(chunk.len())?;

            let mut reaped = 0;
            while reaped < chunk.len() {
                for cqe in self.ring.completion() {
                    results.push(IoCompletion {
                        user_data: cqe.user_data(),
                        result: cqe.result(),
                    });
                    reaped += 1;
                }
                if reaped < chunk.len() {
                    self.ring.submit_and_wait(chunk.len() - reaped)?;
                }
            }
        }
        Ok(results)
    }

    /// Continuous sliding-window pipeline keeping `max_in_flight` SQEs continuously active.
    /// Automatically engages `ReadFixed`/`WriteFixed` pinned DMA slots for small I/O (<= 16 KiB)
    /// and direct zero-copy `Read`/`Write` for large I/O (> 16 KiB).
    #[inline]
    fn submit_pipelined(&mut self, ops: &[IoBatchOp], max_in_flight: usize) -> Result<usize> {
        if ops.is_empty() {
            return Ok(0);
        }
        let use_fixed = self.has_fixed_bufs && ops[0].len <= FIXED_SLOT_SIZE;
        let window = if use_fixed {
            max_in_flight.clamp(1, FIXED_SLOTS.min(self.queue_depth))
        } else {
            max_in_flight.clamp(1, self.queue_depth)
        };

        let mut next_submit = 0usize;
        let mut completed = 0usize;
        let mut total_bytes = 0usize;
        let total = ops.len();

        // Free-slot stack for ReadFixed/WriteFixed buffer slots.
        let mut free_slots: [u16; FIXED_SLOTS] = std::array::from_fn(|i| i as u16);
        let mut free_top = window.min(FIXED_SLOTS);
        // Track (op_index, slot_index) when use_fixed is active.
        let mut slot_to_op: [usize; FIXED_SLOTS] = [0; FIXED_SLOTS];

        while completed < total {
            let mut pushed = 0usize;
            while next_submit < total && (next_submit - completed) < window {
                let op = &ops[next_submit];
                let sqe = if use_fixed && op.len <= FIXED_SLOT_SIZE {
                    if free_top == 0 {
                        break;
                    }
                    free_top -= 1;
                    let slot = free_slots[free_top] as usize;
                    slot_to_op[slot] = next_submit;
                    self.build_fixed_sqe(op, slot, slot as u64)
                } else {
                    self.build_sqe(op, next_submit as u64)
                };
                unsafe {
                    if self.ring.submission().push(&sqe).is_err() {
                        if use_fixed && op.len <= FIXED_SLOT_SIZE {
                            // Restore slot if SQ push failed.
                            free_top += 1;
                        }
                        break;
                    }
                }
                next_submit += 1;
                pushed += 1;
            }

            let want = if next_submit < total {
                (window / 8).clamp(1, next_submit - completed)
            } else {
                total - completed
            };
            if pushed > 0 || self.ring.completion().is_empty() {
                self.ring.submit_and_wait(want)?;
            }

            let mut reaped_fixed: [(usize, i32); FIXED_SLOTS] = [(0, 0); FIXED_SLOTS];
            let mut reaped_n = 0usize;

            for cqe in self.ring.completion() {
                let res = cqe.result();
                if res < 0 {
                    return Err(std::io::Error::from_raw_os_error(-res).into());
                }
                total_bytes += res as usize;
                completed += 1;
                if use_fixed {
                    reaped_fixed[reaped_n] = (cqe.user_data() as usize, res);
                    reaped_n += 1;
                }
            }

            if use_fixed {
                for &(slot, _res) in &reaped_fixed[..reaped_n] {
                    let op = &ops[slot_to_op[slot]];
                    if op.kind == IoOpKind::Read {
                        unsafe {
                            std::ptr::copy_nonoverlapping(
                                self.fixed_bufs[slot].as_ptr(),
                                op.buf_ptr,
                                op.len,
                            );
                        }
                    }
                    free_slots[free_top] = slot as u16;
                    free_top += 1;
                }
            }
        }
        Ok(total_bytes)
    }
}

impl Drop for UringShard {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.fd);
        }
    }
}

static NEXT_URING_DEV_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

struct TlRing {
    ring: IoUring,
    fixed_fd: bool,
}

impl TlRing {
    fn new(fd: i32) -> Option<Self> {
        let ring = IoUring::new(16).ok()?;
        let fixed_fd = ring.submitter().register_files(&[fd]).is_ok();
        Some(Self { ring, fixed_fd })
    }

    #[inline]
    fn submit_one(&mut self, fd: i32, op: &IoBatchOp) -> Result<i32> {
        const RWF_DSYNC: i32 = 0x0000_0002;
        let sqe = if self.fixed_fd {
            match op.kind {
                IoOpKind::Read => opcode::Read::new(types::Fixed(0), op.buf_ptr, op.len as u32)
                    .offset(op.offset as _)
                    .build()
                    .user_data(1),
                IoOpKind::Write => opcode::Write::new(types::Fixed(0), op.buf_ptr, op.len as u32)
                    .offset(op.offset as _)
                    .build()
                    .user_data(1),
                IoOpKind::WriteSync => {
                    opcode::Write::new(types::Fixed(0), op.buf_ptr, op.len as u32)
                        .offset(op.offset as _)
                        .rw_flags(RWF_DSYNC)
                        .build()
                        .user_data(1)
                }
            }
        } else {
            match op.kind {
                IoOpKind::Read => opcode::Read::new(types::Fd(fd), op.buf_ptr, op.len as u32)
                    .offset(op.offset as _)
                    .build()
                    .user_data(1),
                IoOpKind::Write => opcode::Write::new(types::Fd(fd), op.buf_ptr, op.len as u32)
                    .offset(op.offset as _)
                    .build()
                    .user_data(1),
                IoOpKind::WriteSync => opcode::Write::new(types::Fd(fd), op.buf_ptr, op.len as u32)
                    .offset(op.offset as _)
                    .rw_flags(RWF_DSYNC)
                    .build()
                    .user_data(1),
            }
        };
        unsafe {
            self.ring.submission().push(&sqe).map_err(|_| {
                XstorError::Io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "tl io_uring SQ full",
                ))
            })?;
        }
        self.ring.submit_and_wait(1)?;
        let cqe = self.ring.completion().next().ok_or_else(|| {
            XstorError::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                "tl io_uring missing CQE",
            ))
        })?;
        Ok(cqe.result())
    }
}

thread_local! {
    /// Per-thread lock-free `io_uring` ring cache keyed by `IoUringBackend::dev_id`:
    /// eliminates the 4-shard Mutex bottleneck so N concurrent uTCP workers drive
    /// full NVMe hardware Queue Depth = N (e.g., QD=32..128) with zero lock contention!
    static TL_URING_CACHE: std::cell::RefCell<std::collections::HashMap<u64, Option<TlRing>>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

/// Path A: High-performance multi-ring Linux `io_uring` NVMe backend.
///
/// Features:
/// - Works directly on raw NVMe block devices (`/dev/nvmeXn1`) OR preallocated files
/// - Thread-local lock-free `IoUring` rings for full NVMe Queue Depth under high thread concurrency
/// - Per-shard private `fd` + `IoUring` ring (`types::Fixed(0)`) for batched/pipelined I/O
/// - Registered fixed DMA buffers (`ReadFixed`/`WriteFixed`) for small I/O
/// - Continuous sliding-window pipeline (`submit_pipelined_shard`)
pub struct IoUringBackend {
    dev_id: u64,
    fd: i32,
    capacity: u64,
    is_direct: bool,
    has_fixed_bufs: bool,
    shards: Vec<Mutex<UringShard>>,
}

unsafe impl Send for IoUringBackend {}
unsafe impl Sync for IoUringBackend {}

impl IoUringBackend {
    pub fn open(cfg: &EngineConfig) -> Result<Self> {
        let (fd, capacity, is_direct) =
            open_fd_direct(&cfg.device_path, cfg.capacity_bytes, cfg.direct_io)?;

        let qd = cfg.queue_depth.clamp(32, 4096);
        let num_rings = cfg.num_shards.clamp(1, 64);
        let mut shards = Vec::with_capacity(num_rings);
        let mut has_fixed_bufs = false;
        for _ in 0..num_rings {
            match UringShard::new(&cfg.device_path, capacity, is_direct, qd, cfg.enable_polling) {
                Ok(s) => {
                    has_fixed_bufs |= s.has_fixed_bufs;
                    shards.push(Mutex::new(s));
                }
                Err(e) => {
                    unsafe { libc::close(fd) };
                    return Err(e);
                }
            }
        }

        Ok(Self {
            dev_id: NEXT_URING_DEV_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            fd,
            capacity,
            is_direct,
            has_fixed_bufs,
            shards,
        })
    }

    #[inline]
    fn ring_for(&self, shard_id: usize) -> &Mutex<UringShard> {
        &self.shards[shard_id % self.shards.len()]
    }

    /// Submit a single IO on the calling thread's lock-free `io_uring` ring (full NVMe QD, 0 locks).
    /// Returns `None` if this thread could not allocate a private ring (falls back to sharded mutex).
    #[inline]
    fn submit_one_tl(&self, op: &IoBatchOp) -> Option<Result<i32>> {
        TL_URING_CACHE.with(|cell| {
            let mut map = cell.borrow_mut();
            if map.len() > 64 && !map.contains_key(&self.dev_id) {
                map.clear();
            }
            let entry = map
                .entry(self.dev_id)
                .or_insert_with(|| TlRing::new(self.fd));
            entry.as_mut().map(|tl| tl.submit_one(self.fd, op))
        })
    }
}

impl Drop for IoUringBackend {
    fn drop(&mut self) {
        self.shards.clear();
        unsafe {
            libc::close(self.fd);
        }
    }
}

impl BlockDevice for IoUringBackend {
    fn backend_name(&self) -> &'static str {
        match (self.is_direct, self.has_fixed_bufs) {
            (true, true) => "io_uring-fixed(O_DIRECT)",
            (true, false) => "io_uring-sharded(O_DIRECT)",
            (false, _) => "io_uring-sharded",
        }
    }

    fn capacity_bytes(&self) -> u64 {
        self.capacity
    }

    fn read_at_shard(&self, shard_id: usize, offset: u64, buf: &mut [u8]) -> Result<usize> {
        debug_assert_eq!(offset as usize % BLOCK_SIZE, 0);
        debug_assert_eq!(buf.len() % BLOCK_SIZE, 0);
        let op = IoBatchOp {
            user_data: 1,
            kind: IoOpKind::Read,
            offset,
            buf_ptr: buf.as_mut_ptr(),
            len: buf.len(),
        };
        let rc = if let Some(res) = self.submit_one_tl(&op) {
            res?
        } else {
            self.submit_batch_shard(shard_id, &[op])?[0].result
        };
        if rc < 0 {
            return Err(std::io::Error::from_raw_os_error(-rc).into());
        }
        Ok(rc as usize)
    }

    fn write_at_shard(&self, shard_id: usize, offset: u64, buf: &[u8]) -> Result<usize> {
        debug_assert_eq!(offset as usize % BLOCK_SIZE, 0);
        debug_assert_eq!(buf.len() % BLOCK_SIZE, 0);
        let op = IoBatchOp {
            user_data: 1,
            kind: IoOpKind::Write,
            offset,
            buf_ptr: buf.as_ptr() as *mut u8,
            len: buf.len(),
        };
        let rc = if let Some(res) = self.submit_one_tl(&op) {
            res?
        } else {
            self.submit_batch_shard(shard_id, &[op])?[0].result
        };
        if rc < 0 {
            return Err(std::io::Error::from_raw_os_error(-rc).into());
        }
        Ok(rc as usize)
    }

    fn submit_batch_shard(&self, shard_id: usize, ops: &[IoBatchOp]) -> Result<Vec<IoCompletion>> {
        self.ring_for(shard_id).lock().unwrap().submit_batch(ops)
    }

    fn submit_pipelined_shard(
        &self,
        shard_id: usize,
        ops: &[IoBatchOp],
        max_in_flight: usize,
    ) -> Result<usize> {
        self.ring_for(shard_id)
            .lock()
            .unwrap()
            .submit_pipelined(ops, max_in_flight)
    }

    fn write_at_sync_shard(&self, shard_id: usize, offset: u64, buf: &[u8]) -> Result<usize> {
        let op = IoBatchOp {
            user_data: 1,
            kind: IoOpKind::WriteSync,
            offset,
            buf_ptr: buf.as_ptr() as *mut u8,
            len: buf.len(),
        };
        let rc = if let Some(res) = self.submit_one_tl(&op) {
            res?
        } else {
            self.submit_batch_shard(shard_id, &[op])?[0].result
        };
        if rc >= 0 {
            return Ok(rc as usize);
        }
        let errno = -rc;
        if errno == libc::EOPNOTSUPP || errno == libc::EINVAL {
            let n = self.write_at_shard(shard_id, offset, buf)?;
            self.flush()?;
            return Ok(n);
        }
        Err(std::io::Error::from_raw_os_error(errno).into())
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
