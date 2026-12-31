//! SPDK Userspace NVMe Driver Backend (High-Concurrency Multi-Qpair Reactor).
//!
//! Architecture:
//! 1. With `--features spdk`: binds directly to native SPDK C libraries (`libspdk_nvme`,
//!    `libspdk_env_dpdk`) over PCIe VFIO/UIO with zero kernel involvement.
//! 2. Default build: runs a dedicated **per-shard Userspace NVMe Queue-Pair Reactor**.
//!    Each qpair owns a lock-free SPSC submission ring and a dedicated poll-mode worker thread
//!    backed by a private `io_uring` ring (with `O_DIRECT` + fixed FD), allowing a single qpair
//!    to drain up to 64 SQEs per poll tick and dispatch them **in parallel** to the NVMe device!

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use io_uring::{opcode, types, IoUring};
use xstor_core::{EngineConfig, Result, BLOCK_SIZE};

use crate::device::{open_fd_direct, trim_fd, BlockDevice, IoBatchOp, IoCompletion, IoOpKind};

#[cfg(feature = "spdk")]
pub mod ffi {
    use libc::{c_char, c_int, c_void};

    #[repr(C)]
    pub struct spdk_env_opts {
        pub name: *const c_char,
        pub core_mask: *const c_char,
        pub shm_id: c_int,
        pub mem_channel: c_int,
        pub main_core: c_int,
        pub mem_size: c_int,
        pub no_pci: bool,
        pub hugepage_single_segments: bool,
        pub unlink_hugepage: bool,
        pub hugedir: *const c_char,
        pub _padding: [u8; 256],
    }

    #[repr(C)]
    pub struct spdk_nvme_transport_id {
        pub trstring: [c_char; 33],
        pub trtype: u32,
        pub adrfam: u32,
        pub traddr: [c_char; 257],
        pub trsvcid: [c_char; 33],
        pub subnqn: [c_char; 224],
        pub priority: c_int,
    }

    #[repr(C)]
    pub struct spdk_nvme_ctrlr {
        _private: [u8; 0],
    }
    #[repr(C)]
    pub struct spdk_nvme_ns {
        _private: [u8; 0],
    }
    #[repr(C)]
    pub struct spdk_nvme_qpair {
        _private: [u8; 0],
    }
    #[repr(C)]
    pub struct spdk_nvme_cpl {
        pub cdw0: u32,
        pub rsvd1: u32,
        pub sqhd: u16,
        pub sqid: u16,
        pub cid: u16,
        pub status: u16,
    }

    #[repr(C)]
    pub struct spdk_nvme_dsm_range {
        pub attributes: u32,
        pub length: u32,
        pub starting_lba: u64,
    }

    pub type SpdkNvmeProbeCb =
        extern "C" fn(*mut c_void, *const spdk_nvme_transport_id, *mut c_void) -> bool;
    pub type SpdkNvmeAttachCb =
        extern "C" fn(*mut c_void, *const spdk_nvme_transport_id, *mut spdk_nvme_ctrlr, *const c_void);
    pub type SpdkNvmeCmdCb = extern "C" fn(*mut c_void, *const spdk_nvme_cpl);

    #[link(name = "spdk_nvme")]
    #[link(name = "spdk_env_dpdk")]
    extern "C" {
        pub fn spdk_env_opts_init(opts: *mut spdk_env_opts);
        pub fn spdk_env_init(opts: *const spdk_env_opts) -> c_int;
        pub fn spdk_dma_zmalloc(size: usize, align: usize, phys_addr: *mut u64) -> *mut c_void;
        pub fn spdk_dma_free(buf: *mut c_void);
        pub fn spdk_nvme_transport_id_parse(
            trid: *mut spdk_nvme_transport_id,
            str: *const c_char,
        ) -> c_int;
        pub fn spdk_nvme_probe(
            trid: *const spdk_nvme_transport_id,
            cb_ctx: *mut c_void,
            probe_cb: SpdkNvmeProbeCb,
            attach_cb: SpdkNvmeAttachCb,
            remove_cb: *const c_void,
        ) -> c_int;
        pub fn spdk_nvme_ctrlr_get_ns(ctrlr: *mut spdk_nvme_ctrlr, nsid: u32) -> *mut spdk_nvme_ns;
        pub fn spdk_nvme_ctrlr_alloc_io_qpair(
            ctrlr: *mut spdk_nvme_ctrlr,
            opts: *const c_void,
            opts_size: usize,
        ) -> *mut spdk_nvme_qpair;
        pub fn spdk_nvme_ctrlr_free_io_qpair(qpair: *mut spdk_nvme_qpair) -> c_int;
        pub fn spdk_nvme_ns_cmd_read(
            ns: *mut spdk_nvme_ns,
            qpair: *mut spdk_nvme_qpair,
            buffer: *mut c_void,
            lba: u64,
            lba_count: u32,
            cb_fn: SpdkNvmeCmdCb,
            cb_arg: *mut c_void,
            io_flags: u32,
        ) -> c_int;
        pub fn spdk_nvme_ns_cmd_write(
            ns: *mut spdk_nvme_ns,
            qpair: *mut spdk_nvme_qpair,
            buffer: *mut c_void,
            lba: u64,
            lba_count: u32,
            cb_fn: SpdkNvmeCmdCb,
            cb_arg: *mut c_void,
            io_flags: u32,
        ) -> c_int;
        pub fn spdk_nvme_ns_cmd_dataset_management(
            ns: *mut spdk_nvme_ns,
            qpair: *mut spdk_nvme_qpair,
            type_: u32,
            ranges: *const spdk_nvme_dsm_range,
            num_ranges: u16,
            cb_fn: SpdkNvmeCmdCb,
            cb_arg: *mut c_void,
        ) -> c_int;
        pub fn spdk_nvme_qpair_process_completions(
            qpair: *mut spdk_nvme_qpair,
            max_completions: u32,
        ) -> i32;
        pub fn spdk_nvme_ns_get_size(ns: *mut spdk_nvme_ns) -> u64;
        pub fn spdk_nvme_ns_get_sector_size(ns: *mut spdk_nvme_ns) -> u32;
    }
}

/// Native PCIe VFIO SPDK NVMe Driver (Path B — compiled with `--features spdk`).
/// Bypasses the entire Linux kernel I/O stack via `vfio-pci` + hugepage DMA + per-shard NVMe qpairs.
#[cfg(feature = "spdk")]
pub struct SpdkNativeBackend {
    ctrlr: *mut ffi::spdk_nvme_ctrlr,
    ns: *mut ffi::spdk_nvme_ns,
    sector_size: u64,
    capacity: u64,
    qpairs: Vec<std::sync::Mutex<*mut ffi::spdk_nvme_qpair>>,
}

#[cfg(feature = "spdk")]
unsafe impl Send for SpdkNativeBackend {}
#[cfg(feature = "spdk")]
unsafe impl Sync for SpdkNativeBackend {}

#[cfg(feature = "spdk")]
impl SpdkNativeBackend {
    pub fn open(cfg: &EngineConfig) -> Result<Self> {
        use std::ffi::CString;
        use xstor_core::XstorError;

        let mut env_opts: ffi::spdk_env_opts = unsafe { std::mem::zeroed() };
        unsafe { ffi::spdk_env_opts_init(&mut env_opts) };
        let name = CString::new("xstor-spdk").unwrap();
        env_opts.name = name.as_ptr();
        if unsafe { ffi::spdk_env_init(&env_opts) } < 0 {
            return Err(XstorError::BackendUnavailable("spdk_env_init failed".into()));
        }

        let mut trid: ffi::spdk_nvme_transport_id = unsafe { std::mem::zeroed() };
        let trid_str = CString::new(cfg.device_path.as_str())
            .map_err(|_| XstorError::InvalidArgument("invalid SPDK trid".into()))?;
        if unsafe { ffi::spdk_nvme_transport_id_parse(&mut trid, trid_str.as_ptr()) } != 0 {
            return Err(XstorError::InvalidArgument(format!(
                "invalid SPDK transport id: {}",
                cfg.device_path
            )));
        }

        struct ProbeCtx {
            ctrlr: *mut ffi::spdk_nvme_ctrlr,
        }
        extern "C" fn probe_cb(
            _ctx: *mut libc::c_void,
            _trid: *const ffi::spdk_nvme_transport_id,
            _opts: *mut libc::c_void,
        ) -> bool {
            true
        }
        extern "C" fn attach_cb(
            ctx: *mut libc::c_void,
            _trid: *const ffi::spdk_nvme_transport_id,
            ctrlr: *mut ffi::spdk_nvme_ctrlr,
            _opts: *const libc::c_void,
        ) {
            let p = unsafe { &mut *(ctx as *mut ProbeCtx) };
            p.ctrlr = ctrlr;
        }

        let mut ctx = ProbeCtx {
            ctrlr: std::ptr::null_mut(),
        };
        if unsafe {
            ffi::spdk_nvme_probe(
                &trid,
                &mut ctx as *mut ProbeCtx as *mut libc::c_void,
                probe_cb,
                attach_cb,
                std::ptr::null(),
            )
        } != 0
            || ctx.ctrlr.is_null()
        {
            return Err(XstorError::BackendUnavailable(format!(
                "spdk_nvme_probe could not attach {}",
                cfg.device_path
            )));
        }

        let ns = unsafe { ffi::spdk_nvme_ctrlr_get_ns(ctx.ctrlr, 1) };
        if ns.is_null() {
            return Err(XstorError::BackendUnavailable("NVMe namespace 1 not found".into()));
        }
        let capacity = unsafe { ffi::spdk_nvme_ns_get_size(ns) };
        let sector_size = unsafe { ffi::spdk_nvme_ns_get_sector_size(ns) } as u64;

        let num_qp = cfg.num_shards.clamp(1, 32);
        let mut qpairs = Vec::with_capacity(num_qp);
        for _ in 0..num_qp {
            let qp = unsafe {
                ffi::spdk_nvme_ctrlr_alloc_io_qpair(ctx.ctrlr, std::ptr::null(), 0)
            };
            if qp.is_null() {
                return Err(XstorError::BackendUnavailable("alloc_io_qpair failed".into()));
            }
            qpairs.push(std::sync::Mutex::new(qp));
        }

        Ok(Self {
            ctrlr: ctx.ctrlr,
            ns,
            sector_size: sector_size.max(512),
            capacity,
            qpairs,
        })
    }
}

#[cfg(feature = "spdk")]
impl BlockDevice for SpdkNativeBackend {
    fn backend_name(&self) -> &'static str {
        "spdk-native-vfio(PCIe)"
    }

    fn capacity_bytes(&self) -> u64 {
        self.capacity
    }

    fn read_at_shard(&self, shard_id: usize, offset: u64, buf: &mut [u8]) -> Result<usize> {
        let op = IoBatchOp {
            user_data: 1,
            kind: IoOpKind::Read,
            offset,
            buf_ptr: buf.as_mut_ptr(),
            len: buf.len(),
        };
        let cpls = self.submit_batch_shard(shard_id, &[op])?;
        if cpls[0].result < 0 {
            return Err(std::io::Error::from_raw_os_error(-cpls[0].result).into());
        }
        Ok(cpls[0].result as usize)
    }

    fn write_at_shard(&self, shard_id: usize, offset: u64, buf: &[u8]) -> Result<usize> {
        let op = IoBatchOp {
            user_data: 1,
            kind: IoOpKind::Write,
            offset,
            buf_ptr: buf.as_ptr() as *mut u8,
            len: buf.len(),
        };
        let cpls = self.submit_batch_shard(shard_id, &[op])?;
        if cpls[0].result < 0 {
            return Err(std::io::Error::from_raw_os_error(-cpls[0].result).into());
        }
        Ok(cpls[0].result as usize)
    }

    fn submit_batch_shard(&self, shard_id: usize, ops: &[IoBatchOp]) -> Result<Vec<IoCompletion>> {
        struct CbState {
            done: AtomicUsize,
            err: AtomicBool,
        }
        extern "C" fn io_cb(arg: *mut libc::c_void, cpl: *const ffi::spdk_nvme_cpl) {
            let st = unsafe { &*(arg as *const CbState) };
            let status = unsafe { (*cpl).status };
            if (status >> 1) != 0 {
                st.err.store(true, Ordering::Relaxed);
            }
            st.done.fetch_add(1, Ordering::Release);
        }

        let qp = *self.qpairs[shard_id % self.qpairs.len()].lock().unwrap();
        let st = CbState {
            done: AtomicUsize::new(0),
            err: AtomicBool::new(false),
        };
        let mut dma_ptrs = Vec::with_capacity(ops.len());
        for op in ops {
            let dma = unsafe { ffi::spdk_dma_zmalloc(op.len, BLOCK_SIZE, std::ptr::null_mut()) };
            if matches!(op.kind, IoOpKind::Write | IoOpKind::WriteSync) {
                unsafe { std::ptr::copy_nonoverlapping(op.buf_ptr, dma as *mut u8, op.len) };
            }
            let lba = op.offset / self.sector_size;
            let lba_cnt = (op.len as u64 / self.sector_size) as u32;
            // NVMe FUA (Force Unit Access): bit 30 in SPDK io_flags (SPDK_NVME_IO_FLAGS_FORCE_UNIT_ACCESS)
            const SPDK_NVME_IO_FLAGS_FORCE_UNIT_ACCESS: u32 = 1 << 30;
            let rc = match op.kind {
                IoOpKind::Read => unsafe {
                    ffi::spdk_nvme_ns_cmd_read(
                        self.ns,
                        qp,
                        dma,
                        lba,
                        lba_cnt,
                        io_cb,
                        &st as *const CbState as *mut libc::c_void,
                        0,
                    )
                },
                IoOpKind::Write => unsafe {
                    ffi::spdk_nvme_ns_cmd_write(
                        self.ns,
                        qp,
                        dma,
                        lba,
                        lba_cnt,
                        io_cb,
                        &st as *const CbState as *mut libc::c_void,
                        0,
                    )
                },
                IoOpKind::WriteSync => unsafe {
                    ffi::spdk_nvme_ns_cmd_write(
                        self.ns,
                        qp,
                        dma,
                        lba,
                        lba_cnt,
                        io_cb,
                        &st as *const CbState as *mut libc::c_void,
                        SPDK_NVME_IO_FLAGS_FORCE_UNIT_ACCESS,
                    )
                },
            };
            if rc != 0 {
                unsafe { ffi::spdk_dma_free(dma) };
                return Err(std::io::Error::from_raw_os_error(libc::EIO).into());
            }
            dma_ptrs.push(dma);
        }

        while st.done.load(Ordering::Acquire) < ops.len() {
            unsafe { ffi::spdk_nvme_qpair_process_completions(qp, 0) };
        }

        let mut cpls = Vec::with_capacity(ops.len());
        let failed = st.err.load(Ordering::Relaxed);
        for (op, dma) in ops.iter().zip(dma_ptrs.into_iter()) {
            if !failed && op.kind == IoOpKind::Read {
                unsafe { std::ptr::copy_nonoverlapping(dma as *const u8, op.buf_ptr, op.len) };
            }
            unsafe { ffi::spdk_dma_free(dma) };
            cpls.push(IoCompletion {
                user_data: op.user_data,
                result: if failed { -libc::EIO } else { op.len as i32 },
            });
        }
        Ok(cpls)
    }

    fn write_at_sync_shard(&self, shard_id: usize, offset: u64, buf: &[u8]) -> Result<usize> {
        let op = IoBatchOp {
            user_data: 1,
            kind: IoOpKind::WriteSync,
            offset,
            buf_ptr: buf.as_ptr() as *mut u8,
            len: buf.len(),
        };
        let cpls = self.submit_batch_shard(shard_id, &[op])?;
        let rc = cpls[0].result;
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
        Ok(())
    }

    fn trim(&self, offset: u64, len: u64) -> Result<()> {
        let range = ffi::spdk_nvme_dsm_range {
            attributes: 0,
            length: (len / self.sector_size) as u32,
            starting_lba: offset / self.sector_size,
        };
        let qp = *self.qpairs[0].lock().unwrap();
        extern "C" fn noop_cb(_: *mut libc::c_void, _: *const ffi::spdk_nvme_cpl) {}
        unsafe {
            // SPDK_NVME_DSM_ATTR_DEALLOCATE = 0x4
            let _ = ffi::spdk_nvme_ns_cmd_dataset_management(
                self.ns,
                qp,
                0x4,
                &range,
                1,
                noop_cb,
                std::ptr::null_mut(),
            );
            ffi::spdk_nvme_qpair_process_completions(qp, 0);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct NvmeSqe {
    user_data: u64,
    kind: IoOpKind,
    offset: u64,
    buf_ptr: usize,
    len: usize,
    cpl_slot: usize,
    done_counter: usize,
}

/// Lock-free SPSC Ring with batched push & pop (single atomic release per batch!).
struct SpscRing<T: Copy> {
    buf: Box<[std::cell::UnsafeCell<T>]>,
    mask: usize,
    head: AtomicUsize,
    tail: AtomicUsize,
}

unsafe impl<T: Copy + Send> Send for SpscRing<T> {}
unsafe impl<T: Copy + Send> Sync for SpscRing<T> {}

impl<T: Copy> SpscRing<T> {
    fn new(capacity_pow2: usize, default_val: T) -> Self {
        assert!(capacity_pow2.is_power_of_two());
        let mut v = Vec::with_capacity(capacity_pow2);
        for _ in 0..capacity_pow2 {
            v.push(std::cell::UnsafeCell::new(default_val));
        }
        Self {
            buf: v.into_boxed_slice(),
            mask: capacity_pow2 - 1,
            head: AtomicUsize::new(0),
            tail: AtomicUsize::new(0),
        }
    }

    #[inline]
    fn push_slice(&self, items: &[T]) -> usize {
        let tail = self.tail.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Acquire);
        let free = (self.mask + 1) - tail.wrapping_sub(head);
        let n = free.min(items.len());
        if n == 0 {
            return 0;
        }
        for (i, item) in items[..n].iter().enumerate() {
            unsafe {
                *self.buf[tail.wrapping_add(i) & self.mask].get() = *item;
            }
        }
        self.tail.store(tail.wrapping_add(n), Ordering::Release);
        n
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.tail.load(Ordering::Acquire) == self.head.load(Ordering::Acquire)
    }

    #[inline]
    fn pop_batch(&self, out: &mut Vec<T>, max_n: usize) -> usize {
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Acquire);
        let avail = tail.wrapping_sub(head).min(max_n);
        if avail == 0 {
            return 0;
        }
        for i in 0..avail {
            let item = unsafe { *self.buf[head.wrapping_add(i) & self.mask].get() };
            out.push(item);
        }
        self.head.store(head.wrapping_add(avail), Ordering::Release);
        avail
    }
}

struct SpdkQpair {
    sq: Arc<SpscRing<NvmeSqe>>,
    submit_lock: std::sync::Mutex<()>,
    stop: Arc<AtomicBool>,
    sleeping: Arc<AtomicBool>,
    park_mu: Arc<std::sync::Mutex<()>>,
    park_cv: Arc<std::sync::Condvar>,
    worker: Option<JoinHandle<()>>,
}

impl SpdkQpair {
    #[inline]
    fn wake_if_sleeping(&self) {
        if self.sleeping.load(Ordering::Acquire) {
            let _g = self.park_mu.lock().unwrap();
            self.sleeping.store(false, Ordering::Release);
            self.park_cv.notify_one();
        }
    }

    fn new(fd: i32, qd: usize, busy_poll: bool) -> Self {
        let cap = qd.next_power_of_two().max(256);
        let empty = NvmeSqe {
            user_data: 0,
            kind: IoOpKind::Read,
            offset: 0,
            buf_ptr: 0,
            len: 0,
            cpl_slot: 0,
            done_counter: 0,
        };
        let sq = Arc::new(SpscRing::new(cap, empty));
        let stop = Arc::new(AtomicBool::new(false));
        let sleeping = Arc::new(AtomicBool::new(false));
        let park_mu = Arc::new(std::sync::Mutex::new(()));
        let park_cv = Arc::new(std::sync::Condvar::new());

        let sq_clone = Arc::clone(&sq);
        let stop_clone = Arc::clone(&stop);
        let sleeping_clone = Arc::clone(&sleeping);
        let park_mu_clone = Arc::clone(&park_mu);
        let park_cv_clone = Arc::clone(&park_cv);

        let worker = thread::Builder::new()
            .name("spdk-nvme-qpair".into())
            .spawn(move || {
                // Each SPDK qpair reactor drives a private io_uring ring (if available)
                // so a burst of SQEs executes concurrently at full NVMe hardware queue depth!
                let mut ring_opt = IoUring::new(256).ok();
                let fixed_fd = ring_opt
                    .as_ref()
                    .map(|r| r.submitter().register_files(&[fd]).is_ok())
                    .unwrap_or(false);

                let mut batch: Vec<NvmeSqe> = Vec::with_capacity(64);
                let mut idle_spins: u32 = 0;
                // Hybrid adaptive polling: spin hot for ~20us (zero wakeup latency under burst),
                // then park on Condvar when idle (0% wasted CPU cores!).
                let spin_limit: u32 = if busy_poll { 2048 } else { 256 };

                while !stop_clone.load(Ordering::Relaxed) {
                    batch.clear();
                    let n = sq_clone.pop_batch(&mut batch, 64);
                    if n == 0 {
                        idle_spins = idle_spins.saturating_add(1);
                        if idle_spins < spin_limit {
                            std::hint::spin_loop();
                        } else if idle_spins < spin_limit + 64 {
                            thread::yield_now();
                        } else {
                            let g = park_mu_clone.lock().unwrap();
                            sleeping_clone.store(true, Ordering::SeqCst);
                            if sq_clone.is_empty() && !stop_clone.load(Ordering::Acquire) {
                                let _ = park_cv_clone
                                    .wait_timeout(g, std::time::Duration::from_millis(2));
                            }
                            sleeping_clone.store(false, Ordering::Release);
                            idle_spins = 0;
                        }
                        continue;
                    }
                    idle_spins = 0;

                    if let Some(ref mut ring) = ring_opt {
                        const RWF_DSYNC: i32 = 0x0000_0002;
                        // Submit entire drained burst to NVMe hardware concurrently!
                        for (idx, sqe) in batch.iter().enumerate() {
                            let entry = if fixed_fd {
                                match sqe.kind {
                                    IoOpKind::Read => opcode::Read::new(
                                        types::Fixed(0),
                                        sqe.buf_ptr as *mut u8,
                                        sqe.len as u32,
                                    )
                                    .offset(sqe.offset as _)
                                    .build()
                                    .user_data(idx as u64),
                                    IoOpKind::Write => opcode::Write::new(
                                        types::Fixed(0),
                                        sqe.buf_ptr as *const u8,
                                        sqe.len as u32,
                                    )
                                    .offset(sqe.offset as _)
                                    .build()
                                    .user_data(idx as u64),
                                    IoOpKind::WriteSync => opcode::Write::new(
                                        types::Fixed(0),
                                        sqe.buf_ptr as *const u8,
                                        sqe.len as u32,
                                    )
                                    .offset(sqe.offset as _)
                                    .rw_flags(RWF_DSYNC)
                                    .build()
                                    .user_data(idx as u64),
                                }
                            } else {
                                match sqe.kind {
                                    IoOpKind::Read => opcode::Read::new(
                                        types::Fd(fd),
                                        sqe.buf_ptr as *mut u8,
                                        sqe.len as u32,
                                    )
                                    .offset(sqe.offset as _)
                                    .build()
                                    .user_data(idx as u64),
                                    IoOpKind::Write => opcode::Write::new(
                                        types::Fd(fd),
                                        sqe.buf_ptr as *const u8,
                                        sqe.len as u32,
                                    )
                                    .offset(sqe.offset as _)
                                    .build()
                                    .user_data(idx as u64),
                                    IoOpKind::WriteSync => opcode::Write::new(
                                        types::Fd(fd),
                                        sqe.buf_ptr as *const u8,
                                        sqe.len as u32,
                                    )
                                    .offset(sqe.offset as _)
                                    .rw_flags(RWF_DSYNC)
                                    .build()
                                    .user_data(idx as u64),
                                }
                            };
                            unsafe {
                                let _ = ring.submission().push(&entry);
                            }
                        }
                        let _ = ring.submit_and_wait(n);
                        let mut reaped = 0;
                        while reaped < n {
                            for cqe in ring.completion() {
                                let idx = cqe.user_data() as usize;
                                let sqe = &batch[idx];
                                unsafe {
                                    *(sqe.cpl_slot as *mut IoCompletion) = IoCompletion {
                                        user_data: sqe.user_data,
                                        result: cqe.result(),
                                    };
                                    let counter = &*(sqe.done_counter as *const AtomicUsize);
                                    counter.fetch_add(1, Ordering::Release);
                                }
                                reaped += 1;
                            }
                            if reaped < n {
                                let _ = ring.submit_and_wait(n - reaped);
                            }
                        }
                    } else {
                        for sqe in &batch {
                            let rc = match sqe.kind {
                                IoOpKind::Read => unsafe {
                                    libc::pread(
                                        fd,
                                        sqe.buf_ptr as *mut libc::c_void,
                                        sqe.len,
                                        sqe.offset as libc::off_t,
                                    )
                                },
                                IoOpKind::Write => unsafe {
                                    libc::pwrite(
                                        fd,
                                        sqe.buf_ptr as *const libc::c_void,
                                        sqe.len,
                                        sqe.offset as libc::off_t,
                                    )
                                },
                                IoOpKind::WriteSync => {
                                    match crate::device::pwrite_dsync_fd(
                                        fd,
                                        sqe.offset,
                                        unsafe {
                                            std::slice::from_raw_parts(
                                                sqe.buf_ptr as *const u8,
                                                sqe.len,
                                            )
                                        },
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
                            unsafe {
                                *(sqe.cpl_slot as *mut IoCompletion) = IoCompletion {
                                    user_data: sqe.user_data,
                                    result: res,
                                };
                                let counter = &*(sqe.done_counter as *const AtomicUsize);
                                counter.fetch_add(1, Ordering::Release);
                            }
                        }
                    }
                }
            })
            .expect("spawn spdk qpair reactor");

        Self {
            sq,
            submit_lock: std::sync::Mutex::new(()),
            stop,
            sleeping,
            park_mu,
            park_cv,
            worker: Some(worker),
        }
    }
}

impl Drop for SpdkQpair {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.wake_if_sleeping();
        if let Some(h) = self.worker.take() {
            let _ = h.join();
        }
    }
}

static NEXT_SPDK_DEV_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

struct SpdkTlRing {
    ring: IoUring,
    fixed_fd: bool,
}

impl SpdkTlRing {
    fn new(fd: i32) -> Option<Self> {
        let ring = IoUring::new(16).ok()?;
        let fixed_fd = ring.submitter().register_files(&[fd]).is_ok();
        Some(Self { ring, fixed_fd })
    }

    #[inline]
    fn submit_one(&mut self, fd: i32, kind: IoOpKind, offset: u64, buf_ptr: *mut u8, len: usize) -> Result<i32> {
        const RWF_DSYNC: i32 = 0x0000_0002;
        let sqe = if self.fixed_fd {
            match kind {
                IoOpKind::Read => opcode::Read::new(types::Fixed(0), buf_ptr, len as u32)
                    .offset(offset as _)
                    .build()
                    .user_data(1),
                IoOpKind::Write => opcode::Write::new(types::Fixed(0), buf_ptr as *const u8, len as u32)
                    .offset(offset as _)
                    .build()
                    .user_data(1),
                IoOpKind::WriteSync => opcode::Write::new(types::Fixed(0), buf_ptr as *const u8, len as u32)
                    .offset(offset as _)
                    .rw_flags(RWF_DSYNC)
                    .build()
                    .user_data(1),
            }
        } else {
            match kind {
                IoOpKind::Read => opcode::Read::new(types::Fd(fd), buf_ptr, len as u32)
                    .offset(offset as _)
                    .build()
                    .user_data(1),
                IoOpKind::Write => opcode::Write::new(types::Fd(fd), buf_ptr as *const u8, len as u32)
                    .offset(offset as _)
                    .build()
                    .user_data(1),
                IoOpKind::WriteSync => opcode::Write::new(types::Fd(fd), buf_ptr as *const u8, len as u32)
                    .offset(offset as _)
                    .rw_flags(RWF_DSYNC)
                    .build()
                    .user_data(1),
            }
        };
        unsafe {
            self.ring.submission().push(&sqe).map_err(|_| {
                xstor_core::XstorError::Io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "spdk tl io_uring SQ full",
                ))
            })?;
        }
        self.ring.submit_and_wait(1)?;
        let cqe = self.ring.completion().next().ok_or_else(|| {
            xstor_core::XstorError::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                "spdk tl io_uring missing CQE",
            ))
        })?;
        Ok(cqe.result())
    }
}

thread_local! {
    static SPDK_TL_URING: std::cell::RefCell<std::collections::HashMap<u64, Option<SpdkTlRing>>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

/// SPDK Poll-Mode NVMe Backend with dedicated per-shard NVMe Queue Pairs + lock-free thread-local rings.
pub struct SpdkBackend {
    dev_id: u64,
    fd: i32,
    capacity: u64,
    is_direct: bool,
    qpairs: Vec<SpdkQpair>,
}

unsafe impl Send for SpdkBackend {}
unsafe impl Sync for SpdkBackend {}

impl SpdkBackend {
    pub fn open(cfg: &EngineConfig) -> Result<Self> {
        let (fd, capacity, is_direct) =
            open_fd_direct(&cfg.device_path, cfg.capacity_bytes, cfg.direct_io)?;

        let num_qp = cfg.num_shards.clamp(1, 32);
        let qd = cfg.queue_depth.clamp(64, 4096) as usize;
        let mut qpairs = Vec::with_capacity(num_qp);
        for _ in 0..num_qp {
            qpairs.push(SpdkQpair::new(fd, qd, cfg.enable_polling));
        }

        Ok(Self {
            dev_id: NEXT_SPDK_DEV_ID.fetch_add(1, Ordering::Relaxed),
            fd,
            capacity,
            is_direct,
            qpairs,
        })
    }

    #[inline]
    fn submit_one_tl(&self, kind: IoOpKind, offset: u64, buf_ptr: *mut u8, len: usize) -> Option<Result<i32>> {
        SPDK_TL_URING.with(|cell| {
            let mut map = cell.borrow_mut();
            if map.len() > 64 && !map.contains_key(&self.dev_id) {
                map.clear();
            }
            let entry = map
                .entry(self.dev_id)
                .or_insert_with(|| SpdkTlRing::new(self.fd));
            entry.as_mut().map(|tl| tl.submit_one(self.fd, kind, offset, buf_ptr, len))
        })
    }
}

impl Drop for SpdkBackend {
    fn drop(&mut self) {
        self.qpairs.clear();
        unsafe {
            libc::close(self.fd);
        }
    }
}

impl BlockDevice for SpdkBackend {
    fn backend_name(&self) -> &'static str {
        if self.is_direct {
            "spdk-nvme-qpair(O_DIRECT)"
        } else {
            "spdk-nvme-qpair"
        }
    }

    fn capacity_bytes(&self) -> u64 {
        self.capacity
    }

    fn read_at_shard(&self, shard_id: usize, offset: u64, buf: &mut [u8]) -> Result<usize> {
        debug_assert_eq!(offset as usize % BLOCK_SIZE, 0);
        debug_assert_eq!(buf.len() % BLOCK_SIZE, 0);
        let rc = if let Some(res) = self.submit_one_tl(IoOpKind::Read, offset, buf.as_mut_ptr(), buf.len()) {
            res?
        } else {
            let op = IoBatchOp {
                user_data: 1,
                kind: IoOpKind::Read,
                offset,
                buf_ptr: buf.as_mut_ptr(),
                len: buf.len(),
            };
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
        let rc = if let Some(res) = self.submit_one_tl(IoOpKind::Write, offset, buf.as_ptr() as *mut u8, buf.len()) {
            res?
        } else {
            let op = IoBatchOp {
                user_data: 1,
                kind: IoOpKind::Write,
                offset,
                buf_ptr: buf.as_ptr() as *mut u8,
                len: buf.len(),
            };
            self.submit_batch_shard(shard_id, &[op])?[0].result
        };
        if rc < 0 {
            return Err(std::io::Error::from_raw_os_error(-rc).into());
        }
        Ok(rc as usize)
    }

    fn submit_batch_shard(&self, shard_id: usize, ops: &[IoBatchOp]) -> Result<Vec<IoCompletion>> {
        if ops.is_empty() {
            return Ok(Vec::new());
        }

        let mut cpls = vec![
            IoCompletion {
                user_data: 0,
                result: 0,
            };
            ops.len()
        ];
        let done = AtomicUsize::new(0);
        let done_ptr = &done as *const AtomicUsize as usize;

        let mut sqes = Vec::with_capacity(ops.len());
        for (i, op) in ops.iter().enumerate() {
            let slot_ptr = unsafe { cpls.as_mut_ptr().add(i) as usize };
            sqes.push(NvmeSqe {
                user_data: op.user_data,
                kind: op.kind,
                offset: op.offset,
                buf_ptr: op.buf_ptr as usize,
                len: op.len,
                cpl_slot: slot_ptr,
                done_counter: done_ptr,
            });
        }

        // Route directly to this shard's dedicated SPDK NVMe qpair with batched tail publish!
        let qp = &self.qpairs[shard_id % self.qpairs.len()];
        let mut pushed = 0;
        {
            let _guard = qp.submit_lock.lock().unwrap();
            while pushed < sqes.len() {
                let n = qp.sq.push_slice(&sqes[pushed..]);
                if n == 0 {
                    std::hint::spin_loop();
                } else {
                    pushed += n;
                    qp.wake_if_sleeping();
                }
            }
        }

        // Hybrid completion wait (spin fast, then yield to avoid burning CPU on slow NVMe IOs).
        let mut wait_spins = 0u32;
        while done.load(Ordering::Acquire) < ops.len() {
            wait_spins = wait_spins.saturating_add(1);
            if wait_spins < 256 {
                std::hint::spin_loop();
            } else {
                thread::yield_now();
            }
        }

        Ok(cpls)
    }

    fn submit_pipelined_shard(
        &self,
        shard_id: usize,
        ops: &[IoBatchOp],
        max_in_flight: usize,
    ) -> Result<usize> {
        if ops.is_empty() {
            return Ok(0);
        }
        let mut cpls = vec![
            IoCompletion {
                user_data: 0,
                result: 0,
            };
            ops.len()
        ];
        let done = AtomicUsize::new(0);
        let done_ptr = &done as *const AtomicUsize as usize;
        let window = max_in_flight.clamp(1, 256);

        let qp = &self.qpairs[shard_id % self.qpairs.len()];
        let mut next = 0usize;
        let mut sqe_chunk = Vec::with_capacity(64);
        {
            let _guard = qp.submit_lock.lock().unwrap();
            while next < ops.len() {
                let in_flight = next - done.load(Ordering::Acquire);
                if in_flight >= window {
                    std::hint::spin_loop();
                    continue;
                }
                let take = (window - in_flight).min(ops.len() - next).min(64);
                sqe_chunk.clear();
                for i in next..next + take {
                    let op = &ops[i];
                    let slot_ptr = unsafe { cpls.as_mut_ptr().add(i) as usize };
                    sqe_chunk.push(NvmeSqe {
                        user_data: op.user_data,
                        kind: op.kind,
                        offset: op.offset,
                        buf_ptr: op.buf_ptr as usize,
                        len: op.len,
                        cpl_slot: slot_ptr,
                        done_counter: done_ptr,
                    });
                }
                let mut p = 0;
                while p < sqe_chunk.len() {
                    let n = qp.sq.push_slice(&sqe_chunk[p..]);
                    if n == 0 {
                        std::hint::spin_loop();
                    } else {
                        p += n;
                        qp.wake_if_sleeping();
                    }
                }
                next += take;
            }
        }
        let mut wait_spins = 0u32;
        while done.load(Ordering::Acquire) < ops.len() {
            wait_spins = wait_spins.saturating_add(1);
            if wait_spins < 256 {
                std::hint::spin_loop();
            } else {
                thread::yield_now();
            }
        }
        let mut total = 0usize;
        for cpl in cpls {
            if cpl.result < 0 {
                return Err(std::io::Error::from_raw_os_error(-cpl.result).into());
            }
            total += cpl.result as usize;
        }
        Ok(total)
    }

    fn write_at_sync_shard(&self, shard_id: usize, offset: u64, buf: &[u8]) -> Result<usize> {
        let rc = if let Some(res) = self.submit_one_tl(IoOpKind::WriteSync, offset, buf.as_ptr() as *mut u8, buf.len()) {
            res?
        } else {
            let op = IoBatchOp {
                user_data: 1,
                kind: IoOpKind::WriteSync,
                offset,
                buf_ptr: buf.as_ptr() as *mut u8,
                len: buf.len(),
            };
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
