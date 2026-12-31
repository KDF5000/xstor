//! Zero-Copy Physical-Address-Aware DMA Buffer & Callback IoVec (`zcopy`).
//!
//! 100% open-source Rust equivalent of DPDK mbuf / Tarzan `iov_phys + iov_done` zero-copy semantics:
//! - Buffers are 4KiB-aligned (`AlignedBuf`) and pooled in a lock-free/mutex size-classed pool.
//! - Each `ZeroCopyBuf` carries a `phys_addr: u64` (0 for standard user-space DMA/io_uring, or the
//!   physical DMA address returned by `spdk_dma_zmalloc` / `AF_XDP UMEM` / `DPDK rte_mempool`).
//! - Dropping a `ZeroCopyBuf` automatically returns it to its owning `ZeroCopyPool` (RAII), enabling
//!   true zero-copy handoff from NIC RX -> NVMe DMA Write -> Pool Return without any `memcpy`!

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex};

use xstor_core::AlignedBuf;

/// RAII pooled 4KiB-aligned DMA buffer carrying optional physical DMA address.
pub struct ZeroCopyBuf {
    buf: Option<AlignedBuf>,
    phys_addr: u64,
    data_len: usize,
    pool: Option<Arc<ZeroCopyPool>>,
}

unsafe impl Send for ZeroCopyBuf {}
unsafe impl Sync for ZeroCopyBuf {}

impl ZeroCopyBuf {
    /// Allocate a standalone (non-pooled) 4KiB-aligned zero-copy buffer.
    pub fn alloc_standalone(min_cap: usize) -> Self {
        Self {
            buf: Some(AlignedBuf::new(min_cap)),
            phys_addr: 0,
            data_len: 0,
            pool: None,
        }
    }

    #[inline]
    pub fn phys_addr(&self) -> u64 {
        self.phys_addr
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.buf.as_ref().map(|b| b.capacity()).unwrap_or(0)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.data_len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.data_len == 0
    }

    #[inline]
    pub fn set_len(&mut self, len: usize) {
        debug_assert!(len <= self.capacity());
        self.data_len = len;
    }

    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.buf.as_ref().unwrap().as_ptr()
    }

    #[inline]
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.buf.as_mut().unwrap().as_mut_ptr()
    }

    /// Expose the full writable backing slice up to `capacity()`.
    #[inline]
    pub fn spare_mut(&mut self) -> &mut [u8] {
        self.buf.as_mut().unwrap().as_mut_slice()
    }

    /// Copy `src` into the DMA buffer and update `len`.
    #[inline]
    pub fn copy_from(&mut self, src: &[u8]) {
        assert!(src.len() <= self.capacity());
        self.buf.as_mut().unwrap().as_mut_slice()[..src.len()].copy_from_slice(src);
        self.data_len = src.len();
    }
}

impl Deref for ZeroCopyBuf {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        &self.buf.as_ref().unwrap().as_slice()[..self.data_len]
    }
}

impl DerefMut for ZeroCopyBuf {
    #[inline]
    fn deref_mut(&mut self) -> &mut [u8] {
        let len = self.data_len;
        &mut self.buf.as_mut().unwrap().as_mut_slice()[..len]
    }
}

impl Drop for ZeroCopyBuf {
    fn drop(&mut self) {
        if let (Some(pool), Some(buf)) = (self.pool.take(), self.buf.take()) {
            pool.release(buf);
        }
    }
}

/// Fixed-size 4KiB-aligned DMA buffer pool shared between the uTCP network layer and NVMe storage.
pub struct ZeroCopyPool {
    buf_size: usize,
    max_cached: usize,
    free_list: Mutex<Vec<AlignedBuf>>,
}

impl ZeroCopyPool {
    /// Create a new pool with pre-warmed `prealloc` buffers of `buf_size` bytes (4KiB-aligned).
    pub fn new(buf_size: usize, prealloc: usize, max_cached: usize) -> Arc<Self> {
        let mut list = Vec::with_capacity(prealloc.min(max_cached));
        for _ in 0..prealloc.min(max_cached) {
            list.push(AlignedBuf::new(buf_size));
        }
        Arc::new(Self {
            buf_size,
            max_cached,
            free_list: Mutex::new(list),
        })
    }

    /// Borrow a DMA-aligned buffer from the pool (zero syscalls / zero heap alloc on cache hit).
    #[inline]
    pub fn acquire(self: &Arc<Self>) -> ZeroCopyBuf {
        let buf = self
            .free_list
            .lock()
            .unwrap()
            .pop()
            .unwrap_or_else(|| AlignedBuf::new(self.buf_size));
        ZeroCopyBuf {
            buf: Some(buf),
            phys_addr: 0,
            data_len: 0,
            pool: Some(Arc::clone(self)),
        }
    }

    #[inline]
    fn release(&self, buf: AlignedBuf) {
        let mut g = self.free_list.lock().unwrap();
        if g.len() < self.max_cached {
            g.push(buf);
        }
    }

    pub fn cached_count(&self) -> usize {
        self.free_list.lock().unwrap().len()
    }
}

/// Callback-driven zero-copy I/O descriptor (safe Rust equivalent of `tarzan_iovec`).
pub struct ZeroCopyIoVec {
    pub buf: ZeroCopyBuf,
    pub on_done: Option<Box<dyn FnOnce(ZeroCopyBuf) + Send>>,
}

impl ZeroCopyIoVec {
    pub fn new(buf: ZeroCopyBuf, on_done: Option<Box<dyn FnOnce(ZeroCopyBuf) + Send>>) -> Self {
        Self { buf, on_done }
    }

    /// Complete the zero-copy transfer and invoke the completion callback (or return `buf` to pool).
    pub fn complete(self) {
        if let Some(cb) = self.on_done {
            cb(self.buf);
        }
        // Otherwise `self.buf` drops and automatically returns to `ZeroCopyPool`.
    }
}
