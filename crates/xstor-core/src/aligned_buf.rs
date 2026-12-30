use std::alloc::{alloc_zeroed, dealloc, Layout};
use std::ptr::NonNull;
use std::slice;
use std::sync::Mutex;

use crate::types::{align_up, BLOCK_SIZE};

/// 4KiB DMA-aligned buffer suitable for NVMe `O_DIRECT`, `io_uring` fixed buffers,
/// and SPDK DMA scatter-gather lists.
pub struct AlignedBuf {
    ptr: NonNull<u8>,
    layout: Layout,
    len: usize,
}

unsafe impl Send for AlignedBuf {}
unsafe impl Sync for AlignedBuf {}

impl AlignedBuf {
    /// Allocate a zeroed buffer whose capacity is rounded up to a 4KiB multiple
    /// and aligned to 4KiB.
    pub fn new(min_capacity: usize) -> Self {
        let cap = align_up(min_capacity.max(BLOCK_SIZE), BLOCK_SIZE);
        let layout = Layout::from_size_align(cap, BLOCK_SIZE).expect("valid 4KiB DMA layout");
        let raw = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(raw).expect("DMA aligned allocation failed");
        Self {
            ptr,
            layout,
            len: cap,
        }
    }

    /// Create an aligned buffer populated from `data`, zero-padded to a 4KiB boundary.
    pub fn from_slice_padded(data: &[u8]) -> Self {
        let mut buf = Self::new(data.len());
        buf.as_mut_slice()[..data.len()].copy_from_slice(data);
        // Remaining bytes in the tail block are already zeroed.
        buf
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.layout.size()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn set_len(&mut self, new_len: usize) {
        assert!(new_len <= self.capacity(), "len exceeds AlignedBuf capacity");
        self.len = new_len;
    }

    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }

    #[inline]
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        unsafe { slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }

    #[inline]
    pub fn zero_tail(&mut self, from: usize) {
        let cap = self.capacity();
        if from < cap {
            unsafe {
                std::ptr::write_bytes(self.ptr.as_ptr().add(from), 0, cap - from);
            }
        }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        unsafe {
            dealloc(self.ptr.as_ptr(), self.layout);
        }
    }
}

/// Size-classed DMA buffer pool to eliminate heap allocations on NVMe hot paths.
/// Size classes: 4 KiB, 16 KiB, 64 KiB, 128 KiB, 256 KiB, 1 MiB.
pub struct DmaBufPool {
    classes: [Mutex<Vec<AlignedBuf>>; 6],
    max_per_class: usize,
}

const POOL_SIZES: [usize; 6] = [
    4 * 1024,
    16 * 1024,
    64 * 1024,
    128 * 1024,
    256 * 1024,
    1024 * 1024,
];

impl DmaBufPool {
    pub fn new(max_per_class: usize) -> Self {
        Self {
            classes: [
                Mutex::new(Vec::with_capacity(max_per_class)),
                Mutex::new(Vec::with_capacity(max_per_class)),
                Mutex::new(Vec::with_capacity(max_per_class)),
                Mutex::new(Vec::with_capacity(max_per_class)),
                Mutex::new(Vec::with_capacity(max_per_class)),
                Mutex::new(Vec::with_capacity(max_per_class)),
            ],
            max_per_class,
        }
    }

    fn class_index(size: usize) -> Option<usize> {
        POOL_SIZES.iter().position(|&s| size <= s)
    }

    /// Acquire a 4KiB-aligned buffer of at least `min_size` bytes.
    pub fn acquire(&self, min_size: usize) -> AlignedBuf {
        let aligned = align_up(min_size.max(BLOCK_SIZE), BLOCK_SIZE);
        if let Some(idx) = Self::class_index(aligned) {
            if let Some(mut buf) = self.classes[idx].lock().unwrap().pop() {
                buf.set_len(aligned);
                return buf;
            }
            let mut buf = AlignedBuf::new(POOL_SIZES[idx]);
            buf.set_len(aligned);
            buf
        } else {
            AlignedBuf::new(aligned)
        }
    }

    /// Return a buffer to the pool for reuse.
    pub fn release(&self, buf: AlignedBuf) {
        let cap = buf.capacity();
        if let Some(idx) = POOL_SIZES.iter().position(|&s| s == cap) {
            let mut pool = self.classes[idx].lock().unwrap();
            if pool.len() < self.max_per_class {
                pool.push(buf);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_aligned_buf_4k_alignment() {
        let buf = AlignedBuf::new(100);
        assert_eq!(buf.capacity(), BLOCK_SIZE);
        assert_eq!((buf.as_ptr() as usize) % BLOCK_SIZE, 0);

        let pool = DmaBufPool::new(4);
        let b1 = pool.acquire(8192);
        assert_eq!((b1.as_ptr() as usize) % BLOCK_SIZE, 0);
        assert_eq!(b1.len(), 8192);
        let ptr = b1.as_ptr() as usize;
        pool.release(b1);
        let b2 = pool.acquire(16384);
        assert_eq!(b2.as_ptr() as usize, ptr);
    }
}
