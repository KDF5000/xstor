//! Shared-Nothing Thread-Per-Core Inline Reactor (`InlineReactor`).
//!
//! Co-schedules **uTCP Network RX/TX Polling** and **NVMe/SPDK Storage CQ Polling** on the exact
//! same pinned CPU core without any cross-thread locks or memory copies:
//! ```text
//!   NIC RX (AF_XDP / DPDK / recvmmsg) -> ZeroCopyBuf (phys_addr)
//!       -> Inline Storage Submit (spdk_nvme_ns_cmd_write / io_uring SQE)
//!       -> Inline CQ Poll (spdk_nvme_qpair_process_completions)
//!       -> ZeroCopyBuf auto-returns to ZeroCopyPool on Drop!
//! ```

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::zcopy::ZeroCopyBuf;

/// Non-blocking storage completion poller (implemented by SPDK `qpair` or `io_uring` CQ).
pub trait StoragePoller: Send {
    /// Submit a zero-copy write directly from a network-owned `ZeroCopyBuf` (0 memcpy).
    fn submit_zcopy_write(&mut self, lba: u64, buf: ZeroCopyBuf) -> xstor_core::Result<()>;

    /// Poll hardware/kernel completion queue; returns number of completions processed.
    fn poll_completions(&mut self, max_cqe: usize) -> usize;
}

/// Non-blocking network poller (implemented by `UtcpStream` / `AF_XDP` / `DPDK` worker).
pub trait NetworkPoller: Send {
    /// Drain RX burst & flush TX burst; returns number of packets/events processed.
    fn poll_network(&mut self, max_burst: usize) -> usize;
}

/// Per-core execution metrics for the shared-nothing inline reactor.
#[derive(Default)]
pub struct ReactorStats {
    pub ticks: AtomicU64,
    pub net_events: AtomicU64,
    pub storage_completions: AtomicU64,
}

/// Shared-Nothing Thread-Per-Core Reactor running network + storage pollers inline on 1 core.
pub struct InlineReactor<N: NetworkPoller, S: StoragePoller> {
    core_id: usize,
    net: N,
    storage: S,
    stop: Arc<AtomicBool>,
    stats: Arc<ReactorStats>,
}

impl<N: NetworkPoller, S: StoragePoller> InlineReactor<N, S> {
    pub fn new(core_id: usize, net: N, storage: S, stop: Arc<AtomicBool>) -> Self {
        Self {
            core_id,
            net,
            storage,
            stop,
            stats: Arc::new(ReactorStats::default()),
        }
    }

    pub fn stats(&self) -> Arc<ReactorStats> {
        Arc::clone(&self.stats)
    }

    /// Pin current OS thread to `self.core_id` (best-effort on Linux).
    #[cfg(target_os = "linux")]
    pub fn pin_to_core(&self) {
        unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_ZERO(&mut set);
            libc::CPU_SET(self.core_id % 1024, &mut set);
            libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        }
    }

    #[cfg(not(target_os = "linux"))]
    pub fn pin_to_core(&self) {}

    /// Execute one combined network + storage poll tick (completely lock-free on this core!).
    #[inline]
    pub fn poll_once(&mut self, max_burst: usize) -> usize {
        self.stats.ticks.fetch_add(1, Ordering::Relaxed);
        let n = self.net.poll_network(max_burst);
        if n > 0 {
            self.stats.net_events.fetch_add(n as u64, Ordering::Relaxed);
        }
        let s = self.storage.poll_completions(max_burst);
        if s > 0 {
            self.stats
                .storage_completions
                .fetch_add(s as u64, Ordering::Relaxed);
        }
        n + s
    }

    /// Run the adaptive poll loop until `stop` is signaled (busy-polls under load, yields when idle).
    pub fn run_loop(&mut self, max_burst: usize, busy_poll_only: bool) {
        self.pin_to_core();
        let mut idle_ticks: u32 = 0;
        while !self.stop.load(Ordering::Relaxed) {
            let work = self.poll_once(max_burst);
            if work > 0 {
                idle_ticks = 0;
            } else if busy_poll_only || idle_ticks < 256 {
                idle_ticks = idle_ticks.saturating_add(1);
                std::hint::spin_loop();
            } else {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
    }

    pub fn parts_mut(&mut self) -> (&mut N, &mut S) {
        (&mut self.net, &mut self.storage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zcopy::ZeroCopyPool;
    use std::collections::VecDeque;

    struct MockStorage {
        inflight: VecDeque<(u64, ZeroCopyBuf)>,
        bytes_written: usize,
    }

    impl StoragePoller for MockStorage {
        fn submit_zcopy_write(&mut self, lba: u64, buf: ZeroCopyBuf) -> xstor_core::Result<()> {
            self.inflight.push_back((lba, buf));
            Ok(())
        }

        fn poll_completions(&mut self, max_cqe: usize) -> usize {
            let mut done = 0;
            while done < max_cqe {
                if let Some((_lba, buf)) = self.inflight.pop_front() {
                    self.bytes_written += buf.len();
                    // `buf` drops here -> returns directly to `ZeroCopyPool` with 0 copies!
                    done += 1;
                } else {
                    break;
                }
            }
            done
        }
    }

    struct MockNet {
        rx_ready: usize,
    }

    impl NetworkPoller for MockNet {
        fn poll_network(&mut self, max_burst: usize) -> usize {
            let take = self.rx_ready.min(max_burst);
            self.rx_ready -= take;
            take
        }
    }

    #[test]
    fn test_inline_reactor_zero_copy_handoff_and_pool_recycle() {
        let pool = ZeroCopyPool::new(4096, 4, 8);
        assert_eq!(pool.cached_count(), 4);

        let stop = Arc::new(AtomicBool::new(false));
        let mut reactor = InlineReactor::new(
            0,
            MockNet { rx_ready: 2 },
            MockStorage {
                inflight: VecDeque::new(),
                bytes_written: 0,
            },
            stop,
        );

        // Borrow 2 DMA buffers from pool, simulate NIC RX -> zero-copy submit to NVMe storage.
        let mut b1 = pool.acquire();
        b1.copy_from(b"xstor-zero-copy-payload-1");
        let ptr1 = b1.as_ptr();
        let mut b2 = pool.acquire();
        b2.copy_from(b"xstor-zero-copy-payload-2");
        assert_eq!(pool.cached_count(), 2);

        let (_, storage) = reactor.parts_mut();
        storage.submit_zcopy_write(0, b1).unwrap();
        storage.submit_zcopy_write(1, b2).unwrap();

        // Single inline reactor tick processes BOTH network events and storage CQ completions!
        let processed = reactor.poll_once(16);
        assert_eq!(processed, 4);
        assert_eq!(pool.cached_count(), 4); // Both buffers recycled back to pool!

        // Re-acquiring should reuse the exact same DMA-aligned memory (0 heap allocation).
        let b3 = pool.acquire();
        let b4 = pool.acquire();
        assert!(b3.as_ptr() == ptr1 || b4.as_ptr() == ptr1);
    }
}
