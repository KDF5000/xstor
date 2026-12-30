use std::sync::atomic::{AtomicU64, Ordering};

/// Fixed-bucket logarithmic latency histogram in microseconds (0..~16 seconds).
/// Lock-free recording for hot-path I/O latency tracking.
pub struct LatencyHistogram {
    /// 64 buckets: bucket `i` covers `[2^(i-1), 2^i)` us (bucket 0 is `< 1us`).
    buckets: [AtomicU64; 64],
    count: AtomicU64,
    sum_us: AtomicU64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    pub fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_us: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn record_us(&self, latency_us: u64) {
        let bucket = if latency_us == 0 {
            0
        } else {
            (64 - latency_us.leading_zeros()).min(63) as usize
        };
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(latency_us, Ordering::Relaxed);
    }

    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    pub fn mean_us(&self) -> f64 {
        let c = self.count();
        if c == 0 {
            0.0
        } else {
            self.sum_us.load(Ordering::Relaxed) as f64 / c as f64
        }
    }

    /// Estimate percentile `p` in `(0.0, 1.0]` (e.g., 0.99 for P99) in microseconds.
    pub fn percentile_us(&self, p: f64) -> u64 {
        let total = self.count();
        if total == 0 {
            return 0;
        }
        let target = ((total as f64) * p).ceil() as u64;
        let mut acc = 0u64;
        for (i, b) in self.buckets.iter().enumerate() {
            acc += b.load(Ordering::Relaxed);
            if acc >= target {
                return if i == 0 { 1 } else { 1u64 << (i - 1) };
            }
        }
        0
    }
}

/// Global lock-free engine metrics.
#[derive(Default)]
pub struct EngineMetrics {
    pub small_reads: AtomicU64,
    pub small_writes: AtomicU64,
    pub large_reads: AtomicU64,
    pub large_writes: AtomicU64,
    pub bytes_read: AtomicU64,
    pub bytes_written: AtomicU64,
    pub trim_blocks: AtomicU64,
    pub wal_commits: AtomicU64,
    pub small_io_latency: LatencyHistogram,
    pub large_io_latency: LatencyHistogram,
}

impl EngineMetrics {
    pub fn new() -> Self {
        Self::default()
    }
}
