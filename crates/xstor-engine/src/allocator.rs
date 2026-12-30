use std::collections::BTreeMap;

use xstor_core::{Lba, Result, XstorError};

/// Which NVMe data arena an extent belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArenaKind {
    SmallSlab,
    LargeExtent,
}

/// Free-extent range allocator with automatic adjacent-extent coalescing.
///
/// Uses dual maps:
/// - `by_start: BTreeMap<Lba, u64>` for O(log N) neighbor coalescing on free.
/// - `by_len: BTreeMap<(u64, Lba), ()>` for O(log N) best-fit allocation (minimizes fragmentation).
struct FreeExtentMap {
    by_start: BTreeMap<Lba, u64>,
    by_len: BTreeMap<(u64, Lba), ()>,
    free_blocks: u64,
    total_blocks: u64,
}

impl FreeExtentMap {
    fn new(start_lba: Lba, total_blocks: u64) -> Self {
        let mut by_start = BTreeMap::new();
        let mut by_len = BTreeMap::new();
        if total_blocks > 0 {
            by_start.insert(start_lba, total_blocks);
            by_len.insert((total_blocks, start_lba), ());
        }
        Self {
            by_start,
            by_len,
            free_blocks: total_blocks,
            total_blocks,
        }
    }

    /// Best-fit allocation of `count` contiguous 4KiB blocks.
    fn alloc(&mut self, count: u64) -> Option<Lba> {
        if count == 0 || count > self.free_blocks {
            return None;
        }
        let (&(len, start), _) = self.by_len.range((count, 0)..).next()?;
        self.by_len.remove(&(len, start));
        self.by_start.remove(&start);

        if len > count {
            let rem_start = start + count;
            let rem_len = len - count;
            self.by_start.insert(rem_start, rem_len);
            self.by_len.insert((rem_len, rem_start), ());
        }
        self.free_blocks -= count;
        Some(start)
    }

    /// Mark an already-allocated extent `[start, start + count)` as used (during WAL replay).
    fn reserve_exact(&mut self, start: Lba, count: u64) {
        if count == 0 {
            return;
        }
        let end = start + count;
        // Find the free range containing `start`.
        let found = self
            .by_start
            .range(..=start)
            .next_back()
            .map(|(&s, &l)| (s, l));

        if let Some((rs, rl)) = found {
            let re = rs + rl;
            if start >= rs && end <= re {
                self.by_start.remove(&rs);
                self.by_len.remove(&(rl, rs));
                if start > rs {
                    let left_len = start - rs;
                    self.by_start.insert(rs, left_len);
                    self.by_len.insert((left_len, rs), ());
                }
                if end < re {
                    let right_len = re - end;
                    self.by_start.insert(end, right_len);
                    self.by_len.insert((right_len, end), ());
                }
                self.free_blocks = self.free_blocks.saturating_sub(count);
            }
        }
    }

    /// Return `[start, start + count)` to the free map, coalescing with left/right neighbors.
    fn free(&mut self, mut start: Lba, mut count: u64) {
        if count == 0 {
            return;
        }
        // Coalesce with predecessor.
        if let Some((&prev_s, &prev_l)) = self.by_start.range(..start).next_back() {
            if prev_s + prev_l == start {
                self.by_start.remove(&prev_s);
                self.by_len.remove(&(prev_l, prev_s));
                start = prev_s;
                count += prev_l;
            }
        }
        // Coalesce with successor.
        let end = start + count;
        if let Some(&next_l) = self.by_start.get(&end) {
            self.by_start.remove(&end);
            self.by_len.remove(&(next_l, end));
            count += next_l;
        }

        self.by_start.insert(start, count);
        self.by_len.insert((count, start), ());
        self.free_blocks = (self.free_blocks + count).min(self.total_blocks);
    }
}

/// Dual-Arena NVMe Space Allocator:
/// - `SmallSlab` arena: isolates small random writes (4KiB–64KiB) so they never fragment
///   contiguous large-IO regions.
/// - `LargeExtent` arena: allocates large contiguous LBA extents (> 64KiB) for maximum
///   sequential NVMe bandwidth and minimal FTL write amplification.
pub struct SpaceAllocator {
    small_arena: FreeExtentMap,
    large_arena: FreeExtentMap,
}

impl SpaceAllocator {
    pub fn new(
        small_start: Lba,
        small_blocks: u64,
        large_start: Lba,
        large_blocks: u64,
    ) -> Self {
        Self {
            small_arena: FreeExtentMap::new(small_start, small_blocks),
            large_arena: FreeExtentMap::new(large_start, large_blocks),
        }
    }

    /// Allocate `blocks` contiguous 4KiB blocks from the preferred arena,
    /// falling back to the alternate arena if the preferred arena is full.
    pub fn allocate(&mut self, blocks: u64, preferred: ArenaKind) -> Result<(Lba, ArenaKind)> {
        match preferred {
            ArenaKind::SmallSlab => {
                if let Some(lba) = self.small_arena.alloc(blocks) {
                    Ok((lba, ArenaKind::SmallSlab))
                } else if let Some(lba) = self.large_arena.alloc(blocks) {
                    Ok((lba, ArenaKind::LargeExtent))
                } else {
                    Err(XstorError::OutOfSpace {
                        requested_blocks: blocks,
                    })
                }
            }
            ArenaKind::LargeExtent => {
                if let Some(lba) = self.large_arena.alloc(blocks) {
                    Ok((lba, ArenaKind::LargeExtent))
                } else if let Some(lba) = self.small_arena.alloc(blocks) {
                    Ok((lba, ArenaKind::SmallSlab))
                } else {
                    Err(XstorError::OutOfSpace {
                        requested_blocks: blocks,
                    })
                }
            }
        }
    }

    /// Reserve an extent during WAL crash recovery.
    pub fn reserve_recovered(&mut self, lba: Lba, blocks: u64, is_small_slab: bool) {
        if is_small_slab {
            self.small_arena.reserve_exact(lba, blocks);
        } else {
            self.large_arena.reserve_exact(lba, blocks);
        }
    }

    /// Free an extent back to its owning arena (with neighbor coalescing).
    pub fn free(&mut self, lba: Lba, blocks: u64, is_small_slab: bool) {
        if is_small_slab {
            self.small_arena.free(lba, blocks);
        } else {
            self.large_arena.free(lba, blocks);
        }
    }

    pub fn free_blocks(&self) -> u64 {
        self.small_arena.free_blocks + self.large_arena.free_blocks
    }

    pub fn total_blocks(&self) -> u64 {
        self.small_arena.total_blocks + self.large_arena.total_blocks
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_allocator_coalesce_and_best_fit() {
        let mut alloc = SpaceAllocator::new(100, 100, 200, 1000);
        let (a, k1) = alloc.allocate(10, ArenaKind::SmallSlab).unwrap();
        assert_eq!(a, 100);
        assert_eq!(k1, ArenaKind::SmallSlab);
        let (b, _) = alloc.allocate(20, ArenaKind::SmallSlab).unwrap();
        assert_eq!(b, 110);
        alloc.free(a, 10, true);
        alloc.free(b, 20, true);
        // After coalescing, full 100 blocks should be contiguous again.
        let (c, _) = alloc.allocate(100, ArenaKind::SmallSlab).unwrap();
        assert_eq!(c, 100);
    }
}
