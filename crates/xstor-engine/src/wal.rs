use xstor_core::{AlignedBuf, ChunkId, ChunkVersion, Extent, Lba, Result, BLOCK_SIZE};
use xstor_io::BlockDevice;

const WAL_PAGE_MAGIC: u32 = 0x5857_5047; // "XWPG"
const WAL_PAGE_HEADER_LEN: usize = 32;
const WAL_RECORD_SIZE: usize = 64;
/// Up to 63 compact 64-byte WAL records packed into a single 4KiB NVMe block (63x lower write amp!).
pub const MAX_RECORDS_PER_PAGE: usize = (BLOCK_SIZE - WAL_PAGE_HEADER_LEN) / WAL_RECORD_SIZE;

/// Metadata intent operations recorded in the circular NVMe WAL ring.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalOp {
    CreateChunk {
        chunk_id: ChunkId,
        version: ChunkVersion,
    },
    AppendExtent {
        chunk_id: ChunkId,
        extent: Extent,
    },
    SealChunk {
        chunk_id: ChunkId,
    },
    DeleteChunk {
        chunk_id: ChunkId,
    },
    /// Registers a contiguous per-shard shared Self-Describing Inline Log Segment (amortized over 4,000+ 1x sync writes!).
    InlineSegment {
        base_lba: Lba,
        block_count: u32,
        is_small_slab: bool,
    },
}

/// A compact 64-byte WAL record.
#[derive(Debug, Clone)]
pub struct WalRecord {
    pub lsn: u64,
    pub op: WalOp,
}

impl WalRecord {
    pub fn encode_into(&self, dst: &mut [u8]) {
        debug_assert!(dst.len() >= WAL_RECORD_SIZE);
        dst[..WAL_RECORD_SIZE].fill(0);
        dst[0..8].copy_from_slice(&self.lsn.to_le_bytes());
        match &self.op {
            WalOp::CreateChunk { chunk_id, version } => {
                dst[8] = 1;
                dst[16..24].copy_from_slice(&chunk_id.to_le_bytes());
                dst[24..32].copy_from_slice(&version.to_le_bytes());
            }
            WalOp::AppendExtent { chunk_id, extent } => {
                dst[8] = 2;
                dst[16..24].copy_from_slice(&chunk_id.to_le_bytes());
                dst[24..32].copy_from_slice(&extent.logical_offset.to_le_bytes());
                dst[32..36].copy_from_slice(&extent.data_len.to_le_bytes());
                dst[36..44].copy_from_slice(&extent.start_lba.to_le_bytes());
                dst[44..48].copy_from_slice(&extent.block_count.to_le_bytes());
                dst[48..52].copy_from_slice(&extent.crc32c.to_le_bytes());
                dst[52] = if extent.is_small_slab { 1 } else { 0 };
                dst[54..56].copy_from_slice(&extent.payload_offset.to_le_bytes());
            }
            WalOp::SealChunk { chunk_id } => {
                dst[8] = 3;
                dst[16..24].copy_from_slice(&chunk_id.to_le_bytes());
            }
            WalOp::DeleteChunk { chunk_id } => {
                dst[8] = 4;
                dst[16..24].copy_from_slice(&chunk_id.to_le_bytes());
            }
            WalOp::InlineSegment {
                base_lba,
                block_count,
                is_small_slab,
            } => {
                dst[8] = 5;
                dst[16..24].copy_from_slice(&base_lba.to_le_bytes());
                dst[24..28].copy_from_slice(&block_count.to_le_bytes());
                dst[28] = if *is_small_slab { 1 } else { 0 };
            }
        }
    }

    pub fn decode_from(src: &[u8]) -> Option<Self> {
        if src.len() < WAL_RECORD_SIZE {
            return None;
        }
        let lsn = u64::from_le_bytes(src[0..8].try_into().ok()?);
        let tag = src[8];
        let op = match tag {
            1 => WalOp::CreateChunk {
                chunk_id: u64::from_le_bytes(src[16..24].try_into().ok()?),
                version: u64::from_le_bytes(src[24..32].try_into().ok()?),
            },
            2 => WalOp::AppendExtent {
                chunk_id: u64::from_le_bytes(src[16..24].try_into().ok()?),
                extent: Extent {
                    logical_offset: u64::from_le_bytes(src[24..32].try_into().ok()?),
                    data_len: u32::from_le_bytes(src[32..36].try_into().ok()?),
                    start_lba: u64::from_le_bytes(src[36..44].try_into().ok()?),
                    block_count: u32::from_le_bytes(src[44..48].try_into().ok()?),
                    crc32c: u32::from_le_bytes(src[48..52].try_into().ok()?),
                    is_small_slab: src[52] != 0,
                    payload_offset: u16::from_le_bytes(src[54..56].try_into().ok()?),
                },
            },
            3 => WalOp::SealChunk {
                chunk_id: u64::from_le_bytes(src[16..24].try_into().ok()?),
            },
            4 => WalOp::DeleteChunk {
                chunk_id: u64::from_le_bytes(src[16..24].try_into().ok()?),
            },
            5 => WalOp::InlineSegment {
                base_lba: u64::from_le_bytes(src[16..24].try_into().ok()?),
                block_count: u32::from_le_bytes(src[24..28].try_into().ok()?),
                is_small_slab: src[28] != 0,
            },
            _ => return None,
        };
        Some(Self { lsn, op })
    }
}

/// Group-Committed Circular NVMe Metadata WAL Ring.
///
/// Packs up to 63 metadata records into a single 4KiB NVMe block with one CRC32C page checksum,
/// reducing small-I/O WAL write amplification by 63x while preserving full crash recovery.
pub struct WalRing {
    start_lba: Lba,
    capacity_blocks: u64,
    next_lsn: u64,
    next_page_seq: u64,
    staging: AlignedBuf,
    staged_count: usize,
}

impl WalRing {
    pub fn new(start_lba: Lba, capacity_blocks: u64) -> Self {
        Self {
            start_lba,
            capacity_blocks,
            next_lsn: 1,
            next_page_seq: 1,
            staging: AlignedBuf::new(BLOCK_SIZE),
            staged_count: 0,
        }
    }

    /// Stage a WAL record with an explicit global LSN; auto-flushes to NVMe when full (63 records).
    pub fn append_with_lsn(
        &mut self,
        dev: &dyn BlockDevice,
        shard_id: usize,
        lsn: u64,
        op: WalOp,
    ) -> Result<u64> {
        if lsn >= self.next_lsn {
            self.next_lsn = lsn + 1;
        }
        let rec = WalRecord { lsn, op };
        let off = WAL_PAGE_HEADER_LEN + self.staged_count * WAL_RECORD_SIZE;
        rec.encode_into(&mut self.staging.as_mut_slice()[off..off + WAL_RECORD_SIZE]);
        self.staged_count += 1;

        if self.staged_count >= MAX_RECORDS_PER_PAGE {
            self.flush_shard(dev, shard_id)?;
        }
        Ok(lsn)
    }

    /// Stage a WAL record into the current 4KiB page; auto-flushes to NVMe when full (63 records).
    pub fn append(&mut self, dev: &dyn BlockDevice, op: WalOp) -> Result<u64> {
        let lsn = self.next_lsn;
        self.append_with_lsn(dev, 0, lsn, op)
    }

    /// Stage a batch of WAL records using a shard-pinned device ring.
    pub fn append_batch_shard(
        &mut self,
        dev: &dyn BlockDevice,
        shard_id: usize,
        start_lsn: u64,
        ops: &[WalOp],
    ) -> Result<()> {
        for (i, op) in ops.iter().enumerate() {
            self.append_with_lsn(dev, shard_id, start_lsn + i as u64, op.clone())?;
        }
        Ok(())
    }

    /// Flush any staged WAL records to the NVMe WAL ring immediately on `shard_id`.
    pub fn flush_shard(&mut self, dev: &dyn BlockDevice, shard_id: usize) -> Result<()> {
        if self.staged_count == 0 {
            return Ok(());
        }
        let page_seq = self.next_page_seq;
        self.next_page_seq += 1;
        let used_end = WAL_PAGE_HEADER_LEN + self.staged_count * WAL_RECORD_SIZE;

        let s = self.staging.as_mut_slice();
        s[0..4].copy_from_slice(&WAL_PAGE_MAGIC.to_le_bytes());
        s[4..12].copy_from_slice(&page_seq.to_le_bytes());
        s[12..16].copy_from_slice(&(self.staged_count as u32).to_le_bytes());
        s[16..20].fill(0);
        if used_end < BLOCK_SIZE {
            s[used_end..BLOCK_SIZE].fill(0);
        }
        let mut csum = xstor_core::crc32c::crc32c_append(0, &s[0..20]);
        csum = xstor_core::crc32c::crc32c_append(csum, &s[WAL_PAGE_HEADER_LEN..used_end]);
        s[20..24].copy_from_slice(&csum.to_le_bytes());

        let slot = (page_seq - 1) % self.capacity_blocks;
        let offset = (self.start_lba + slot) * BLOCK_SIZE as u64;
        dev.write_at_shard(shard_id, offset, self.staging.as_slice())?;

        self.staged_count = 0;
        Ok(())
    }

    /// Flush any staged WAL records to the NVMe WAL ring immediately.
    pub fn flush(&mut self, dev: &dyn BlockDevice) -> Result<()> {
        self.flush_shard(dev, 0)
    }

    /// Scan and replay all valid packed WAL pages in LSN order for crash recovery.
    pub fn recover(&mut self, dev: &dyn BlockDevice) -> Result<Vec<WalRecord>> {
        let mut pages: Vec<(u64, Vec<WalRecord>)> = Vec::new();
        const SCAN_BLOCKS: u64 = 16;
        let mut buf = AlignedBuf::new((SCAN_BLOCKS as usize) * BLOCK_SIZE);

        let mut block_idx = 0u64;
        while block_idx < self.capacity_blocks {
            let count = (self.capacity_blocks - block_idx).min(SCAN_BLOCKS);
            let read_bytes = (count as usize) * BLOCK_SIZE;
            let offset = (self.start_lba + block_idx) * BLOCK_SIZE as u64;
            dev.read_at(offset, &mut buf.as_mut_slice()[..read_bytes])?;

            for i in 0..count as usize {
                let page = &buf.as_slice()[i * BLOCK_SIZE..(i + 1) * BLOCK_SIZE];
                if let Some((page_seq, recs)) = Self::decode_page(page) {
                    pages.push((page_seq, recs));
                }
            }
            block_idx += count;
        }

        pages.sort_by_key(|(seq, _)| *seq);
        if let Some((last_seq, _)) = pages.last() {
            self.next_page_seq = last_seq + 1;
        }

        let mut all_records = Vec::new();
        for (_, recs) in pages {
            all_records.extend(recs);
        }
        all_records.sort_by_key(|r| r.lsn);
        if let Some(last) = all_records.last() {
            self.next_lsn = last.lsn + 1;
        }
        Ok(all_records)
    }

    fn decode_page(page: &[u8]) -> Option<(u64, Vec<WalRecord>)> {
        if page.len() < BLOCK_SIZE {
            return None;
        }
        let magic = u32::from_le_bytes(page[0..4].try_into().ok()?);
        if magic != WAL_PAGE_MAGIC {
            return None;
        }
        let page_seq = u64::from_le_bytes(page[4..12].try_into().ok()?);
        let rec_count = u32::from_le_bytes(page[12..16].try_into().ok()?) as usize;
        if rec_count == 0 || rec_count > MAX_RECORDS_PER_PAGE {
            return None;
        }
        let expected_crc = u32::from_le_bytes(page[20..24].try_into().ok()?);
        let used_end = WAL_PAGE_HEADER_LEN + rec_count * WAL_RECORD_SIZE;
        let mut actual_crc = xstor_core::crc32c::crc32c_append(0, &page[0..20]);
        actual_crc =
            xstor_core::crc32c::crc32c_append(actual_crc, &page[WAL_PAGE_HEADER_LEN..used_end]);
        if actual_crc != expected_crc {
            return None;
        }

        let mut recs = Vec::with_capacity(rec_count);
        for i in 0..rec_count {
            let off = WAL_PAGE_HEADER_LEN + i * WAL_RECORD_SIZE;
            if let Some(r) = WalRecord::decode_from(&page[off..off + WAL_RECORD_SIZE]) {
                recs.push(r);
            }
        }
        Some((page_seq, recs))
    }
}
