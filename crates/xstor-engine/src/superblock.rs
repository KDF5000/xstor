use xstor_core::{crc32c, AlignedBuf, Lba, Result, XstorError, BLOCK_SIZE};
use xstor_io::BlockDevice;

pub const SUPERBLOCK_MAGIC: [u8; 8] = *b"XSTORD01";
pub const SUPERBLOCK_VERSION: u32 = 1;
pub const SB_LBA_A: Lba = 0;
pub const SB_LBA_B: Lba = 1;

/// On-disk Superblock stored redundantly at LBA 0 and LBA 1 (dual A/B ping-pong).
/// Describes the raw NVMe namespace partition layout (zero filesystem overhead).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Superblock {
    pub version: u32,
    pub generation: u64,
    pub total_blocks: u64,
    pub wal_start_lba: Lba,
    pub wal_blocks: u64,
    pub small_arena_start_lba: Lba,
    pub small_arena_blocks: u64,
    pub large_arena_start_lba: Lba,
    pub large_arena_blocks: u64,
}

impl Superblock {
    /// Compute raw NVMe namespace layout for a device of `capacity_bytes`.
    pub fn format_layout(capacity_bytes: u64, small_arena_ratio: f64) -> Result<Self> {
        let total_blocks = capacity_bytes / BLOCK_SIZE as u64;
        if total_blocks < 256 {
            return Err(XstorError::InvalidArgument(
                "NVMe device too small (need at least 1 MiB)".into(),
            ));
        }

        // LBA 0..2: Superblock A & B
        let wal_start_lba = 2;
        // Reserve ~2% for metadata WAL ring, clamped between 64 blocks (256KiB) and 16384 blocks (64MiB).
        let wal_blocks = (total_blocks / 50).clamp(64, 16384);

        let data_start = wal_start_lba + wal_blocks;
        let data_blocks = total_blocks
            .checked_sub(data_start)
            .ok_or_else(|| XstorError::InvalidArgument("insufficient space for data arenas".into()))?;

        let ratio = small_arena_ratio.clamp(0.05, 0.80);
        let small_arena_blocks = ((data_blocks as f64) * ratio) as u64;
        let large_arena_blocks = data_blocks - small_arena_blocks;

        Ok(Self {
            version: SUPERBLOCK_VERSION,
            generation: 1,
            total_blocks,
            wal_start_lba,
            wal_blocks,
            small_arena_start_lba: data_start,
            small_arena_blocks,
            large_arena_start_lba: data_start + small_arena_blocks,
            large_arena_blocks,
        })
    }

    pub fn encode(&self) -> AlignedBuf {
        let mut buf = AlignedBuf::new(BLOCK_SIZE);
        let s = buf.as_mut_slice();
        s[0..8].copy_from_slice(&SUPERBLOCK_MAGIC);
        s[8..12].copy_from_slice(&self.version.to_le_bytes());
        s[12..20].copy_from_slice(&self.generation.to_le_bytes());
        s[20..28].copy_from_slice(&self.total_blocks.to_le_bytes());
        s[28..36].copy_from_slice(&self.wal_start_lba.to_le_bytes());
        s[36..44].copy_from_slice(&self.wal_blocks.to_le_bytes());
        s[44..52].copy_from_slice(&self.small_arena_start_lba.to_le_bytes());
        s[52..60].copy_from_slice(&self.small_arena_blocks.to_le_bytes());
        s[60..68].copy_from_slice(&self.large_arena_start_lba.to_le_bytes());
        s[68..76].copy_from_slice(&self.large_arena_blocks.to_le_bytes());
        let csum = crc32c(&s[0..76]);
        s[76..80].copy_from_slice(&csum.to_le_bytes());
        buf
    }

    pub fn decode(s: &[u8]) -> Option<Self> {
        if s.len() < 80 || s[0..8] != SUPERBLOCK_MAGIC {
            return None;
        }
        let expected_crc = u32::from_le_bytes(s[76..80].try_into().ok()?);
        let actual_crc = crc32c(&s[0..76]);
        if expected_crc != actual_crc {
            return None;
        }
        let version = u32::from_le_bytes(s[8..12].try_into().ok()?);
        if version != SUPERBLOCK_VERSION {
            return None;
        }
        Some(Self {
            version,
            generation: u64::from_le_bytes(s[12..20].try_into().ok()?),
            total_blocks: u64::from_le_bytes(s[20..28].try_into().ok()?),
            wal_start_lba: u64::from_le_bytes(s[28..36].try_into().ok()?),
            wal_blocks: u64::from_le_bytes(s[36..44].try_into().ok()?),
            small_arena_start_lba: u64::from_le_bytes(s[44..52].try_into().ok()?),
            small_arena_blocks: u64::from_le_bytes(s[52..60].try_into().ok()?),
            large_arena_start_lba: u64::from_le_bytes(s[60..68].try_into().ok()?),
            large_arena_blocks: u64::from_le_bytes(s[68..76].try_into().ok()?),
        })
    }

    /// Persist superblock to A or B slot (based on generation parity) and flush.
    pub fn write_to(&self, dev: &dyn BlockDevice) -> Result<()> {
        let buf = self.encode();
        let lba = if self.generation % 2 == 1 {
            SB_LBA_A
        } else {
            SB_LBA_B
        };
        dev.write_at(lba * BLOCK_SIZE as u64, buf.as_slice())?;
        dev.flush()?;
        Ok(())
    }

    /// Load the latest valid superblock from LBA 0 and LBA 1.
    pub fn load_from(dev: &dyn BlockDevice) -> Result<Option<Self>> {
        let mut buf_a = AlignedBuf::new(BLOCK_SIZE);
        let mut buf_b = AlignedBuf::new(BLOCK_SIZE);
        dev.read_at(SB_LBA_A * BLOCK_SIZE as u64, buf_a.as_mut_slice())?;
        dev.read_at(SB_LBA_B * BLOCK_SIZE as u64, buf_b.as_mut_slice())?;

        let sb_a = Self::decode(buf_a.as_slice());
        let sb_b = Self::decode(buf_b.as_slice());

        Ok(match (sb_a, sb_b) {
            (Some(a), Some(b)) => {
                if a.generation >= b.generation {
                    Some(a)
                } else {
                    Some(b)
                }
            }
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        })
    }
}
