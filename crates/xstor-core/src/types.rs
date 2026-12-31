use std::fmt;

/// NVMe native 4KiB LBA block size.
pub const BLOCK_SIZE: usize = 4096;
pub const BLOCK_SHIFT: u32 = 12;

/// Threshold separating small I/O (latency-sensitive slab/WAL path) from
/// large I/O (bandwidth-sensitive direct-extent pipelined path).
pub const SMALL_IO_THRESHOLD: usize = 64 * 1024; // 64 KiB

/// Default NVMe Maximum Data Transfer Size (MDTS) for splitting large I/Os
/// into parallel queue-depth-saturating sub-requests.
pub const DEFAULT_NVME_MDTS: usize = 128 * 1024; // 128 KiB

/// Contiguous allocation unit for large-IO extents (2 MiB, aligned to NVMe erase blocks).
pub const LARGE_EXTENT_UNIT_BYTES: usize = 2 * 1024 * 1024;
pub const LARGE_EXTENT_UNIT_BLOCKS: u64 = (LARGE_EXTENT_UNIT_BYTES / BLOCK_SIZE) as u64;

/// Default maximum Colossus-style chunk size (64 MiB).
pub const DEFAULT_MAX_CHUNK_SIZE: u64 = 64 * 1024 * 1024;

/// Globally unique chunk identifier (assigned by cluster master / curator in Colossus).
pub type ChunkId = u64;

/// Local disk identifier within a single-node multi-disk D-server process.
pub type DiskId = u32;

/// Monotonically increasing chunk version / generation.
pub type ChunkVersion = u64;

/// Logical Block Address (4KiB units on NVMe namespace).
pub type Lba = u64;

/// Align `val` up to `align` (must be power of two).
#[inline]
pub const fn align_up(val: usize, align: usize) -> usize {
    (val + align - 1) & !(align - 1)
}

/// Align `val` down to `align` (must be power of two).
#[inline]
pub const fn align_down(val: usize, align: usize) -> usize {
    val & !(align - 1)
}

/// Convert byte length to 4KiB block count (rounding up).
#[inline]
pub const fn bytes_to_blocks(bytes: usize) -> u64 {
    ((bytes + BLOCK_SIZE - 1) >> BLOCK_SHIFT) as u64
}

/// I/O workload classification for dual-path scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoClass {
    /// <= 64 KiB: latency-optimized, group-committed slab/log zone, polling priority.
    Small,
    /// > 64 KiB: throughput-optimized, contiguous extent, MDTS-pipelined zero-copy DMA.
    Large,
}

impl IoClass {
    #[inline]
    pub fn classify(len: usize) -> Self {
        if len <= SMALL_IO_THRESHOLD {
            IoClass::Small
        } else {
            IoClass::Large
        }
    }
}

/// Lifecycle state of a Colossus chunk on a D-server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ChunkState {
    /// Open for sequential appends (and random reads of committed bytes).
    Open = 1,
    /// Immutable / sealed (ideal for erasure coding & replication).
    Sealed = 2,
    /// Marked for asynchronous reclamation + NVMe TRIM (DSM deallocate).
    Deleted = 3,
}

impl ChunkState {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Open),
            2 => Some(Self::Sealed),
            3 => Some(Self::Deleted),
            _ => None,
        }
    }
}

/// Physical extent on the NVMe namespace mapped to a logical byte range in a chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extent {
    /// Starting logical byte offset inside the chunk.
    pub logical_offset: u64,
    /// Valid data length in bytes (may be unaligned for append tails; on-disk is padded to 4KiB).
    pub data_len: u32,
    /// Starting 4KiB LBA on the NVMe device.
    pub start_lba: Lba,
    /// Number of 4KiB blocks allocated on disk.
    pub block_count: u32,
    /// Hardware-accelerated CRC32C over the valid payload bytes.
    pub crc32c: u32,
    /// Whether this extent came from the Small-Slab arena or Large-Extent arena.
    pub is_small_slab: bool,
    /// Byte offset of valid payload inside the on-disk extent (0 for raw extents, 64 for self-describing inline-log extents).
    pub payload_offset: u16,
}

/// Summary metadata for a chunk.
#[derive(Debug, Clone)]
pub struct ChunkMeta {
    pub chunk_id: ChunkId,
    pub version: ChunkVersion,
    pub state: ChunkState,
    pub size: u64,
    pub extents: Vec<Extent>,
}

/// Backend selection for NVMe I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoBackendKind {
    /// Linux `io_uring` with `O_DIRECT`, registered fixed FDs, and registered fixed DMA buffers.
    IoUring,
    /// SPDK userspace NVMe poll-mode driver (native PCIe VFIO via `--features spdk` or userspace SQ/CQ reactor).
    Spdk,
    /// Synchronous `O_DIRECT` / POSIX pread/pwrite over ext4.
    DirectPosix,
}

/// High-level deployment profile selectable per business workload / disk role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeploymentProfile {
    /// Path A: Raw NVMe block device (`/dev/nvmeXn1`) + `io_uring` (`Fixed` FD + `ReadFixed`/`WriteFixed`
    /// registered DMA buffers + continuous sliding-window pipeline).
    /// Best for: General-purpose high-throughput + high-IOPS Colossus D-servers with CPU elasticity.
    RawIoUring,
    /// Path B: SPDK userspace poll-mode NVMe driver (`vfio-pci` PCIe passthrough with `--features spdk`,
    /// or userspace lock-free SQ/CQ poll-mode qpair reactor).
    /// Best for: Ultra-low P99.9 tail-latency hot storage, PCIe Gen5, or DPDK+uTCP unified poll reactor.
    SpdkNvme,
    /// Baseline: Traditional ext4 filesystem with `O_DIRECT` POSIX `pread`/`pwrite`.
    /// Best for: Dev/test or legacy environments without `io_uring` or VFIO permissions.
    Ext4Direct,
}

impl DeploymentProfile {
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "raw-uring" | "iouring" | "io_uring" | "uring" | "path-a" => Some(Self::RawIoUring),
            "spdk-nvme" | "spdk" | "path-b" => Some(Self::SpdkNvme),
            "ext4-direct" | "ext4" | "posix" | "direct" => Some(Self::Ext4Direct),
            _ => None,
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::RawIoUring => "raw-uring (Path A)",
            Self::SpdkNvme => "spdk-nvme (Path B)",
            Self::Ext4Direct => "ext4-direct (Baseline)",
        }
    }

    pub fn to_backend(&self) -> IoBackendKind {
        match self {
            Self::RawIoUring => IoBackendKind::IoUring,
            Self::SpdkNvme => IoBackendKind::Spdk,
            Self::Ext4Direct => IoBackendKind::DirectPosix,
        }
    }
}

/// Explicit storage role of a physical NVMe disk inside an `xstor-server` node.
///
/// Production deployments isolate Meta/Root Raft WAL + LSM SSTables onto dedicated
/// `Meta` disks (or NVMe Namespaces) so user data I/O never interferes with Raft latency,
/// while still allowing Root to fall back to `Any`/`Data` disks on extreme failover
/// (which `Custodian` then asynchronously drains).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum DiskRole {
    /// Can serve both user data and Meta-Shard failover (default, backward compatible).
    #[default]
    Any = 0,
    /// Dedicated exclusively to Root / Meta-Shard Raft WAL & LSM SSTables (never allocates user data).
    Meta = 1,
    /// Dedicated to user data chunks (only borrowed by Meta-Shard if no healthy Meta/Any disk exists, then drained).
    Data = 2,
}

impl DiskRole {
    pub fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Meta,
            2 => Self::Data,
            _ => Self::Any,
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "meta" | "metadata" => Some(Self::Meta),
            "data" => Some(Self::Data),
            "any" | "mixed" => Some(Self::Any),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Any => "any",
            Self::Meta => "meta",
            Self::Data => "data",
        }
    }
}

/// Per-disk specification for heterogeneous multi-disk management within one process.
/// Example: Disk 0 = ext4 (`/data01`), Disk 1 = io_uring (`/data02`), Disk 2 = spdk (`/data03`).
#[derive(Debug, Clone)]
pub struct DiskSpec {
    pub disk_id: DiskId,
    pub profile: DeploymentProfile,
    pub role: DiskRole,
    pub config: EngineConfig,
}

impl DiskSpec {
    /// Parse CLI format `<profile>:<device_path>[:capacity_mb][:meta|data|any]` into a `DiskSpec`.
    /// Examples:
    ///   `ext4:/data01/xstor.img:3072`
    ///   `ext4:/data01/xstor.img:3072:meta`
    ///   `iouring:/dev/nvme0n1:meta`
    ///   `spdk:trtype:PCIe traddr:0000:9b:00.0:data`
    pub fn parse_cli(
        disk_id: DiskId,
        spec: &str,
        default_shards: usize,
        default_cap_mb: u64,
        enable_polling: bool,
        verify_checksums: bool,
    ) -> Result<Self> {
        let Some((prof_str, mut rest)) = spec.split_once(':') else {
            return Err(XstorError::InvalidArgument(format!(
                "invalid --disk spec '{}', expected <profile>:<path>[:cap_mb][:meta|data|any]",
                spec
            )));
        };
        let profile = DeploymentProfile::from_str(prof_str).ok_or_else(|| {
            XstorError::InvalidArgument(format!("unknown disk profile '{}'", prof_str))
        })?;

        // Strip optional trailing role suffix (`:meta`, `:data`, `:any`).
        let mut role = DiskRole::Any;
        if let Some((prefix, maybe_role)) = rest.rsplit_once(':') {
            if let Some(parsed_role) = DiskRole::from_str_opt(maybe_role) {
                role = parsed_role;
                rest = prefix;
            }
        }

        // Handle SPDK transport IDs containing colons (`trtype:PCIe traddr:0000:9b:00.0`).
        let (device_path, cap_mb) = if rest.starts_with("trtype:") {
            (rest.to_string(), default_cap_mb)
        } else if let Some((path, cap_str)) = rest.rsplit_once(':') {
            if let Ok(mb) = cap_str.parse::<u64>() {
                (path.to_string(), mb)
            } else {
                (rest.to_string(), default_cap_mb)
            }
        } else {
            (rest.to_string(), default_cap_mb)
        };

        let config = EngineConfig {
            device_path,
            capacity_bytes: cap_mb * 1024 * 1024,
            num_shards: default_shards,
            backend: profile.to_backend(),
            enable_polling: enable_polling || profile == DeploymentProfile::SpdkNvme,
            verify_checksums,
            ..EngineConfig::default()
        };

        Ok(Self {
            disk_id,
            profile,
            role,
            config,
        })
    }
}

/// Engine configuration for a single-node Colossus D-server storage engine.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Path to raw NVMe block device (e.g. `/dev/nvme0n1`) or backing file,
    /// or SPDK PCIe BDF address (e.g. `trtype:PCIe traddr:0000:04:00.0`).
    pub device_path: String,
    /// Total capacity in bytes (used when initializing a file/simulated NVMe device).
    pub capacity_bytes: u64,
    /// Number of thread-per-core shards (each shard owns an NVMe queue pair / io_uring ring).
    pub num_shards: usize,
    /// Selected I/O backend.
    pub backend: IoBackendKind,
    /// Queue depth per shard (io_uring SQ entries / SPDK NVMe qpair depth).
    pub queue_depth: u32,
    /// Enable io_uring SQPOLL or SPDK busy polling for ultra-low small-IO tail latency.
    pub enable_polling: bool,
    /// Enable `O_DIRECT` (bypass OS page cache).
    pub direct_io: bool,
    /// NVMe MDTS split size for large I/O pipelining.
    pub nvme_mdts: usize,
    /// Fraction of capacity reserved for the Small-IO log/slab arena (e.g. 0.20 = 20%).
    pub small_arena_ratio: f64,
    /// Whether to issue NVMe TRIM / Deallocate on deleted chunk reclamation.
    pub enable_trim: bool,
    /// Whether to verify CRC32C on every read.
    pub verify_checksums: bool,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            device_path: "/tmp/xstor_nvme.img".to_string(),
            capacity_bytes: 256 * 1024 * 1024, // 256 MiB default for local dev/bench
            num_shards: 4,
            backend: IoBackendKind::IoUring,
            queue_depth: 256,
            enable_polling: false,
            direct_io: true,
            nvme_mdts: DEFAULT_NVME_MDTS,
            small_arena_ratio: 0.25,
            enable_trim: true,
            verify_checksums: true,
        }
    }
}

/// Unified error type across xstor crates.
#[derive(Debug)]
pub enum XstorError {
    Io(std::io::Error),
    InvalidArgument(String),
    ChunkNotFound(ChunkId),
    ChunkAlreadyExists(ChunkId),
    ChunkSealed(ChunkId),
    OutOfSpace { requested_blocks: u64 },
    ChecksumMismatch { chunk_id: ChunkId, expected: u32, actual: u32 },
    Corruption(String),
    Protocol(String),
    BackendUnavailable(String),
    Timeout(String),
}

impl fmt::Display for XstorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {}", e),
            Self::InvalidArgument(s) => write!(f, "invalid argument: {}", s),
            Self::ChunkNotFound(id) => write!(f, "chunk {} not found", id),
            Self::ChunkAlreadyExists(id) => write!(f, "chunk {} already exists", id),
            Self::ChunkSealed(id) => write!(f, "chunk {} is sealed (immutable)", id),
            Self::OutOfSpace { requested_blocks } => {
                write!(f, "out of NVMe space (requested {} blocks)", requested_blocks)
            }
            Self::ChecksumMismatch {
                chunk_id,
                expected,
                actual,
            } => write!(
                f,
                "CRC32C mismatch on chunk {}: expected {:#010x}, got {:#010x}",
                chunk_id, expected, actual
            ),
            Self::Corruption(s) => write!(f, "on-disk corruption: {}", s),
            Self::Protocol(s) => write!(f, "uTCP protocol error: {}", s),
            Self::BackendUnavailable(s) => write!(f, "backend unavailable: {}", s),
            Self::Timeout(s) => write!(f, "timeout: {}", s),
        }
    }
}

impl std::error::Error for XstorError {}

impl From<std::io::Error> for XstorError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

pub type Result<T> = std::result::Result<T, XstorError>;
