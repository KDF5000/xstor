pub use xstor_core::DiskRole;
use xstor_core::{ChunkId, ChunkVersion, DiskId};

pub type NodeId = u32;
pub type MetaShardId = u32;

/// Production default stripe / chunk size: 64 MiB per Chunk (Colossus / GFS / TOS standard).
/// Files <= 64 MiB occupy 1 Chunk (zero metadata bloat); larger files stripe across
/// multiple independent 3-replica Chunks distributed across all racks & NVMe disks.
pub const DEFAULT_CHUNK_SIZE: u64 = 64 * 1024 * 1024;

/// Physical location of a single chunk replica on an `xstor-server` D-Server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaLoc {
    pub node_id: NodeId,
    pub data_addr: String, // uTCP address of xstor-server
    pub disk_id: DiskId,
    pub chunk_id: ChunkId,
    pub version: ChunkVersion,
}

/// One stripe (up to `chunk_size` bytes, default 64 MiB) of a Blob, replicated across 3 nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkStripe {
    pub chunk_index: u32,
    pub offset: u64,
    pub size: u64,
    pub replicas: Vec<ReplicaLoc>,
}

/// Registered disk state tracked by the Root Raft Group.
#[derive(Debug, Clone)]
pub struct DiskInfo {
    pub node_id: NodeId,
    pub rack: String,
    pub data_addr: String,
    pub disk_id: DiskId,
    pub profile: String,
    pub capacity_bytes: u64,
    pub free_bytes: u64,
    pub alive: bool,
    pub last_heartbeat_ms: u64,
    /// Explicit disk role (`Meta` = reserved exclusively for Meta/Root Raft, `Data` = user data, `Any` = mixed).
    pub role: DiskRole,
}

/// Exact physical placement of one Meta-Shard Raft replica scheduled by Root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaReplicaPlacement {
    pub node_id: NodeId,
    pub disk_id: DiskId,
    pub raft_addr: String,
}

/// Routing entry for one Meta-Shard (Multi-Raft metadata partition).
#[derive(Debug, Clone)]
pub struct MetaShardRoute {
    pub shard_id: MetaShardId,
    pub start_key: String,
    pub end_key: String, // empty string means +infinity
    pub leader_addr: String,
    pub peer_addrs: Vec<String>,
    /// Root-scheduled `(node_id, disk_id, raft_addr)` placements (strictly homogeneous engine).
    pub placements: Vec<MetaReplicaPlacement>,
    pub epoch: u64,
}

/// Cluster topology view returned by `Root` (cached by Clients, Meta-Shards, and Custodian).
#[derive(Debug, Clone)]
pub struct ClusterView {
    pub epoch: u64,
    pub root_leader: String,
    pub root_peers: Vec<String>,
    /// Cluster-wide strict storage engine profile for all Meta-Shards (e.g. `"spdk-nvme"`, `"raw-uring"`, `"ext4-direct"`).
    pub meta_storage_profile: String,
    /// Cluster-wide Trash / Recycle Bin TTL in milliseconds (`0` = immediate async GC with no trash retention).
    pub trash_ttl_ms: u64,
    pub disks: Vec<DiskInfo>,
    pub meta_shards: Vec<MetaShardRoute>,
}

/// Lifecycle state of an AI Blob (pure Append-Only / Immutable Object semantics, no POSIX!).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum BlobState {
    Open = 1,
    Committed = 2,
    Deleted = 3,
}

impl BlobState {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Open),
            2 => Some(Self::Committed),
            3 => Some(Self::Deleted),
            _ => None,
        }
    }
}

/// Pure Blob metadata stored in a Meta-Shard, striped across 1..N `ChunkStripe`s.
#[derive(Debug, Clone)]
pub struct BlobMeta {
    pub bucket: String,
    pub key: String,
    pub state: BlobState,
    pub size: u64,
    pub version: u64,
    pub chunk_size: u64,
    /// Optional storage engine affinity (`""` / `"any"`, `"raw-uring"`, `"spdk-nvme"`, `"ext4-direct"`).
    pub storage_profile: String,
    pub chunks: Vec<ChunkStripe>,
}

impl BlobMeta {
    pub fn full_key(bucket: &str, key: &str) -> String {
        format!("{}/{}", bucket, key)
    }

    /// Convenience accessor for all replicas of chunk 0 (useful for single-chunk blobs).
    pub fn first_chunk_replicas(&self) -> &[ReplicaLoc] {
        self.chunks
            .first()
            .map(|c| c.replicas.as_slice())
            .unwrap_or(&[])
    }
}

/// Priority of a Custodian data repair task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum RepairPriority {
    /// P0: Only 1 healthy replica left (imminent data loss risk) — preempts rate limits!
    P0Critical = 0,
    /// P1: Normal under-replicated chunk (e.g. 2 of 3 replicas healthy).
    P1Normal = 1,
}

/// Data repair task produced by a `MetaShard` for a specific `chunk_index` of a Blob,
/// scheduled by `Custodian Coordinator`.
#[derive(Debug, Clone)]
pub struct RepairTask {
    pub task_id: u64,
    pub meta_shard_id: MetaShardId,
    pub meta_leader_addr: String,
    pub bucket: String,
    pub key: String,
    pub chunk_index: u32,
    pub storage_profile: String,
    pub priority: RepairPriority,
    pub bad_replica: ReplicaLoc,
    pub healthy_sources: Vec<ReplicaLoc>,
}

/// Summary of a soft-deleted Blob residing in the Meta-Shard Trash / Recycle Bin.
#[derive(Debug, Clone)]
pub struct TrashBlobInfo {
    pub trash_id: u64,
    pub bucket: String,
    pub key: String,
    pub size: u64,
    pub deleted_at_ms: u64,
    pub expire_at_ms: u64,
    pub storage_profile: String,
    pub num_chunks: u32,
}

/// Expired Trash / Tombstone Garbage Collection task executed asynchronously by `Custodian`.
#[derive(Debug, Clone)]
pub struct GcTask {
    pub trash_id: u64,
    pub meta_shard_id: MetaShardId,
    pub bucket: String,
    pub key: String,
    pub expire_at_ms: u64,
    /// Flattened list of all physical chunk replicas across all stripes of the expired Blob.
    pub replicas: Vec<ReplicaLoc>,
}

/// Real-time observability counters exported by each `MetaShardServer` (`MetaOp::GetMetrics`).
#[derive(Debug, Clone, Default)]
pub struct MetaShardMetrics {
    pub shard_id: MetaShardId,
    pub is_leader: bool,
    pub epoch: u64,
    pub active_blobs: u64,
    pub open_blobs: u64,
    pub trash_blobs: u64,
    pub read_ops: u64,
    pub write_ops: u64,
    pub list_ops: u64,
    pub delete_ops: u64,
    pub err_ops: u64,
    pub raft_commit_batches: u64,
    pub raft_commit_us_sum: u64,
    // Fine-grained per-operation counters & cumulative server-side latency (microseconds)
    pub create_ops: u64,
    pub create_us_sum: u64,
    pub commit_ops: u64,
    pub commit_us_sum: u64,
    pub get_ops: u64,
    pub get_us_sum: u64,
    pub del_ops: u64,
    pub del_us_sum: u64,
    pub rename_ops: u64,
    pub rename_us_sum: u64,
    pub restore_ops: u64,
    pub restore_us_sum: u64,
    pub list_lat_ops: u64,
    pub list_us_sum: u64,
}
