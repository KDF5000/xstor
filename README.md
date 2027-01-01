# xstor — Colossus-Style Production Distributed NVMe Storage System (Rust)

`xstor` is a production-grade, high-performance distributed blob & chunk storage system modeled after **Google Colossus**, written in Rust and engineered end-to-end for **NVMe SSDs** and **100GbE Mellanox ConnectX-6 DX** networks.

---

## System Architecture

<p align="center">
  <img src="docs/architecture.svg" alt="xstor System Architecture" width="100%" />
</p>

### Meta-Shard ChunkStore-Backed LSM-Tree Architecture

<p align="center">
  <img src="docs/meta-lsm-architecture.svg" alt="xstor Meta-Shard LSM-Tree Architecture" width="100%" />
</p>

---

## Key Capabilities

### 1. Control & Metadata Plane (`xstor-cluster`)
- **Production Raft Consensus (`tikv/raft-rs`)**: 5-node embedded Root Raft + range-sharded 3-replica Meta-Shards with deterministic FNV-1a peer IDs and Root-driven homogeneous engine scheduling (`--meta-profile spdk-nvme|raw-uring|ext4-direct`).
- **Disk Role Isolation + Custodian Background Drain**: Explicit `DiskRole::Meta | Data | Any` per physical disk (`--disk <profile>:<path>[:cap_mb][:meta|data|any]` or TOML `role = "meta"`). Root strictly prefers `Meta` disks for Meta-Shard scheduling & failover while excluding them from user data allocation; if extreme failover borrows a `Data` disk, Meta recovers in seconds and Custodian asynchronously rate-limit drains existing user chunks off it.
- **Purpose-Built ChunkStore-Backed LSM-Tree (`meta/lsm.rs`)**: Zero-RocksDB lightweight LSM engine natively backed by `ChunkStore` — active 32-way sharded in-RAM MemTable preserves 2.2M read / 740k write hot paths, while decoupled Flush & Compaction background threads stream ONLY dirty deltas into 4 KiB-paged immutable SSTable Chunks (`O(1)` 4 KiB RAM, zero 2× memory spike), maintain per-SSTable Bloom Filters + Sparse Indices + 16-way Sharded BlockCache, run token-bucket throttled (`XSTOR_COMPACT_MAX_MB_S`) range-overlap L0→L1 K-way compaction (leaving disjoint L1 SSTables untouched), and persist tiny few-KB A/B LSM Manifests.
- **AIMD Adaptive Latency-Target Group-Commit**: Dynamically tunes `max_batch` in `[32, 512]` via commit-latency EWMA (`XSTOR_GC_TARGET_US=800µs`), flushing immediately (`0µs` wait, ~0.19ms) under low concurrency while capping tail latency under 512+ concurrent writers.
- **Strict Commit-Before-Apply + 32-Way Parallel FSM**: Per-key `KeyLatch` serialization, zero-deserialization Leader direct apply, Delta WAL + LSM Manifest persistence, and compact Placement Dictionary deduplication.
- **Production Blob Semantics**: Client-scoped Write Leases, `ForceOpen` lease preemption, request idempotency `(client_id, seq)`, atomic same-shard zero-copy `RenameBlob`, and TTL-configurable **Trash Recycle Bin** (`Delete` / `Restore`).
- **Active/Standby Custodian**: Leader-elected background daemon driving per-physical-disk parallel batched Async GC (`RpcOp::BatchDeleteChunks`), failed-disk chunk repair, and throttled Meta-disk background Drain.

### 2. NVMe Storage Engine (`xstor-io`, `xstor-engine`)
- **1× Zero-Write-Amplification Durable Sync (`append_chunk_sync`)**: Packs `[64B Self-Describing Header | Payload]` into a shared log segment and commits via **1 single NVMe FUA write** (`io_uring RWF_DSYNC` / `SPDK_NVME_IO_FLAGS_FORCE_UNIT_ACCESS`) — zero separate `fdatasync`, zero cross-disk lock contention, full crash recovery.
- **Lock-Free Thread-Local `io_uring` (`types::Fixed(0)`)**: Each worker thread lazily registers a private `IoUring` ring with fixed FD, unlocking full NVMe hardware queue depth (`QD=64..128+`) with zero mutex contention and zero kernel `__fget_light` refcount bouncing.
- **Heterogeneous Multi-Disk Engine**: Single `xstor-server` process manages mixed `spdk-nvme`, `raw-uring`, and `ext4-direct` disks with Dual-Arena (`SmallSlab` + `LargeExtent`) space allocation, `>= 1 MiB` coalesced `BLKDISCARD` TRIM, and hardware SSE4.2 CRC32C verification.

### 3. Userspace Transport & Kernel Bypass (`xstor-utcp`)
- **Mellanox `mlx5` Bifurcated Driver (`XSTOR_UTCP_TRANSPORT=mlx5`)**: Uses `libibverbs` `IBV_QPT_RAW_PACKET` + hardware `IBV_FLOW_SPEC_ETH/IPV6/UDP` Flow Steering (`mlx5_shim.c` + `mlx5.rs`) — **no NIC unbinding, no eBPF, zero impact on host SSH/management traffic**, 100% wire-compatible with standard Ethernet/IPv6/UDP.
- **Hybrid Poll + Hardware MSI-X Interrupt (`ibv_comp_channel`)**: Zero-syscall `ibv_poll_cq` spin on hot bursts (40–70µs cross-host RTT), cleanly sleeping on hardware completion interrupts when idle (0% wasted CPU, no scheduler starvation).
- **Zero-Copy & Zero-Alloc Hot Paths**: Reusable pre-framed `ReadChunk` response buffers, per-stream `pkt_pool` recycling, thread-local `MmsgScratch`, and Raft peer replication over uTCP (`XSTOR_RAFT_TRANSPORT=utcp`).

### 4. Operations, Observability & Chaos Testing (`xstor-ctl`, `scripts/chaos_suite.sh`)
- **Responsive Web Ops Console**: Real-time QPS/IOPS/latency/RSS/Trash dashboards, 24-hour persistent CSV history (`?range=2m|15m|1h|6h|24h`), Prometheus `/metrics` endpoint, and mobile-responsive UI.
- **Chaos Verification Suite**: Automated verification of Leader kill/failover, Custodian Active/Standby failover, disk death & self-healing repair, and Trash delete/restore + Async GC.

---

## Performance Benchmarks

All benchmarks were executed across two physical 100GbE servers (`fdbd:dc05:2:d1e::145` loadgen → `fdbd:dc05:1d:506::46` 64-core storage host with 16× 7.68TB NVMe SSDs and Mellanox ConnectX-6 DX, running all 5 `xstor-server` nodes + 5 Root Raft + 2× 3-replica Meta-Shards + 2 Custodians on a single 64-core machine).

### 1. Single Meta-Shard Real Cross-Host TCP RPC Peak (`xstor-ctl bench-meta`)
*(3-Replica Raft + NVMe FUA WAL, `1024` async tasks, `32` multiplexed connections)*

| Operation | Throughput | P50 Latency | P99 Latency |
|---|---:|---:|---:|
| **Write-RPC (`CreateBlob + CommitBlob`)** | **739,724 QPS** (`369,862 blobs/s`) | 2.67 ms | 3.98 ms |
| **Point Read (`GetBlob`)** | **2,206,997 QPS** | 0.377 ms | 1.310 ms |
| **Range Scan (`ListPrefix(50)`)** | **87,397 QPS** | 1.752 ms | 101.66 ms |

### 2. `xstor-server` 4KiB Real Cross-Host RPC Peak (`xstor-ctl bench-disk`, Cold `O_DIRECT` + CRC32C)

| Target & Transport | Operation (4KiB) | Peak IOPS | Bandwidth | P50 Latency | P99 Latency |
|---|---|---:|---:|---:|---:|
| **Single Disk** (`raw-uring`, `mlx5` 1T) | Write / Read / Del | 7.0k / 10.9k / 15.8k | — | **0.06 / 0.07 / 0.04 ms** | 0.08 / 0.18 / 0.06 ms |
| **Single Disk** (`raw-uring`, QD=64 `mlx5`) | **4KiB Read (CRC32C)** | **232,970 IOPS** | 910 MiB/s | **0.20 ms** | **0.53 ms** |
| **Single Disk** (`raw-uring`, QD=128) | **4KiB FUA Write** | **305,816 IOPS** | 1,195 MiB/s | **0.17 ms** | 4.51 ms |
| **Single Disk** (`spdk-nvme`, QD=64 `mlx5`) | **4KiB FUA Write / Read** | **267,320 / 188,158 IOPS** | 1,044 / 735 MiB/s | **0.11 / 0.22 ms** | 0.35 / 0.57 ms |
| **Single Disk** (`raw-uring`, QD=32) | **4KiB Delete** | **259,779 IOPS** | — | **0.10 ms** | **0.22 ms** |
| **11 Data Disks Aggregate** (`mlx5` QD=176) | **4KiB Read (CRC32C)** | **262,700 IOPS** | 1,026 MiB/s | **0.27 ms** | **0.68 ms** |
| **11 Data Disks Aggregate** (QD=176) | **4KiB Delete** | **457,419 IOPS** | — | **0.11 ms** | 3.99 ms |

### 3. Continuous 3-Way 4KiB Mixed Soak Steady State (`soak` + `soak-meta` + `soak-data` Simultaneously)
*(Running `XSTOR_UTCP_TRANSPORT=mlx5 XSTOR_RAFT_TRANSPORT=utcp` on 1× 64-core storage host)*

| Dimension | Steady-State Result | Notes |
|---|---|---|
| **Meta-Shard Total QPS** | **864,437 QPS** (W `432.2k` + R `427.6k` + D `4.6k`) | Dual-shard balanced (`208.7k` / `223.5k`), Trash `107` |
| **Raft Group-Commit Latency** | **0.76 – 0.77 ms** | AIMD adaptive target `800µs`, 3-replica + NVMe FUA |
| **`xstor-server` Total 4KiB IOPS** | **438,708 IOPS** (`39,882 IOPS/disk` avg) | `node5` up to `127,367 IOPS`, 1,288 MiB/s pure 4KiB |
| **`xstor-server` Server-Side IO Latency** | **Append `0.02–0.03ms` · Read `0.03–0.04ms` · Del `0.00ms`** | 1× NVMe FUA, zero `fdatasync` |
| **End-to-End `soak` (PUT/GET/MV/DEL/RESTORE/LIST)** | **12,852 QPS** (`avg 2.46ms`) | Byte-for-byte verified, **`errs=0, corrupt=0`** |
| **Stability & Resource Footprint** | **0 errors across all 5 nodes & 3 streams** | Node RSS `62–416 MiB`, **18.13% CPU idle headroom** |

---

## Workspace Structure

```text
xstor/
├── Cargo.toml
├── deploy/                 # Onebox 5-node cluster deployment scripts & configs
├── scripts/
│   └── chaos_suite.sh      # Automated 4-scenario chaos & recovery test suite
└── crates/
    ├── xstor-core/         # Core types, 4KiB AlignedBuf & DmaBufPool, SSE4.2 CRC32C, Metrics
    ├── xstor-io/           # BlockDevice, Lock-Free Thread-Local IoUringBackend, SpdkBackend, DirectPosix
    ├── xstor-engine/       # Dual A/B Superblock, Circular WAL, 1× FUA Inline Log, Dual-Arena Allocator, MultiDiskStore
    ├── xstor-utcp/         # Userspace uTCP stack, Mellanox mlx5 Bifurcated Driver (mlx5_shim.c / mlx5.rs), RPC
    ├── xstor-cluster/      # Root Raft, Modular Meta-Shard (`meta/{lsm,group_commit,state,server,client}`), Custodian GC/Repair/Drain, BlobClient SDK
    ├── xstor-server/       # Single-binary multi-role daemon (isolated `root`/`meta`/`data`/`custodian` or hyperconverged `node`)
    └── xstor-ctl/          # Admin CLI, real RPC benchmarks (`bench-meta`, `bench-disk`, `soak*`), Web Ops Console (`web`)
```

---

## Build, Test & Run

```bash
# 1. Run full workspace unit & integration tests
cargo test --workspace

# 2. Build optimized release binaries (auto-links libibverbs if /usr/include/infiniband/verbs.h is present)
cargo build --release --bin xstor-server --bin xstor-ctl

# 2b. Production Role-Isolated Deployment (fault-domain & cgroup isolated, 100% reuses ChunkStore + mlx5)
./target/release/xstor-server root --listen <HOST>:19001 --peers <ROOT_PEERS> --disk spdk:/dev/nvme0n2
./target/release/xstor-server meta --node-id 101 --rack rack-1 --root <ROOT_PEERS> --listen <HOST>:0 --disk spdk:/dev/nvme1n1:meta
./target/release/xstor-server data --node-id 1 --rack rack-1 --root <ROOT_PEERS> --listen <HOST>:19101 --disk iouring:/dev/nvme2n1:data
./target/release/xstor-server custodian --root <ROOT_PEERS> --interval-ms 300
# (Or hyperconverged all-in-one mode for small/edge clusters: `xstor-server node ...`)

# 3. Run real cross-host RPC benchmarks (enable mlx5 bifurcated driver with ulimit -l unlimited)
ulimit -l unlimited
XSTOR_BENCH_WORKERS=32 XSTOR_BENCH_MUX_CONNS=32 \
  ./target/release/xstor-ctl bench-meta --root <ROOT_PEERS> --threads 1024 --ops 300000

XSTOR_UTCP_TRANSPORT=mlx5 \
  ./target/release/xstor-ctl bench-disk --root <ROOT_PEERS> --node 1 --disk 0 --threads 64 --ops 128000

# 4. Run continuous 3-way 4KiB soak workloads
XSTOR_UTCP_TRANSPORT=mlx5 ./target/release/xstor-ctl soak --root <ROOT_PEERS> --threads 32 --duration 0
./target/release/xstor-ctl soak-meta --root <ROOT_PEERS> --threads 512 --duration 0
XSTOR_UTCP_TRANSPORT=mlx5 ./target/release/xstor-ctl soak-data --root <ROOT_PEERS> --threads 110 --duration 0

# 5. Launch Web Ops Console (24h metrics history + Prometheus /metrics)
./target/release/xstor-ctl web --root <ROOT_PEERS> --listen [::]:18080 --log-dir /tmp/xstor-onebox/logs
```
