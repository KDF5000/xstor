# xstor — Colossus-Style Single-Node NVMe Storage Engine (Rust)

`xstor` is a high-performance, single-node distributed storage engine modeled after **Google Colossus D-server (Chunkserver)**, written in Rust and tailored exclusively for **NVMe SSDs**.

## Key Features

- **Colossus Chunk Architecture**: Append-only chunks (`Open -> Sealed -> Deleted`) identified by `(ChunkId, ChunkVersion)`, with per-extent hardware-accelerated **SSE4.2 CRC32C** checksums and zero-filesystem raw NVMe block layout (dual A/B Superblocks + circular Metadata WAL ring).
- **Dual-Backend NVMe I/O (`xstor-io`)**:
  - **`io_uring` (`IoUringBackend`)**: Linux `io_uring` with `O_DIRECT`, batched SQE submission (`submit_batch`), and optional `IORING_SETUP_SQPOLL`.
  - **SPDK (`SpdkBackend`)**: Native SPDK C-ABI FFI (`--features spdk`) for PCIe VFIO NVMe devices + a userspace lock-free NVMe SQ/CQ poll-mode queue-pair engine for out-of-the-box execution and benchmarking.
  - **`DirectPosixBackend`**: `O_DIRECT` `pread`/`pwrite` fallback.
- **Dual-Path Small I/O & Large I/O Optimization**:
  - **Small I/O (≤ 64 KiB)**: Isolated **Small-Slab Arena** (prevents fragmentation of large extents), size-classed 4KiB DMA buffer pool (`DmaBufPool`), and single-SQE low-latency dispatch.
  - **Large I/O (> 64 KiB)**: Contiguous **Large-Extent Arena** (best-fit BTreeMap with neighbor coalescing) + automatic **NVMe MDTS (128 KiB) parallel batch pipelining** across NVMe queue pairs.
  - **NVMe SSD Native**: 4KiB LBA alignment, `BLKDISCARD` / punch-hole TRIM on chunk deletion, and sharded per-core metadata partitions.
- **Userspace uTCP Protocol & Storage RPC (`xstor-utcp`)**:
  - Reliable, connection-oriented userspace transport (`SYN`/`SYN|ACK`/`ACK`/`FIN`, 32-byte aligned wire header, CRC32C integrity, sliding window, 32-bit SACK, Jacobson/Karels SRTT/RTO, Fast Retransmit, AIMD congestion control) over a pluggable `PacketTransport` (UDP default; extensible to DPDK / AF_XDP / RDMA-UD).
  - Binary Storage RPC (`CreateChunk`, `AppendChunk`, `ReadChunk`, `SealChunk`, `DeleteChunk`, `StatChunk`, `Sync`, `Ping`).

## Workspace Structure

```text
xstor/
├── Cargo.toml
└── crates/
    ├── xstor-core/     # Types, 4KiB AlignedBuf & DmaBufPool, SSE4.2 CRC32C, Metrics
    ├── xstor-io/       # BlockDevice trait, IoUringBackend, SpdkBackend, NvmeIoScheduler
    ├── xstor-engine/   # Dual A/B Superblock, Circular WAL, Dual-Arena Allocator, ChunkStore
    ├── xstor-utcp/     # uTCP protocol stack (wire, transport, congestion/SACK, RPC)
    └── xstor-server/   # Runnable D-server daemon (`serve`) & benchmark suite (`bench`)
```

## Build, Test & Benchmark

```bash
# Run all unit & end-to-end tests
cargo test --workspace

# Build release binary
cargo build --release -p xstor-server

# Run single-process heterogeneous multi-disk benchmark via TOML config
./target/release/xstor-server bench --config config/xstor.toml --threads 8

# Start single-process multi-disk Colossus D-Server over uTCP (per-disk profile in config/xstor.toml)
./target/release/xstor-server serve --config config/xstor.toml
```
