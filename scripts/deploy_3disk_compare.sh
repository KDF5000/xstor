#!/usr/bin/env bash
# Single-Process Heterogeneous Multi-Disk Deployment & Benchmark on dc05-p1d-t506-n046:
#   ONE xstor-server process simultaneously manages 3 NVMe SSDs with 3 different profiles:
#     - disk0 (/data01): ext4-direct (POSIX O_DIRECT)
#     - disk1 (/data02): raw-uring   (io_uring + Fixed FD + ReadFixed/WriteFixed)
#     - disk2 (/data03): spdk-nvme   (SPDK Poll-Mode Qpair / native VFIO with --features spdk)
set -euo pipefail

BIN="${1:-/tmp/xstor-tiger/xstor-server}"
NUMA_CPUS="${NUMA_CPUS:-16-31,48-63}"
THREADS="${THREADS:-8}"
SHARDS="${SHARDS:-8}"
CAP_MB="${CAP_MB:-2048}"

taskset -c "${NUMA_CPUS}" "${BIN}" bench \
  --threads "${THREADS}" --shards "${SHARDS}" \
  --disk "ext4:/data01/xstor_md_d0.img:${CAP_MB}" \
  --disk "iouring:/data02/xstor_md_d1.img:${CAP_MB}" \
  --disk "spdk:/data03/xstor_md_d2.img:${CAP_MB}"

# --- Single-Process Production Daemon Example (uTCP :9100 serving all 3 heterogeneous disks) ---
# taskset -c 16-31,48-63 "${BIN}" serve --listen 0.0.0.0:9100 --shards 8 \
#   --disk ext4:/data01/xstor_d0.img:4096 \
#   --disk iouring:/dev/nvme11n1p1 \
#   --disk "spdk:trtype:PCIe traddr:0000:9c:00.0"
