#!/usr/bin/env bash
# Production-Grade 7-Process Onebox Distributed Blob Cluster on dc05-p1d-t506-n046
# Uses ALL 16 Solidigm 7.68TB NVMe SSDs (~108.6 TiB total real capacity):
#   - 11x Raw NVMe Block Devices (/dev/nvme{1,3,4,6,7,9,10,11,13,14,16}n1) for raw-uring & spdk-nvme (7.0 TiB each)
#   - 5x ext4 O_DIRECT Volumes (/data{03,06,09,12,15}/xstor_dXX.dat) for ext4-direct (6.35 TiB each)
#   - 5-Node Root Raft Group       : 127.0.0.1:19001..19005 (across node1..node5, quorum 3/5)
#   - 3-Replica Meta-Shard 0 ["".."k")   : node1:19011, node2:19012, node3:19013 (quorum 2/3)
#   - 3-Replica Meta-Shard 1 ["k"..+inf) : node2:19022, node3:19023, node4:19024 (quorum 2/3)
#   - 1 Stateless Custodian Process (Coordinator + Worker, polls 5-node Root Raft Group)
#   - 1 Web Ops Console (xstor-ctl web on [::]:18080)
set -euo pipefail

ACTION="${1:-start}"
BIN_DIR="${BIN_DIR:-/tmp/xstor-onebox}"
CFG_DIR="${BIN_DIR}/conf"
LOG_DIR="${BIN_DIR}/logs"
SERVER="${BIN_DIR}/xstor-server"
CTL="${BIN_DIR}/xstor-ctl"

ROOT_PEERS="127.0.0.1:19001,127.0.0.1:19002,127.0.0.1:19003,127.0.0.1:19004,127.0.0.1:19005"
META0_PEERS="127.0.0.1:19011,127.0.0.1:19012,127.0.0.1:19013"
META1_PEERS="127.0.0.1:19022,127.0.0.1:19023,127.0.0.1:19024"

RAW_DEVS=(
  /dev/nvme10n1 /dev/nvme11n1
  /dev/nvme13n1 /dev/nvme14n1
  /dev/nvme16n1 /dev/nvme1n1
  /dev/nvme3n1  /dev/nvme4n1
  /dev/nvme6n1  /dev/nvme7n1
  /dev/nvme9n1
)
RAW_MOUNTS=(
  /data01 /data02
  /data04 /data05
  /data07 /data08
  /data10 /data11
  /data13 /data14
  /data16
)
EXT4_FILES=(
  /data03/xstor_d03.dat
  /data06/xstor_d06.dat
  /data09/xstor_d09.dat
  /data12/xstor_d12.dat
  /data15/xstor_d15.dat
)

stop_all() {
  pkill -f "[x]stor-server node" 2>/dev/null || true
  pkill -f "[x]stor-server custodian" 2>/dev/null || true
  pkill -f "[x]stor-ctl web" 2>/dev/null || true
  sleep 0.5
}

prepare_raw_disks() {
  echo "[onebox] Unmounting 11 raw NVMe disks for direct raw-uring / spdk-nvme access..."
  for m in "${RAW_MOUNTS[@]}"; do
    if mountpoint -q "${m}" 2>/dev/null; then
      umount "${m}"
    fi
  done
  for dev in "${RAW_DEVS[@]}"; do
    if [ -b "${dev}" ]; then
      wipefs -a "${dev}p1" 2>/dev/null || true
      wipefs -a "${dev}" 2>/dev/null || true
      dd if=/dev/zero of="${dev}" bs=1M count=8 oflag=direct status=none 2>/dev/null || \
        dd if=/dev/zero of="${dev}" bs=1M count=8 status=none
    fi
  done
  partprobe 2>/dev/null || true

  # Remove old 512MiB test images and ext4 data files on format
  for i in $(seq -w 1 16); do
    rm -f "/data${i}/xstor_onebox_d${i}.img" 2>/dev/null || true
  done
  for f in "${EXT4_FILES[@]}"; do
    rm -f "${f}" 2>/dev/null || true
  done
}

gen_configs() {
  mkdir -p "${CFG_DIR}" "${LOG_DIR}"

  # 6500000 MiB = ~6.35 TiB on each 6.6 TiB free ext4 volume (instant fallocate)
  cat > "${CFG_DIR}/node1.toml" <<'EOF'
[node]
listen = "127.0.0.1:19101"
default_shards = 4
verify_checksums = true
[[disks]]
id = 0
profile = "raw-uring"
device = "/dev/nvme10n1"
[[disks]]
id = 1
profile = "spdk-nvme"
device = "/dev/nvme11n1"
[[disks]]
id = 2
profile = "ext4-direct"
device = "/data03/xstor_d03.dat"
capacity_mb = 6500000
EOF

  cat > "${CFG_DIR}/node2.toml" <<'EOF'
[node]
listen = "127.0.0.1:19102"
default_shards = 4
verify_checksums = true
[[disks]]
id = 0
profile = "raw-uring"
device = "/dev/nvme13n1"
[[disks]]
id = 1
profile = "spdk-nvme"
device = "/dev/nvme14n1"
[[disks]]
id = 2
profile = "ext4-direct"
device = "/data06/xstor_d06.dat"
capacity_mb = 6500000
EOF

  cat > "${CFG_DIR}/node3.toml" <<'EOF'
[node]
listen = "127.0.0.1:19103"
default_shards = 4
verify_checksums = true
[[disks]]
id = 0
profile = "raw-uring"
device = "/dev/nvme16n1"
[[disks]]
id = 1
profile = "spdk-nvme"
device = "/dev/nvme1n1"
[[disks]]
id = 2
profile = "ext4-direct"
device = "/data09/xstor_d09.dat"
capacity_mb = 6500000
EOF

  cat > "${CFG_DIR}/node4.toml" <<'EOF'
[node]
listen = "127.0.0.1:19104"
default_shards = 4
verify_checksums = true
[[disks]]
id = 0
profile = "raw-uring"
device = "/dev/nvme3n1"
[[disks]]
id = 1
profile = "spdk-nvme"
device = "/dev/nvme4n1"
[[disks]]
id = 2
profile = "ext4-direct"
device = "/data12/xstor_d12.dat"
capacity_mb = 6500000
EOF

  cat > "${CFG_DIR}/node5.toml" <<'EOF'
[node]
listen = "127.0.0.1:19105"
default_shards = 4
verify_checksums = true
[[disks]]
id = 0
profile = "raw-uring"
device = "/dev/nvme6n1"
[[disks]]
id = 1
profile = "spdk-nvme"
device = "/dev/nvme7n1"
[[disks]]
id = 2
profile = "ext4-direct"
device = "/data15/xstor_d15.dat"
capacity_mb = 6500000
[[disks]]
id = 3
profile = "raw-uring"
device = "/dev/nvme9n1"
EOF
}

start_procs() {
  gen_configs
  local META_PROFILE="${XSTOR_META_PROFILE:-spdk-nvme}"
  echo "[onebox] Launching 5 Production xstor-server Nodes (Root-Driven Meta-Shard Scheduling, profile=${META_PROFILE})..."
  for nid in 1 2 3 4 5; do
    nohup "${SERVER}" node --node-id "${nid}" --rack "rack-${nid}" --config "${CFG_DIR}/node${nid}.toml" \
      --root "${ROOT_PEERS}" --root-listen "127.0.0.1:1900${nid}" --root-peers "${ROOT_PEERS}" \
      --root-disk "${META_PROFILE}" --meta-profile "${META_PROFILE}" \
      > "${LOG_DIR}/node${nid}.log" 2>&1 &
  done

  nohup "${SERVER}" custodian --root "${ROOT_PEERS}" --interval-ms 300 \
    > "${LOG_DIR}/custodian.log" 2>&1 &

  nohup "${CTL}" web --root "${ROOT_PEERS}" --listen "[::]:18080" --log-dir "${LOG_DIR}" \
    > "${LOG_DIR}/web.log" 2>&1 &

  echo "[onebox] Waiting for 5-node Root Raft election & disk registration (2.5s)..."
  sleep 2.5
  "${CTL}" meta set-profile --root "${ROOT_PEERS}" "${META_PROFILE}" >/dev/null 2>&1 || true
  if ! "${CTL}" status --root "${ROOT_PEERS}" 2>/dev/null | grep -q "placements("; then
    echo "[onebox] Scheduling homogeneous 3-replica Meta-Shards via Root (profile=${META_PROFILE})..."
    "${CTL}" meta schedule --root "${ROOT_PEERS}" --shard 0 --start "" --end k --replicas 3 --base-port 19010
    "${CTL}" meta schedule --root "${ROOT_PEERS}" --shard 1 --start k --end "" --replicas 3 --base-port 19010
  fi
  echo "[onebox] Waiting for xstor-server Reconcilers & Meta-Shard Raft elections (2.5s)..."
  sleep 2.5
  "${CTL}" status --root "${ROOT_PEERS}"
  echo "[onebox] Web Ops Console ready at http://[::]:18080"
}

case "${ACTION}" in
  stop)
    stop_all
    echo "[onebox] Stopped all xstor processes (data on NVMe disks preserved)."
    ;;
  status)
    ps -ef | grep -E "(xstor-server (node|custodian)|xstor-ctl web)" | grep -v grep || true
    "${CTL}" status --root "${ROOT_PEERS}"
    ;;
  format-start)
    stop_all
    prepare_raw_disks
    start_procs
    ;;
  start)
    stop_all
    start_procs
    ;;
  *)
    echo "Usage: $0 {start|format-start|stop|status}"
    exit 1
    ;;
esac
