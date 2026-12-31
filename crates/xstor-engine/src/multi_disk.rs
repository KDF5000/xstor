use std::sync::Arc;

use xstor_core::{
    ChunkId, ChunkMeta, ChunkVersion, DeploymentProfile, DiskId, DiskRole, DiskSpec, Result,
    XstorError,
};

use crate::store::{ChunkStore, StoreStats};

/// One managed disk inside a single-process `MultiDiskStore`.
pub struct DiskEntry {
    pub disk_id: DiskId,
    pub profile: DeploymentProfile,
    pub role: DiskRole,
    pub device_path: String,
    pub store: Arc<ChunkStore>,
}

/// Zero-Memory, Lock-Free Heterogeneous Multi-Disk Colossus D-Server Store.
///
/// Follows Google Colossus (Curator + D-server) architecture:
/// - **Master/Curator owns `(node_addr, disk_id, chunk_id)` placement** — `xstor-server`
///   maintains **ZERO** global `chunk_id -> disk_id` memory map and **ZERO** cross-disk locks!
/// - Every data-plane operation carries an explicit `disk_id` and routes in **O(1)** via direct
///   array indexing (`slots[disk_id]`) to that disk's independent `ChunkStore`.
/// - Each disk in the same process can run an independent profile (`ext4-direct`, `raw-uring`,
///   `spdk-nvme`) with full fault isolation and parallel startup recovery.
pub struct MultiDiskStore {
    disks: Vec<DiskEntry>,
    /// Direct O(1) lookup table indexed by `disk_id` (no HashMap, no lock!).
    slots: Vec<Option<usize>>,
}

impl MultiDiskStore {
    /// Open all configured heterogeneous disks in the same process (no global chunk directory!).
    pub fn open(specs: Vec<DiskSpec>) -> Result<Self> {
        if specs.is_empty() {
            return Err(XstorError::InvalidArgument(
                "MultiDiskStore requires at least one disk".into(),
            ));
        }

        let max_id = specs.iter().map(|s| s.disk_id as usize).max().unwrap_or(0);
        let mut slots = vec![None; max_id + 1];
        let mut disks = Vec::with_capacity(specs.len());

        for (idx, spec) in specs.into_iter().enumerate() {
            let did = spec.disk_id as usize;
            if slots[did].is_some() {
                return Err(XstorError::InvalidArgument(format!(
                    "duplicate disk_id {}",
                    spec.disk_id
                )));
            }
            let device_path = spec.config.device_path.clone();
            let store = Arc::new(ChunkStore::open(spec.config)?);
            slots[did] = Some(idx);
            disks.push(DiskEntry {
                disk_id: spec.disk_id,
                profile: spec.profile,
                role: spec.role,
                device_path,
                store,
            });
        }

        Ok(Self { disks, slots })
    }

    /// Wrap an existing single `ChunkStore` as a 1-disk `MultiDiskStore`.
    pub fn from_single(
        disk_id: DiskId,
        profile: DeploymentProfile,
        device_path: String,
        store: Arc<ChunkStore>,
    ) -> Self {
        let mut slots = vec![None; disk_id as usize + 1];
        slots[disk_id as usize] = Some(0);
        Self {
            disks: vec![DiskEntry {
                disk_id,
                profile,
                role: DiskRole::Any,
                device_path,
                store,
            }],
            slots,
        }
    }

    #[inline]
    pub fn disks(&self) -> &[DiskEntry] {
        &self.disks
    }

    /// O(1) lock-free lookup of a disk by `disk_id`.
    #[inline]
    pub fn disk(&self, disk_id: DiskId) -> Option<&DiskEntry> {
        let idx = (*self.slots.get(disk_id as usize)?)?;
        self.disks.get(idx)
    }

    #[inline]
    fn resolve(&self, disk_id: DiskId) -> Result<&DiskEntry> {
        self.disk(disk_id)
            .ok_or_else(|| XstorError::InvalidArgument(format!("unknown disk_id {}", disk_id)))
    }

    #[inline]
    pub fn create_chunk(
        &self,
        disk_id: DiskId,
        chunk_id: ChunkId,
        version: ChunkVersion,
    ) -> Result<()> {
        self.resolve(disk_id)?.store.create_chunk(chunk_id, version)
    }

    #[inline]
    pub fn append_chunk(&self, disk_id: DiskId, chunk_id: ChunkId, data: &[u8]) -> Result<u64> {
        self.resolve(disk_id)?.store.append_chunk(chunk_id, data)
    }

    /// 1× Zero-Write-Amplification Durable Sync Append (Self-Describing Inline Log + NVMe FUA):
    /// commits data + header in 1 single hardware FUA write (`RWF_DSYNC` / SPDK FUA) with
    /// zero `fdatasync` and zero cross-disk lock contention.
    #[inline]
    pub fn append_chunk_sync(
        &self,
        disk_id: DiskId,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> Result<u64> {
        self.resolve(disk_id)?
            .store
            .append_chunk_sync(chunk_id, data)
    }

    /// Flush WAL + NVMe write cache on a single target disk (never touches sibling disks / Meta-WAL).
    #[inline]
    pub fn sync_disk(&self, disk_id: DiskId) -> Result<()> {
        self.resolve(disk_id)?.store.sync()
    }

    #[inline]
    pub fn read_chunk(
        &self,
        disk_id: DiskId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>> {
        self.resolve(disk_id)?
            .store
            .read_chunk(chunk_id, offset, len)
    }

    #[inline]
    pub fn read_chunk_into(
        &self,
        disk_id: DiskId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
        out: &mut Vec<u8>,
    ) -> Result<usize> {
        self.resolve(disk_id)?
            .store
            .read_chunk_into(chunk_id, offset, len, out)
    }

    #[inline]
    pub fn seal_chunk(&self, disk_id: DiskId, chunk_id: ChunkId) -> Result<()> {
        self.resolve(disk_id)?.store.seal_chunk(chunk_id)
    }

    #[inline]
    pub fn delete_chunk(&self, disk_id: DiskId, chunk_id: ChunkId) -> Result<()> {
        self.resolve(disk_id)?.store.delete_chunk(chunk_id)
    }

    #[inline]
    pub fn stat_chunk(&self, disk_id: DiskId, chunk_id: ChunkId) -> Result<ChunkMeta> {
        self.resolve(disk_id)?.store.stat_chunk(chunk_id)
    }

    pub fn stat_chunk_summary(
        &self,
        disk_id: DiskId,
        chunk_id: ChunkId,
    ) -> Result<(xstor_core::ChunkState, ChunkVersion, u64)> {
        self.resolve(disk_id)?.store.stat_chunk_summary(chunk_id)
    }

    /// Flush WAL + NVMe write cache on every managed disk.
    pub fn sync_all(&self) -> Result<()> {
        for d in &self.disks {
            d.store.sync()?;
        }
        Ok(())
    }

    pub fn stats_per_disk(&self) -> Vec<(DiskId, DeploymentProfile, String, StoreStats)> {
        self.disks
            .iter()
            .map(|d| (d.disk_id, d.profile, d.device_path.clone(), d.store.stats()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_multi_disk_heterogeneous_store_and_recovery() {
        let pid = std::process::id();
        let p0 = format!("/tmp/xstor_md_ext4_{}.img", pid);
        let p1 = format!("/tmp/xstor_md_uring_{}.img", pid);
        let p2 = format!("/tmp/xstor_md_spdk_{}.img", pid);
        for p in [&p0, &p1, &p2] {
            let _ = std::fs::remove_file(p);
        }

        let make_specs = || {
            vec![
                DiskSpec::parse_cli(0, &format!("ext4:{}:16", p0), 2, 16, false, true).unwrap(),
                DiskSpec::parse_cli(1, &format!("iouring:{}:16", p1), 2, 16, false, true).unwrap(),
                DiskSpec::parse_cli(2, &format!("spdk:{}:16", p2), 2, 16, false, true).unwrap(),
            ]
        };

        {
            let node = MultiDiskStore::open(make_specs()).unwrap();
            assert_eq!(node.disks().len(), 3);
            assert_eq!(node.disk(0).unwrap().profile, DeploymentProfile::Ext4Direct);
            assert_eq!(node.disk(1).unwrap().profile, DeploymentProfile::RawIoUring);
            assert_eq!(node.disk(2).unwrap().profile, DeploymentProfile::SpdkNvme);

            // Explicit disk_id routing (zero global chunk_dir map!).
            node.create_chunk(0, 100, 1).unwrap();
            node.create_chunk(1, 200, 1).unwrap();
            node.create_chunk(2, 300, 1).unwrap();

            node.append_chunk(0, 100, &vec![0x11u8; 4096]).unwrap();
            node.append_chunk(1, 200, &vec![0x22u8; 4096]).unwrap();
            node.append_chunk(2, 300, &vec![0x33u8; 4096]).unwrap();
            node.sync_all().unwrap();
        }

        // Reopen single process and verify all 3 heterogeneous disks recover cleanly!
        {
            let node = MultiDiskStore::open(make_specs()).unwrap();
            assert_eq!(node.read_chunk(0, 100, 0, 4096).unwrap(), vec![0x11u8; 4096]);
            assert_eq!(node.read_chunk(1, 200, 0, 4096).unwrap(), vec![0x22u8; 4096]);
            assert_eq!(node.read_chunk(2, 300, 0, 4096).unwrap(), vec![0x33u8; 4096]);
        }

        for p in [&p0, &p1, &p2] {
            let _ = std::fs::remove_file(p);
        }
    }
}
