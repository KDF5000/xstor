use std::fs;
use std::path::Path;

use crate::types::{
    DeploymentProfile, DiskId, DiskSpec, EngineConfig, Result, XstorError, DEFAULT_NVME_MDTS,
};

/// Top-level single-node multi-disk configuration loaded from a TOML file (`--config xstor.toml`).
#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub listen: String,
    pub default_shards: usize,
    pub default_queue_depth: u32,
    pub verify_checksums: bool,
    pub nvme_mdts: usize,
    pub disks: Vec<DiskSpec>,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            listen: "0.0.0.0:9100".to_string(),
            default_shards: 8,
            default_queue_depth: 256,
            verify_checksums: true,
            nvme_mdts: DEFAULT_NVME_MDTS,
            disks: Vec::new(),
        }
    }
}

#[derive(Default)]
struct RawDiskSection {
    id: Option<DiskId>,
    profile: Option<String>,
    role: Option<String>,
    device: Option<String>,
    capacity_mb: Option<u64>,
    shards: Option<usize>,
    queue_depth: Option<u32>,
    polling: Option<bool>,
    direct_io: Option<bool>,
    verify_checksums: Option<bool>,
    nvme_mdts_kb: Option<usize>,
    enable_trim: Option<bool>,
}

impl NodeConfig {
    /// Load node + heterogeneous multi-disk config from a TOML file.
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let content = fs::read_to_string(path.as_ref()).map_err(|e| {
            XstorError::InvalidArgument(format!(
                "failed to read config '{}': {}",
                path.as_ref().display(),
                e
            ))
        })?;
        Self::parse_toml(&content)
    }

    pub fn parse_toml(src: &str) -> Result<Self> {
        let mut cfg = Self::default();
        let mut raw_disks: Vec<RawDiskSection> = Vec::new();
        let mut in_node = false;
        let mut in_disk = false;

        for (line_no, raw_line) in src.lines().enumerate() {
            // Strip inline comments outside quotes.
            let line = strip_comment(raw_line).trim();
            if line.is_empty() {
                continue;
            }
            if line == "[node]" {
                in_node = true;
                in_disk = false;
                continue;
            }
            if line == "[[disks]]" {
                in_node = false;
                in_disk = true;
                raw_disks.push(RawDiskSection::default());
                continue;
            }
            if line.starts_with('[') {
                return Err(XstorError::InvalidArgument(format!(
                    "config line {}: unsupported section '{}'",
                    line_no + 1,
                    line
                )));
            }

            let Some((k, v)) = line.split_once('=') else {
                return Err(XstorError::InvalidArgument(format!(
                    "config line {}: expected key = value, got '{}'",
                    line_no + 1,
                    line
                )));
            };
            let key = k.trim();
            let val = v.trim();

            if in_node {
                match key {
                    "listen" => cfg.listen = unquote(val),
                    "default_shards" => cfg.default_shards = parse_num(val, line_no)?,
                    "default_queue_depth" => cfg.default_queue_depth = parse_num(val, line_no)?,
                    "verify_checksums" => cfg.verify_checksums = parse_bool(val, line_no)?,
                    "nvme_mdts_kb" => {
                        let kb: usize = parse_num(val, line_no)?;
                        cfg.nvme_mdts = kb * 1024;
                    }
                    _ => {
                        return Err(XstorError::InvalidArgument(format!(
                            "config line {}: unknown [node] key '{}'",
                            line_no + 1,
                            key
                        )));
                    }
                }
            } else if in_disk {
                let d = raw_disks.last_mut().unwrap();
                match key {
                    "id" => d.id = Some(parse_num(val, line_no)?),
                    "profile" => d.profile = Some(unquote(val)),
                    "role" => d.role = Some(unquote(val)),
                    "device" => d.device = Some(unquote(val)),
                    "capacity_mb" => d.capacity_mb = Some(parse_num(val, line_no)?),
                    "shards" => d.shards = Some(parse_num(val, line_no)?),
                    "queue_depth" => d.queue_depth = Some(parse_num(val, line_no)?),
                    "polling" => d.polling = Some(parse_bool(val, line_no)?),
                    "direct_io" => d.direct_io = Some(parse_bool(val, line_no)?),
                    "verify_checksums" => d.verify_checksums = Some(parse_bool(val, line_no)?),
                    "nvme_mdts_kb" => d.nvme_mdts_kb = Some(parse_num(val, line_no)?),
                    "enable_trim" => d.enable_trim = Some(parse_bool(val, line_no)?),
                    _ => {
                        return Err(XstorError::InvalidArgument(format!(
                            "config line {}: unknown [[disks]] key '{}'",
                            line_no + 1,
                            key
                        )));
                    }
                }
            } else {
                return Err(XstorError::InvalidArgument(format!(
                    "config line {}: key '{}' outside [node] or [[disks]]",
                    line_no + 1,
                    key
                )));
            }
        }

        if raw_disks.is_empty() {
            return Err(XstorError::InvalidArgument(
                "config must declare at least one [[disks]] entry".into(),
            ));
        }

        for (idx, rd) in raw_disks.into_iter().enumerate() {
            let disk_id = rd.id.unwrap_or(idx as u32);
            let prof_str = rd.profile.ok_or_else(|| {
                XstorError::InvalidArgument(format!("disk {} missing 'profile'", disk_id))
            })?;
            let profile = DeploymentProfile::from_str(&prof_str).ok_or_else(|| {
                XstorError::InvalidArgument(format!(
                    "disk {}: unknown profile '{}'",
                    disk_id, prof_str
                ))
            })?;
            let device_path = rd.device.ok_or_else(|| {
                XstorError::InvalidArgument(format!("disk {} missing 'device'", disk_id))
            })?;

            let engine_cfg = EngineConfig {
                device_path,
                capacity_bytes: rd.capacity_mb.unwrap_or(4096) * 1024 * 1024,
                num_shards: rd.shards.unwrap_or(cfg.default_shards),
                backend: profile.to_backend(),
                queue_depth: rd.queue_depth.unwrap_or(cfg.default_queue_depth),
                enable_polling: rd
                    .polling
                    .unwrap_or(profile == DeploymentProfile::SpdkNvme),
                direct_io: rd.direct_io.unwrap_or(true),
                nvme_mdts: rd
                    .nvme_mdts_kb
                    .map(|kb| kb * 1024)
                    .unwrap_or(cfg.nvme_mdts),
                enable_trim: rd.enable_trim.unwrap_or(true),
                verify_checksums: rd.verify_checksums.unwrap_or(cfg.verify_checksums),
                ..EngineConfig::default()
            };

            let role = match rd.role {
                Some(ref r) => crate::types::DiskRole::from_str_opt(r).ok_or_else(|| {
                    XstorError::InvalidArgument(format!("disk {}: unknown role '{}'", disk_id, r))
                })?,
                None => crate::types::DiskRole::Any,
            };

            cfg.disks.push(DiskSpec {
                disk_id,
                profile,
                role,
                config: engine_cfg,
            });
        }

        Ok(cfg)
    }
}

fn strip_comment(line: &str) -> &str {
    let mut in_quotes = false;
    for (i, ch) in line.char_indices() {
        match ch {
            '"' => in_quotes = !in_quotes,
            '#' if !in_quotes => return &line[..i],
            _ => {}
        }
    }
    line
}

fn unquote(val: &str) -> String {
    let v = val.trim();
    if v.len() >= 2 && ((v.starts_with('"') && v.ends_with('"')) || (v.starts_with('\'') && v.ends_with('\''))) {
        v[1..v.len() - 1].to_string()
    } else {
        v.to_string()
    }
}

fn parse_num<T: std::str::FromStr>(val: &str, line_no: usize) -> Result<T> {
    val.trim().parse::<T>().map_err(|_| {
        XstorError::InvalidArgument(format!(
            "config line {}: invalid number '{}'",
            line_no + 1,
            val
        ))
    })
}

fn parse_bool(val: &str, line_no: usize) -> Result<bool> {
    match val.trim().to_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        _ => Err(XstorError::InvalidArgument(format!(
            "config line {}: invalid bool '{}'",
            line_no + 1,
            val
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_node_toml_config() {
        let toml = r#"
[node]
listen = "0.0.0.0:9200"
default_shards = 8
verify_checksums = true

[[disks]]
id = 0
profile = "ext4-direct"
device = "/data01/xstor_d0.img"
capacity_mb = 3072

[[disks]]
id = 1
profile = "raw-uring"
device = "/dev/nvme11n1p1"
shards = 16
queue_depth = 512

[[disks]]
id = 2
profile = "spdk-nvme"
device = "trtype:PCIe traddr:0000:9c:00.0"
polling = true
"#;
        let cfg = NodeConfig::parse_toml(toml).unwrap();
        assert_eq!(cfg.listen, "0.0.0.0:9200");
        assert_eq!(cfg.disks.len(), 3);
        assert_eq!(cfg.disks[0].profile, DeploymentProfile::Ext4Direct);
        assert_eq!(cfg.disks[1].profile, DeploymentProfile::RawIoUring);
        assert_eq!(cfg.disks[1].config.num_shards, 16);
        assert_eq!(cfg.disks[2].profile, DeploymentProfile::SpdkNvme);
        assert_eq!(
            cfg.disks[2].config.device_path,
            "trtype:PCIe traddr:0000:9c:00.0"
        );
        assert!(cfg.disks[2].config.enable_polling);
    }
}
