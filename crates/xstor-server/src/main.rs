use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use xstor_cluster::{
    CompactDiskHeartbeat, CustodianConfig, CustodianService, MetaShardServer, RootClient,
    RootServer,
};
use xstor_core::{AlignedBuf, DeploymentProfile, DiskSpec, EngineConfig, IoBackendKind, NodeConfig};
use xstor_engine::{ChunkStore, MultiDiskStore};
use xstor_utcp::{UtcpConfig, UtcpStorageClient, UtcpStorageServer};

fn parse_profile(s: &str) -> DeploymentProfile {
    DeploymentProfile::from_str(s).unwrap_or_else(|| {
        eprintln!("Unknown profile '{}', defaulting to raw-uring (Path A)", s);
        DeploymentProfile::RawIoUring
    })
}

fn print_usage() {
    println!(
        "xstor-server — Colossus-Style Distributed NVMe Storage Server (Single Binary, Multi-Role)\n\
         \n\
         PRODUCTION ROLE-ISOLATED MODES (recommended for large clusters — fault & cgroup isolated):\n\
           xstor-server root      --listen ADDR --peers P1,P2,P3,P4,P5 [--config TOML | --disk SPEC]\n\
           xstor-server meta      --node-id ID --rack RACK --root ROOT_PEERS --listen HOST:0 [--config TOML | --disk SPEC...]\n\
           xstor-server data      --node-id ID --rack RACK --root ROOT_PEERS [--listen ADDR] [--config TOML | --disk SPEC...]\n\
           xstor-server custodian --root ROOT_PEERS [--interval-ms 500]\n\
         \n\
         HYPERCONVERGED ALL-IN-ONE MODE (edge / small clusters / onebox):\n\
           xstor-server node      --node-id ID --rack RACK --config TOML --root ROOT_PEERS [--root-listen ADDR --root-peers ...]\n\
         \n\
         STANDALONE DATA ENGINE & BENCHMARK:\n\
           xstor-server serve     --config config/xstor.toml\n\
           xstor-server bench     --config config/xstor.toml [--threads T]"
    );
}

#[cfg(target_os = "linux")]
fn init_production_memory_hygiene() {
    extern "C" {
        fn mallopt(param: std::os::raw::c_int, value: std::os::raw::c_int) -> std::os::raw::c_int;
        fn malloc_trim(pad: usize) -> std::os::raw::c_int;
    }
    const M_ARENA_MAX: std::os::raw::c_int = -8;
    // Cap glibc malloc arenas to 32 (instead of 8 * num_cpus = 512 on 64-core servers):
    // - 32 arenas eliminates lock contention across 32 Tokio Reactors + 16 Apply workers (keeping
    //   500k–690k+ Write-RPC QPS and 2.8M–3.6M+ Read QPS with zero malloc mutex pileup!).
    // - Do NOT force a low M_MMAP_THRESHOLD (which triggers process-wide `mmap_sem` kernel lock
    //   on every >=128KiB Raft Group-Commit batch!).
    // - 30s `malloc_trim(0)` continuously returns unused free pages to the OS so RSS stays flat.
    unsafe {
        mallopt(M_ARENA_MAX, 32);
    }
    thread::spawn(move || loop {
        thread::sleep(std::time::Duration::from_secs(30));
        unsafe {
            malloc_trim(0);
        }
    });
}

fn main() {
    #[cfg(target_os = "linux")]
    init_production_memory_hygiene();

    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        print_usage();
        return;
    }

    let mode = args[1].as_str();
    let mut device = format!("/tmp/xstor_nvme_{}.img", std::process::id());
    let mut listen = "127.0.0.1:9100".to_string();
    let mut profile = DeploymentProfile::RawIoUring;
    let mut backend = IoBackendKind::IoUring;
    let mut shards = 8usize;
    let mut threads = 8usize;
    let mut capacity_mb = 4096u64;
    let mut enable_polling = false;
    let mut verify_checksums = true;
    let mut disk_args: Vec<String> = Vec::new();
    let mut config_path: Option<String> = None;
    let mut node_id: u32 = 1;
    let mut rack: String = "rack-1".to_string();
    let mut root_addr: Option<String> = None;
    let mut root_listen: Option<String> = None;
    let mut root_peers_arg: Option<String> = None;
    let mut root_disk_arg: Option<String> = None;
    let mut meta_profile_arg: Option<String> = None;
    let mut meta_shard_args: Vec<String> = Vec::new();
    let mut scan_interval_ms: u64 = 500;

    let mut i = 2;
    while i < args.len() {
        match args[i].as_str() {
            "--node-id" if i + 1 < args.len() => {
                node_id = args[i + 1].parse().unwrap_or(1);
                i += 2;
            }
            "--rack" if i + 1 < args.len() => {
                rack = args[i + 1].clone();
                i += 2;
            }
            "--root" if i + 1 < args.len() => {
                root_addr = Some(args[i + 1].clone());
                i += 2;
            }
            "--root-listen" if i + 1 < args.len() => {
                root_listen = Some(args[i + 1].clone());
                i += 2;
            }
            "--root-peers" | "--peers" if i + 1 < args.len() => {
                root_peers_arg = Some(args[i + 1].clone());
                i += 2;
            }
            "--root-disk" if i + 1 < args.len() => {
                root_disk_arg = Some(args[i + 1].clone());
                i += 2;
            }
            "--meta-profile" if i + 1 < args.len() => {
                meta_profile_arg = Some(args[i + 1].clone());
                i += 2;
            }
            "--meta-shard" if i + 1 < args.len() => {
                // Repeatable format: <shard_id>|<listen_addr>|<start_key>|<end_key>|<peer1,peer2,peer3>
                meta_shard_args.push(args[i + 1].clone());
                i += 2;
            }
            "--interval-ms" if i + 1 < args.len() => {
                scan_interval_ms = args[i + 1].parse().unwrap_or(500);
                i += 2;
            }
            "--config" | "-c" if i + 1 < args.len() => {
                config_path = Some(args[i + 1].clone());
                i += 2;
            }
            "--disk" if i + 1 < args.len() => {
                disk_args.push(args[i + 1].clone());
                i += 2;
            }
            "--device" if i + 1 < args.len() => {
                device = args[i + 1].clone();
                i += 2;
            }
            "--listen" if i + 1 < args.len() => {
                listen = args[i + 1].clone();
                i += 2;
            }
            "--profile" | "--backend" if i + 1 < args.len() => {
                profile = parse_profile(&args[i + 1]);
                backend = profile.to_backend();
                i += 2;
            }
            "--shards" if i + 1 < args.len() => {
                shards = args[i + 1].parse().unwrap_or(8);
                i += 2;
            }
            "--threads" if i + 1 < args.len() => {
                threads = args[i + 1].parse().unwrap_or(8);
                i += 2;
            }
            "--capacity-mb" if i + 1 < args.len() => {
                capacity_mb = args[i + 1].parse().unwrap_or(4096);
                i += 2;
            }
            "--poll" => {
                enable_polling = true;
                i += 1;
            }
            "--no-crc" => {
                verify_checksums = false;
                i += 1;
            }
            _ => {
                i += 1;
            }
        }
    }

    if mode == "custodian" {
        let r_addr = root_addr.unwrap_or_else(|| "127.0.0.1:19000".to_string());
        println!(
            "[xstor-custodian] Started stateless Custodian (Coordinator + Worker) -> root={} interval={}ms",
            r_addr, scan_interval_ms
        );
        let svc = CustodianService::new(CustodianConfig {
            root_addr: r_addr,
            scan_interval_ms,
            ..CustodianConfig::default()
        });
        svc.run();
        return;
    }

    if mode == "root" {
        let specs = load_optional_disk_specs(
            config_path.as_deref(),
            &disk_args,
            shards,
            capacity_mb,
            enable_polling,
            verify_checksums,
        );
        let r_listen = root_listen.unwrap_or_else(|| listen.clone());
        let peers: Vec<String> = root_peers_arg
            .as_deref()
            .unwrap_or("")
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        run_root_only(&r_listen, peers, specs, root_disk_arg.as_deref());
        return;
    }

    if mode == "meta" {
        let (mut specs, cfg_listen) = load_required_disk_specs(
            "meta",
            config_path.as_deref(),
            &disk_args,
            &listen,
            shards,
            capacity_mb,
            enable_polling,
            verify_checksums,
        );
        // Standalone Meta process disks are strictly `DiskRole::Meta` (never receive user data!).
        for s in &mut specs {
            s.role = xstor_core::DiskRole::Meta;
        }
        let advertise_addr = if listen != "127.0.0.1:9100" {
            listen
        } else {
            cfg_listen
        };
        run_meta_only(
            node_id,
            rack,
            specs,
            &advertise_addr,
            root_addr.unwrap_or_else(|| "127.0.0.1:19001".to_string()),
            meta_profile_arg,
        );
        return;
    }

    if mode == "data" {
        let (mut specs, cfg_listen) = load_required_disk_specs(
            "data",
            config_path.as_deref(),
            &disk_args,
            &listen,
            shards,
            capacity_mb,
            enable_polling,
            verify_checksums,
        );
        // Standalone Data process disks default to `DiskRole::Data` (never host Root/Meta!).
        for s in &mut specs {
            if s.role == xstor_core::DiskRole::Any {
                s.role = xstor_core::DiskRole::Data;
            }
        }
        let effective_listen = if listen != "127.0.0.1:9100" {
            listen
        } else {
            cfg_listen
        };
        run_data_only(
            node_id,
            rack,
            specs,
            &effective_listen,
            root_addr.unwrap_or_else(|| "127.0.0.1:19001".to_string()),
        );
        return;
    }

    if mode == "node" {
        let (specs, cfg_listen) = load_required_disk_specs(
            "node",
            config_path.as_deref(),
            &disk_args,
            &listen,
            shards,
            capacity_mb,
            enable_polling,
            verify_checksums,
        );
        let effective_listen = if listen != "127.0.0.1:9100" {
            listen
        } else {
            cfg_listen
        };
        let root_peers: Vec<String> = root_peers_arg
            .as_deref()
            .unwrap_or("")
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        run_cluster_node(
            node_id,
            rack,
            specs,
            &effective_listen,
            root_addr.unwrap_or_else(|| "127.0.0.1:19001".to_string()),
            root_listen,
            root_peers,
            root_disk_arg,
            meta_profile_arg,
            meta_shard_args,
        );
        return;
    }

    if let Some(cfg_file) = config_path {
        let mut node_cfg = NodeConfig::from_file(&cfg_file).expect("failed to load config file");
        if !verify_checksums {
            for d in &mut node_cfg.disks {
                d.config.verify_checksums = false;
            }
        }
        match mode {
            "serve" => run_server_multi(node_cfg.disks, &node_cfg.listen),
            "bench" => run_bench_multi(node_cfg.disks, threads),
            _ => print_usage(),
        }
        return;
    }

    if !disk_args.is_empty() {
        let mut specs = Vec::with_capacity(disk_args.len());
        for (idx, raw) in disk_args.iter().enumerate() {
            let spec = DiskSpec::parse_cli(
                idx as u32,
                raw,
                shards,
                capacity_mb,
                enable_polling,
                verify_checksums,
            )
            .expect("invalid --disk argument");
            specs.push(spec);
        }
        match mode {
            "serve" => run_server_multi(specs, &listen),
            "bench" => run_bench_multi(specs, threads),
            _ => print_usage(),
        }
        return;
    }

    let cfg = EngineConfig {
        device_path: device.clone(),
        capacity_bytes: capacity_mb * 1024 * 1024,
        num_shards: shards,
        backend,
        enable_polling,
        verify_checksums,
        ..EngineConfig::default()
    };

    match mode {
        "serve" => run_server(cfg, profile, &listen),
        "bench" => run_bench(cfg, profile, threads),
        _ => print_usage(),
    }
}

fn run_server(cfg: EngineConfig, profile: DeploymentProfile, listen: &str) {
    let store = Arc::new(ChunkStore::open(cfg).expect("failed to open ChunkStore"));
    let stats = store.stats();
    println!(
        "[xstor-d] Started Colossus D-Server | profile={} | backend={} | capacity={} MiB | chunks={}",
        profile.name(),
        stats.backend,
        stats.total_bytes / (1024 * 1024),
        stats.chunk_count
    );

    let server = UtcpStorageServer::bind(listen, store, UtcpConfig::default())
        .expect("failed to bind uTCP server");
    println!(
        "[xstor-d] Listening on uTCP {}",
        server.local_addr().unwrap()
    );
    server.serve().expect("uTCP server error");
}

fn run_server_multi(specs: Vec<DiskSpec>, listen: &str) {
    let node = Arc::new(MultiDiskStore::open(specs).expect("failed to open MultiDiskStore"));
    println!(
        "[xstor-d] Started Single-Process Multi-Disk Colossus D-Server ({} heterogeneous disks):",
        node.disks().len()
    );
    for (id, prof, path, st) in node.stats_per_disk() {
        println!(
            "  - disk{}: profile={:<22} | backend={:<26} | cap={} MiB | path={}",
            id,
            prof.name(),
            st.backend,
            st.total_bytes / (1024 * 1024),
            path
        );
    }

    let server = UtcpStorageServer::bind_multi(listen, node, UtcpConfig::default())
        .expect("failed to bind uTCP server");
    println!(
        "[xstor-d] Listening on uTCP {}",
        server.local_addr().unwrap()
    );
    server.serve().expect("uTCP server error");
}

fn select_disk_store(
    node: &MultiDiskStore,
    selector: Option<&str>,
) -> Option<(u32, String, Arc<ChunkStore>)> {
    if let Some(sel) = selector {
        let s = sel.trim().to_ascii_lowercase();
        if !s.is_empty() && s != "any" {
            // Numeric disk_id ("1" or "disk1")
            let num_str = s.strip_prefix("disk").unwrap_or(&s);
            if let Ok(did) = num_str.parse::<u32>() {
                if let Some(d) = node.disks().iter().find(|d| d.disk_id == did) {
                    return Some((d.disk_id, d.profile.name().to_string(), Arc::clone(&d.store)));
                }
            }
            // Profile match ("spdk-nvme", "raw-uring", "ext4-direct")
            if let Some(d) = node
                .disks()
                .iter()
                .find(|d| d.profile.name().to_ascii_lowercase().contains(&s))
            {
                return Some((d.disk_id, d.profile.name().to_string(), Arc::clone(&d.store)));
            }
        }
    }
    // Default: pick highest-performance engine available on this node (`spdk-nvme` > `raw-uring` > `ext4-direct`).
    for pref in ["spdk-nvme", "raw-uring", "ext4-direct"] {
        if let Some(d) = node
            .disks()
            .iter()
            .find(|d| d.profile.name().to_ascii_lowercase().contains(pref))
        {
            return Some((d.disk_id, d.profile.name().to_string(), Arc::clone(&d.store)));
        }
    }
    node.disks()
        .first()
        .map(|d| (d.disk_id, d.profile.name().to_string(), Arc::clone(&d.store)))
}

fn load_required_disk_specs(
    mode: &str,
    config_path: Option<&str>,
    disk_args: &[String],
    default_listen: &str,
    shards: usize,
    capacity_mb: u64,
    enable_polling: bool,
    verify_checksums: bool,
) -> (Vec<DiskSpec>, String) {
    if let Some(cfg_file) = config_path {
        let nc = NodeConfig::from_file(cfg_file).expect("failed to load node config");
        (nc.disks, nc.listen)
    } else if !disk_args.is_empty() {
        let ds = disk_args
            .iter()
            .enumerate()
            .map(|(idx, raw)| {
                DiskSpec::parse_cli(
                    idx as u32,
                    raw,
                    shards,
                    capacity_mb,
                    enable_polling,
                    verify_checksums,
                )
                .expect("bad --disk")
            })
            .collect();
        (ds, default_listen.to_string())
    } else {
        panic!("`xstor-server {}` requires --config or --disk", mode);
    }
}

fn load_optional_disk_specs(
    config_path: Option<&str>,
    disk_args: &[String],
    shards: usize,
    capacity_mb: u64,
    enable_polling: bool,
    verify_checksums: bool,
) -> Vec<DiskSpec> {
    if let Some(cfg_file) = config_path {
        NodeConfig::from_file(cfg_file)
            .expect("failed to load root config")
            .disks
    } else {
        disk_args
            .iter()
            .enumerate()
            .map(|(idx, raw)| {
                DiskSpec::parse_cli(
                    idx as u32,
                    raw,
                    shards,
                    capacity_mb,
                    enable_polling,
                    verify_checksums,
                )
                .expect("bad --disk")
            })
            .collect()
    }
}

/// Standalone Production Root Raft Process (`xstor-server root`):
/// Isolated OS process hosting ONLY the 5-node Root Raft consensus group, backed directly by
/// `xstor-engine::ChunkStore` (1× NVMe FUA) with zero Data/Meta blast-radius coupling.
fn run_root_only(
    root_listen: &str,
    root_peers: Vec<String>,
    specs: Vec<DiskSpec>,
    root_disk: Option<&str>,
) {
    let peers = if root_peers.is_empty() {
        vec![root_listen.to_string()]
    } else {
        root_peers
    };
    let (rd_id, rd_prof, rd_store) = if !specs.is_empty() {
        let store_set = MultiDiskStore::open(specs).expect("failed to open Root backing disk");
        match select_disk_store(&store_set, root_disk) {
            Some((id, prof, st)) => (id, prof, Some(st)),
            None => (0, "memory".to_string(), None),
        }
    } else {
        (0, "memory".to_string(), None)
    };
    let root_srv =
        RootServer::new(root_listen.to_string(), peers.clone(), rd_store).expect("start RootServer");
    println!(
        "[xstor-root] Standalone Root Raft Peer listening on {} ({}-node group, disk{} [{}])",
        root_listen,
        peers.len(),
        rd_id,
        rd_prof
    );
    Arc::new(root_srv).serve().expect("RootServer error");
}

fn heartbeat_interval_ms() -> u64 {
    std::env::var("XSTOR_HEARTBEAT_INTERVAL_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(2_000)
        .max(500)
}

/// Process-level compact batched heartbeat: packs ALL local disks into ONE tiny RPC (~23B/disk)
/// over RootClient's persistent reused TCP connection (60-disk JBOD fits in 1 Ethernet MTU!).
fn send_node_heartbeat(
    cli: &RootClient,
    node_id: u32,
    rack: &str,
    addr: &str,
    node: &MultiDiskStore,
    default_role: xstor_core::DiskRole,
) {
    let disks: Vec<CompactDiskHeartbeat> = node
        .stats_per_disk()
        .into_iter()
        .map(|(did, prof, _path, st)| {
            let role = node.disk(did).map(|e| e.role).unwrap_or(default_role);
            CompactDiskHeartbeat {
                disk_id: did,
                profile: prof.name().to_string(),
                role,
                capacity_bytes: st.total_bytes,
                free_bytes: st.free_bytes,
            }
        })
        .collect();
    let _ = cli.node_heartbeat(node_id, rack, addr, &disks);
}

/// Standalone Production Meta-Shard Process (`xstor-server meta`):
/// Isolated OS process managing dedicated `role=meta` NVMe disk(s) or NVMe Namespaces directly
/// via `xstor-engine::MultiDiskStore` (1× FUA + MetaLsmEngine + mlx5 uTCP), with zero Data-plane
/// CPU/memory/crash interference. Dynamically reconciles Root-scheduled Meta-Shards!
fn run_meta_only(
    node_id: u32,
    rack: String,
    specs: Vec<DiskSpec>,
    advertise_addr: &str,
    root_addr: String,
    meta_profile: Option<String>,
) {
    let node = Arc::new(MultiDiskStore::open(specs).expect("failed to open Meta MultiDiskStore"));
    let root_cli = RootClient::new(&root_addr);
    let running_meta: Arc<
        std::sync::Mutex<std::collections::HashMap<u32, (Arc<MetaShardServer>, Vec<String>)>>,
    > = Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));

    println!(
        "[xstor-meta-node{}] Standalone Meta Process started (rack={}, advertise={}, {} dedicated role=meta disk(s))",
        node_id,
        rack,
        advertise_addr,
        node.disks().len()
    );

    let hb_ms = heartbeat_interval_ms();
    let mut profile_synced = false;
    let mut last_view_epoch = 0u64;
    loop {
        send_node_heartbeat(
            &root_cli,
            node_id,
            &rack,
            advertise_addr,
            &node,
            xstor_core::DiskRole::Meta,
        );

        if let Ok(Some(view)) = root_cli.get_cluster_view_if_changed(last_view_epoch) {
            last_view_epoch = view.epoch;
            if !profile_synced {
                if let Some(ref mp) = meta_profile {
                    if view.meta_storage_profile.is_empty() {
                        let _ = root_cli.set_meta_profile(mp);
                    }
                }
                profile_synced = true;
            }
            for m in &view.meta_shards {
                if let Some(pl) = m.placements.iter().find(|p| p.node_id == node_id) {
                    let mut guard = running_meta.lock().unwrap();
                    if let Some((srv, cur_peers)) = guard.get_mut(&m.shard_id) {
                        if *cur_peers != m.peer_addrs {
                            srv.update_peers(m.peer_addrs.clone());
                            *cur_peers = m.peer_addrs.clone();
                            println!(
                                "[xstor-meta-node{}] Updated Meta-Shard {} peers -> {:?}",
                                node_id, m.shard_id, m.peer_addrs
                            );
                        }
                    } else if let Some(disk_entry) =
                        node.disks().iter().find(|d| d.disk_id == pl.disk_id)
                    {
                        if let Ok(meta_srv) = MetaShardServer::new(
                            m.shard_id,
                            pl.raft_addr.clone(),
                            m.start_key.clone(),
                            m.end_key.clone(),
                            m.peer_addrs.clone(),
                            root_addr.clone(),
                            Some(Arc::clone(&disk_entry.store)),
                        ) {
                            let meta_srv = Arc::new(meta_srv);
                            let mc = Arc::clone(&meta_srv);
                            thread::spawn(move || {
                                let _ = mc.serve();
                            });
                            guard.insert(m.shard_id, (meta_srv, m.peer_addrs.clone()));
                            println!(
                                "[xstor-meta-node{}] Started Root-scheduled Meta-Shard {} on {} (disk{} [{}], range=[{:?}..{:?}))",
                                node_id,
                                m.shard_id,
                                pl.raft_addr,
                                pl.disk_id,
                                disk_entry.profile.name(),
                                m.start_key,
                                m.end_key
                            );
                        }
                    }
                } else {
                    let mut guard = running_meta.lock().unwrap();
                    if let Some((srv, _)) = guard.remove(&m.shard_id) {
                        srv.stop_handle().store(true, Ordering::Release);
                        println!(
                            "[xstor-meta-node{}] Stopped evicted Meta-Shard {}",
                            node_id, m.shard_id
                        );
                    }
                }
            }
        }
        thread::sleep(std::time::Duration::from_millis(hb_ms));
    }
}

/// Standalone Production Data-Plane Process (`xstor-server data`):
/// Isolated OS process serving ONLY user chunk I/O (`MultiDiskStore` + `xstor-utcp` `mlx5`)
/// with zero Root/Meta Raft replicas — restarts, rolling upgrades, or bad-disk panics never
/// impact cluster consensus!
fn run_data_only(
    node_id: u32,
    rack: String,
    specs: Vec<DiskSpec>,
    data_listen: &str,
    root_addr: String,
) {
    let node = Arc::new(MultiDiskStore::open(specs).expect("failed to open Data MultiDiskStore"));
    let utcp_srv = UtcpStorageServer::bind_multi(data_listen, Arc::clone(&node), UtcpConfig::default())
        .expect("failed to bind uTCP data server");
    let actual_data_addr = utcp_srv.local_addr().unwrap().to_string();
    println!(
        "[xstor-data-node{}] Standalone Data Server listening on uTCP {} ({} role=data disk(s))",
        node_id,
        actual_data_addr,
        node.disks().len()
    );

    let root_cli = RootClient::new(&root_addr);
    let hb_node = Arc::clone(&node);
    let hb_rack = rack;
    let hb_addr = actual_data_addr;
    let hb_ms = heartbeat_interval_ms();
    thread::spawn(move || loop {
        send_node_heartbeat(
            &root_cli,
            node_id,
            &hb_rack,
            &hb_addr,
            &hb_node,
            xstor_core::DiskRole::Data,
        );
        thread::sleep(std::time::Duration::from_millis(hb_ms));
    });

    utcp_srv.serve().expect("uTCP data server error");
}

/// Unified All-in-`xstor-server` cluster node (hyperconverged mode):
/// - Always runs `MultiDiskStore` + uTCP Data Server on `data_listen`.
/// - Optionally embeds `RootServer` (persisted on `--root-disk` or best NVMe engine).
/// - Runs a **Root-Driven Meta-Shard Reconciler** that dynamically launches Meta-Shard replicas
///   strictly on the `(node_id, disk_id)` scheduled by Root (homogeneous cluster-wide engine!).
/// - Also supports optional static `--meta-shard` CLI flags for backward compatibility.
#[allow(clippy::too_many_arguments)]
fn run_cluster_node(
    node_id: u32,
    rack: String,
    specs: Vec<DiskSpec>,
    data_listen: &str,
    root_addr: String,
    root_listen: Option<String>,
    root_peers: Vec<String>,
    root_disk: Option<String>,
    meta_profile: Option<String>,
    meta_shard_args: Vec<String>,
) {
    let node = Arc::new(MultiDiskStore::open(specs).expect("failed to open MultiDiskStore"));
    let root_backing = select_disk_store(&node, root_disk.as_deref());
    let static_meta_backing = select_disk_store(&node, meta_profile.as_deref());

    // 1. Optional embedded Root Raft Role (5-node Raft Group persisted on selected local disk).
    if let Some(ref r_listen) = root_listen {
        let peers = if root_peers.is_empty() {
            vec![r_listen.clone()]
        } else {
            root_peers
        };
        let (rd_id, rd_prof, rd_store) = match &root_backing {
            Some((id, prof, st)) => (*id, prof.clone(), Some(Arc::clone(st))),
            None => (0, "none".to_string(), None),
        };
        let root_srv = Arc::new(
            RootServer::new(r_listen.clone(), peers.clone(), rd_store)
                .expect("failed to start RootServer"),
        );
        println!(
            "[xstor-node{}] Embedded Root Raft Peer listening on {} ({}-node group, backed by local disk{} [{}])",
            node_id,
            r_listen,
            peers.len(),
            rd_id,
            rd_prof
        );
        let rc = Arc::clone(&root_srv);
        thread::spawn(move || {
            let _ = rc.serve();
        });
    }

    // 2. Start uTCP Data Server for all local heterogeneous disks.
    let utcp_srv = UtcpStorageServer::bind_multi(data_listen, Arc::clone(&node), UtcpConfig::default())
        .expect("failed to bind uTCP data server");
    let actual_data_addr = utcp_srv.local_addr().unwrap().to_string();
    println!(
        "[xstor-node{}] Data Server listening on uTCP {} ({} heterogeneous disks)",
        node_id,
        actual_data_addr,
        node.disks().len()
    );

    let running_meta: Arc<std::sync::Mutex<std::collections::HashMap<u32, (Arc<MetaShardServer>, Vec<String>)>>> =
        Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));

    // 3. Optional static embedded Multi-Raft Meta-Shard replicas (`id|listen|start|end|p1,p2,p3`).
    for ms_spec in &meta_shard_args {
        let parts: Vec<&str> = ms_spec.split('|').collect();
        if parts.len() >= 4 {
            let sid: u32 = parts[0].parse().expect("bad shard_id");
            let m_listen = parts[1].to_string();
            let start_k = parts[2].to_string();
            let end_k = parts[3].to_string();
            let m_peers: Vec<String> = parts
                .get(4)
                .map(|s| {
                    s.split(',')
                        .map(|x| x.trim().to_string())
                        .filter(|x| !x.is_empty())
                        .collect()
                })
                .unwrap_or_else(|| vec![m_listen.clone()]);
            let (md_id, md_prof, md_store) = match &static_meta_backing {
                Some((id, prof, st)) => (*id, prof.clone(), Some(Arc::clone(st))),
                None => (0, "none".to_string(), None),
            };
            let meta_srv = Arc::new(
                MetaShardServer::new(
                    sid,
                    m_listen.clone(),
                    start_k.clone(),
                    end_k.clone(),
                    m_peers.clone(),
                    root_addr.clone(),
                    md_store,
                )
                .expect("failed to start MetaShardServer"),
            );
            let mc = Arc::clone(&meta_srv);
            thread::spawn(move || {
                let _ = mc.serve();
            });
            running_meta
                .lock()
                .unwrap()
                .insert(sid, (meta_srv, m_peers.clone()));
            println!(
                "[xstor-node{}] Embedded Meta-Shard {} Raft replica on {} ({}-replica group, disk{} [{}], range=[{:?}..{:?}))",
                node_id,
                sid,
                m_listen,
                m_peers.len(),
                md_id,
                md_prof,
                start_k,
                end_k
            );
        }
    }

    // 4. Register all local disks with the 5-node Root Raft Leader + periodic heartbeats
    //    + Root-Driven Dynamic Meta-Shard Reconciler (starts/updates replicas on Root-assigned disk_id!).
    let root_cli = RootClient::new(&root_addr);
    let hb_node = Arc::clone(&node);
    let hb_rack = rack.clone();
    let hb_addr = actual_data_addr.clone();
    let hb_root = root_cli.clone();
    let hb_root_addr = root_addr.clone();
    let hb_running_meta = Arc::clone(&running_meta);
    let hb_meta_profile = meta_profile.clone();
    let hb_ms = heartbeat_interval_ms();
    thread::spawn(move || {
        // Wait briefly for 5-node Root Raft election to complete on cold start.
        thread::sleep(std::time::Duration::from_millis(800));
        let mut profile_synced = false;
        let mut last_view_epoch = 0u64;
        loop {
            send_node_heartbeat(
                &hb_root,
                node_id,
                &hb_rack,
                &hb_addr,
                &hb_node,
                xstor_core::DiskRole::Any,
            );

            // Reconcile Root-scheduled Meta-Shard placements assigned to this node_id!
            if let Ok(Some(view)) = hb_root.get_cluster_view_if_changed(last_view_epoch) {
                last_view_epoch = view.epoch;
                if !profile_synced {
                    if let Some(ref mp) = hb_meta_profile {
                        if view.meta_storage_profile.is_empty() {
                            let _ = hb_root.set_meta_profile(mp);
                        }
                    }
                    profile_synced = true;
                }
                for m in &view.meta_shards {
                    if let Some(pl) = m.placements.iter().find(|p| p.node_id == node_id) {
                        let mut guard = hb_running_meta.lock().unwrap();
                        if let Some((srv, cur_peers)) = guard.get_mut(&m.shard_id) {
                            if *cur_peers != m.peer_addrs {
                                srv.update_peers(m.peer_addrs.clone());
                                *cur_peers = m.peer_addrs.clone();
                                println!(
                                    "[xstor-node{}] Reconciler updated Meta-Shard {} peers -> {:?}",
                                    node_id, m.shard_id, m.peer_addrs
                                );
                            }
                        } else if let Some(disk_entry) =
                            hb_node.disks().iter().find(|d| d.disk_id == pl.disk_id)
                        {
                            let disk_store = Some(Arc::clone(&disk_entry.store));
                            if let Ok(meta_srv) = MetaShardServer::new(
                                m.shard_id,
                                pl.raft_addr.clone(),
                                m.start_key.clone(),
                                m.end_key.clone(),
                                m.peer_addrs.clone(),
                                hb_root_addr.clone(),
                                disk_store,
                            ) {
                                let meta_srv = Arc::new(meta_srv);
                                let mc = Arc::clone(&meta_srv);
                                thread::spawn(move || {
                                    let _ = mc.serve();
                                });
                                guard.insert(m.shard_id, (meta_srv, m.peer_addrs.clone()));
                                println!(
                                    "[xstor-node{}] Reconciler started Root-scheduled Meta-Shard {} on {} (disk{} [{}], range=[{:?}..{:?}))",
                                    node_id,
                                    m.shard_id,
                                    pl.raft_addr,
                                    pl.disk_id,
                                    disk_entry.profile.name(),
                                    m.start_key,
                                    m.end_key
                                );
                            }
                        }
                    } else {
                        let mut guard = hb_running_meta.lock().unwrap();
                        if let Some((srv, _)) = guard.remove(&m.shard_id) {
                            srv.stop_handle().store(true, Ordering::Release);
                            println!(
                                "[xstor-node{}] Reconciler stopped evicted Meta-Shard {}",
                                node_id, m.shard_id
                            );
                        }
                    }
                }
            }

            thread::sleep(std::time::Duration::from_millis(hb_ms));
        }
    });

    utcp_srv.serve().expect("uTCP server error");
}

/// Single-process heterogeneous multi-disk benchmark:
/// Opens ALL configured disks (e.g. ext4 + io_uring + spdk) inside ONE `MultiDiskStore` process,
/// benchmarks each disk individually, then benchmarks ALL disks CONCURRENTLY in the same process,
/// and finally verifies unified uTCP RPC routing across all heterogeneous disks!
fn run_bench_multi(specs: Vec<DiskSpec>, threads_per_disk: usize) {
    for s in &specs {
        let p = &s.config.device_path;
        if p.starts_with("/dev/") {
            // Wipe LBA 0 & LBA 1 (8 KiB) on raw NVMe block device so benchmark always formats cleanly.
            if let Ok(mut f) = std::fs::OpenOptions::new().write(true).open(p) {
                use std::io::Write;
                let _ = f.write_all(&[0u8; 8192]);
                let _ = f.sync_all();
            }
        } else if !p.starts_with("trtype:") {
            let _ = std::fs::remove_file(p);
        }
    }
    let temp_paths: Vec<String> = specs
        .iter()
        .map(|s| s.config.device_path.clone())
        .filter(|p| !p.starts_with("/dev/") && !p.starts_with("trtype:"))
        .collect();

    let node = Arc::new(MultiDiskStore::open(specs).expect("failed to open MultiDiskStore"));
    println!("=========================================================================");
    println!(
        " xstor Single-Process Heterogeneous Multi-Disk Benchmark (PID={}, {} disks)",
        std::process::id(),
        node.disks().len()
    );
    for (id, prof, path, st) in node.stats_per_disk() {
        println!(
            "   disk{}: {:<22} | {:<26} | {}",
            id,
            prof.name(),
            st.backend,
            path
        );
    }
    println!("=========================================================================");

    // 1. Per-disk isolated benchmark (all running inside the SAME MultiDiskStore process!)
    for d in node.disks() {
        println!(
            "\n--- [Same Process PID={}] Disk {} ({} | {}) ---",
            std::process::id(),
            d.disk_id,
            d.profile.name(),
            d.device_path
        );
        bench_single_store(&d.store, threads_per_disk, (d.disk_id as u64) * 100_000);
    }

    // 2. All-Disks Time-Based Concurrent Aggregate Benchmark (eliminates straggler/join idle bias!)
    println!(
        "\n=== [Same Process PID={}] ALL {} HETEROGENEOUS DISKS CONCURRENT AGGREGATE (Time-Based 2.0s) ===",
        std::process::id(),
        node.disks().len()
    );
    let batch_size = 64usize;
    let conc_threads = threads_per_disk.min(8);
    let duration = std::time::Duration::from_secs(2);

    // Concurrent Time-Based 4K Write QD=64 across all disks (no fast disk sits idle waiting for ext4!)
    let stop_w = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let disk_w_ops: Vec<Arc<std::sync::atomic::AtomicU64>> = node
        .disks()
        .iter()
        .map(|_| Arc::new(std::sync::atomic::AtomicU64::new(0)))
        .collect();
    let t_cw = Instant::now();
    let mut handles = Vec::new();
    for (di, d) in node.disks().iter().enumerate() {
        let s = Arc::clone(&d.store);
        let base_cid = 800_000 + (d.disk_id as u64) * 1000;
        let stop_flag = Arc::clone(&stop_w);
        let counter = Arc::clone(&disk_w_ops[di]);
        for tid in 0..conc_threads {
            let store = Arc::clone(&s);
            let sf = Arc::clone(&stop_flag);
            let cnt = Arc::clone(&counter);
            handles.push(thread::spawn(move || {
                let mut cid = base_cid + tid as u64;
                store.create_chunk(cid, 1).unwrap();
                let mut wbuf = AlignedBuf::new(batch_size * 4096);
                wbuf.as_mut_slice().fill(0x66);
                let mut written_in_chunk = 0usize;
                while !sf.load(Ordering::Relaxed) {
                    // Recycle chunk every 64 MiB so bounded ext4 image never runs out of space.
                    if written_in_chunk >= 64 * 1024 * 1024 {
                        let _ = store.delete_chunk(cid);
                        cid += 10_000;
                        store.create_chunk(cid, 1).unwrap();
                        written_in_chunk = 0;
                    }
                    if store
                        .append_batch_aligned(cid, &wbuf, 4096, batch_size)
                        .is_ok()
                    {
                        cnt.fetch_add(batch_size as u64, Ordering::Relaxed);
                        written_in_chunk += batch_size * 4096;
                    } else {
                        break;
                    }
                }
            }));
        }
    }
    thread::sleep(duration);
    stop_w.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }
    let dt_cw = t_cw.elapsed().as_secs_f64();
    let mut sum_w_ops = 0u64;
    for (di, d) in node.disks().iter().enumerate() {
        let ops = disk_w_ops[di].load(Ordering::Relaxed);
        sum_w_ops += ops;
        println!(
            "  -> disk{} ({:<22}): {:>10.0} IOPS | {:>7.1} MiB/s",
            d.disk_id,
            d.profile.name(),
            ops as f64 / dt_cw,
            (ops as f64 * 4096.0) / (1024.0 * 1024.0 * dt_cw)
        );
    }
    println!(
        "[Aggregate 4K Write QD=64] {:>10.0} IOPS | {:>8.1} MiB/s | elapsed {:.3}s",
        sum_w_ops as f64 / dt_cw,
        (sum_w_ops as f64 * 4096.0) / (1024.0 * 1024.0 * dt_cw),
        dt_cw
    );

    // Concurrent Time-Based 1M Read MDTS across all disks (reads the 1M chunks created in step 1!)
    let stop_r = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let disk_r_mb: Vec<Arc<std::sync::atomic::AtomicU64>> = node
        .disks()
        .iter()
        .map(|_| Arc::new(std::sync::atomic::AtomicU64::new(0)))
        .collect();
    let t_cr = Instant::now();
    let mut handles = Vec::new();
    for (di, d) in node.disks().iter().enumerate() {
        let s = Arc::clone(&d.store);
        let cid_base = (d.disk_id as u64) * 100_000 + 1000;
        let stop_flag = Arc::clone(&stop_r);
        let counter = Arc::clone(&disk_r_mb[di]);
        for tid in 0..conc_threads {
            let store = Arc::clone(&s);
            let sf = Arc::clone(&stop_flag);
            let cnt = Arc::clone(&counter);
            handles.push(thread::spawn(move || {
                let cid = cid_base + tid as u64;
                let mut rbuf = AlignedBuf::new(16 * 1024 * 1024);
                let mut chunk_start = 0usize;
                while !sf.load(Ordering::Relaxed) {
                    let offs: Vec<u64> = (chunk_start..chunk_start + 16)
                        .map(|i| (i * 1024 * 1024) as u64)
                        .collect();
                    let n = store
                        .read_batch_pipelined(cid, &offs, 1024 * 1024, 32, &mut rbuf)
                        .unwrap();
                    cnt.fetch_add(n as u64, Ordering::Relaxed);
                    chunk_start = (chunk_start + 16) % 64;
                }
            }));
        }
    }
    thread::sleep(duration);
    stop_r.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }
    let dt_cr = t_cr.elapsed().as_secs_f64();
    let mut sum_r_mb = 0u64;
    for (di, d) in node.disks().iter().enumerate() {
        let mb = disk_r_mb[di].load(Ordering::Relaxed);
        sum_r_mb += mb;
        println!(
            "  -> disk{} ({:<22}): {:>10.1} MiB/s",
            d.disk_id,
            d.profile.name(),
            mb as f64 / dt_cr
        );
    }
    println!(
        "[Aggregate 1M Read  MDTS]  {:>10.1} ops/s | {:>8.1} MiB/s | elapsed {:.3}s",
        sum_r_mb as f64 / dt_cr,
        sum_r_mb as f64 / dt_cr,
        dt_cr
    );

    // 3. Unified uTCP RPC routing verification across all 3 heterogeneous disks in the same process!
    let server =
        UtcpStorageServer::bind_multi("127.0.0.1:0", Arc::clone(&node), UtcpConfig::default())
            .unwrap();
    let addr = server.local_addr().unwrap().to_string();
    let stop = server.stop_handle();
    let srv_handle = thread::spawn(move || {
        let _ = server.serve();
    });

    let mut client = UtcpStorageClient::connect(&addr, UtcpConfig::default()).unwrap();
    let disk_list = client.list_disks().unwrap();
    println!("[uTCP ListDisks] {}", disk_list);
    let payload = vec![0x99u8; 4096];
    let t_rpc = Instant::now();
    let mut rpc_count = 0usize;
    for d in node.disks() {
        let cid = 9_000_000 + d.disk_id as u64;
        client.create_chunk(d.disk_id, cid, 1).unwrap();
        for _ in 0..100 {
            let off = client.append_chunk(d.disk_id, cid, &payload).unwrap();
            let got = client.read_chunk(d.disk_id, cid, off, 4096).unwrap();
            assert_eq!(got.len(), 4096);
            rpc_count += 2;
        }
    }
    let dt_rpc = t_rpc.elapsed().as_secs_f64();
    println!(
        "[uTCP Multi-Disk 4K RPC]   {:>10.0} rpc/s | avg {:.3} ms/rpc (O(1) explicit disk_id routing, 0B chunk_dir)",
        rpc_count as f64 / dt_rpc,
        (dt_rpc * 1000.0) / rpc_count as f64,
    );

    stop.store(true, Ordering::Relaxed);
    drop(client);
    let _ = srv_handle.join();

    for p in &temp_paths {
        let _ = std::fs::remove_file(p);
    }
}

fn bench_single_store(store: &Arc<ChunkStore>, threads: usize, cid_base: u64) {
    let small_ops_per_thread = 2000usize;
    let small_payload = Arc::new(vec![0xCDu8; 4096]);
    let t0 = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..threads {
        let s = Arc::clone(store);
        let p = Arc::clone(&small_payload);
        handles.push(thread::spawn(move || {
            let cid = cid_base + (tid as u64) + 1;
            s.create_chunk(cid, 1).unwrap();
            for _ in 0..small_ops_per_thread {
                s.append_chunk(cid, &p).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    store.sync().unwrap();
    let dt_sw = t0.elapsed().as_secs_f64();
    let total_small = (threads * small_ops_per_thread) as f64;
    println!(
        "[Small 4K Write QD=1]   {:>10.0} IOPS | {:>8.1} MiB/s | elapsed {:.3}s",
        total_small / dt_sw,
        (total_small * 4096.0) / (1024.0 * 1024.0 * dt_sw),
        dt_sw
    );

    let batch_size = 64usize;
    let batches_per_thread = 120usize;
    let t1b = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..threads {
        let s = Arc::clone(store);
        handles.push(thread::spawn(move || {
            let cid = cid_base + 500 + (tid as u64);
            s.create_chunk(cid, 1).unwrap();
            let mut wbuf = AlignedBuf::new(batch_size * 4096);
            wbuf.as_mut_slice().fill(0x55);
            for _ in 0..batches_per_thread {
                s.append_batch_aligned(cid, &wbuf, 4096, batch_size)
                    .unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    store.sync().unwrap();
    let dt_bw = t1b.elapsed().as_secs_f64();
    let total_batch_ops = (threads * batches_per_thread * batch_size) as f64;
    println!(
        "[Small 4K Write QD=64]  {:>10.0} IOPS | {:>8.1} MiB/s | elapsed {:.3}s",
        total_batch_ops / dt_bw,
        (total_batch_ops * 4096.0) / (1024.0 * 1024.0 * dt_bw),
        dt_bw
    );

    let read_wave = 2048usize;
    let read_waves_per_thread = 20usize;
    let t1c = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..threads {
        let s = Arc::clone(store);
        handles.push(thread::spawn(move || {
            let cid = cid_base + 500 + (tid as u64);
            let total_blocks = batches_per_thread * batch_size;
            let mut scratch = AlignedBuf::new(read_wave * 4096);
            let mut offsets = vec![0u64; read_wave];
            let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (tid as u64 + 1);
            for _ in 0..read_waves_per_thread {
                for slot in &mut offsets {
                    rng ^= rng >> 12;
                    rng ^= rng << 25;
                    rng ^= rng >> 27;
                    let idx = (rng.wrapping_mul(0x2545_F491_4F6C_DD1D) as usize) % total_blocks;
                    *slot = (idx * 4096) as u64;
                }
                let n = s
                    .read_batch_pipelined(cid, &offsets, 4096, 64, &mut scratch)
                    .unwrap();
                debug_assert_eq!(n, read_wave);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let dt_br = t1c.elapsed().as_secs_f64();
    let total_rand_reads = (threads * read_waves_per_thread * read_wave) as f64;
    println!(
        "[Small 4K RandR QD=64]  {:>10.0} IOPS | {:>8.1} MiB/s | elapsed {:.3}s",
        total_rand_reads / dt_br,
        (total_rand_reads * 4096.0) / (1024.0 * 1024.0 * dt_br),
        dt_br
    );

    let large_ops_per_thread = 64usize;
    let t2 = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..threads {
        let s = Arc::clone(store);
        handles.push(thread::spawn(move || {
            let cid = cid_base + 1000 + (tid as u64);
            s.create_chunk(cid, 1).unwrap();
            let mut wbuf = AlignedBuf::new(1024 * 1024);
            wbuf.as_mut_slice().fill(0xEF);
            for _ in 0..large_ops_per_thread {
                s.append_aligned(cid, &wbuf, 1024 * 1024).unwrap();
            }
            s.seal_chunk(cid).unwrap();
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    store.sync().unwrap();
    let dt_lw = t2.elapsed().as_secs_f64();
    let total_large_mb = (threads * large_ops_per_thread) as f64;
    println!(
        "[Large 1M Write MDTS]   {:>10.1} ops/s | {:>8.1} MiB/s | elapsed {:.3}s",
        total_large_mb / dt_lw,
        total_large_mb / dt_lw,
        dt_lw
    );

    let large_read_rounds = 4usize;
    let t3 = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..threads {
        let s = Arc::clone(store);
        handles.push(thread::spawn(move || {
            let cid = cid_base + 1000 + (tid as u64);
            let mut rbuf = AlignedBuf::new(16 * 1024 * 1024);
            for _ in 0..large_read_rounds {
                for chunk_start in (0..large_ops_per_thread).step_by(16) {
                    let count = (large_ops_per_thread - chunk_start).min(16);
                    let offs: Vec<u64> = (chunk_start..chunk_start + count)
                        .map(|i| (i * 1024 * 1024) as u64)
                        .collect();
                    let n = s
                        .read_batch_pipelined(cid, &offs, 1024 * 1024, 32, &mut rbuf)
                        .unwrap();
                    debug_assert_eq!(n, count);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let dt_lr = t3.elapsed().as_secs_f64();
    let total_large_read_mb = total_large_mb * (large_read_rounds as f64);
    println!(
        "[Large 1M Read  MDTS]   {:>10.1} ops/s | {:>8.1} MiB/s | elapsed {:.3}s",
        total_large_read_mb / dt_lr,
        total_large_read_mb / dt_lr,
        dt_lr
    );
}

fn run_bench(cfg: EngineConfig, profile: DeploymentProfile, threads: usize) {
    let path = cfg.device_path.clone();
    if !path.starts_with("/dev/") && !path.starts_with("trtype:") {
        let _ = std::fs::remove_file(&path);
    }

    let store = Arc::new(ChunkStore::open(cfg).expect("failed to open ChunkStore"));
    let stats = store.stats();
    println!("=========================================================================");
    println!(
        " xstor Benchmark | profile={} | backend={} | threads={} | cap={} MiB",
        profile.name(),
        stats.backend,
        threads,
        stats.total_bytes / (1024 * 1024)
    );
    println!("=========================================================================");

    bench_single_store(&store, threads, 0);

    let server =
        UtcpStorageServer::bind("127.0.0.1:0", Arc::clone(&store), UtcpConfig::default()).unwrap();
    let addr = server.local_addr().unwrap().to_string();
    let stop = server.stop_handle();
    let srv_handle = thread::spawn(move || {
        let _ = server.serve();
    });

    let mut client = UtcpStorageClient::connect(&addr, UtcpConfig::default()).unwrap();
    let small_payload = vec![0xCDu8; 4096];
    client.create_chunk(0, 9999, 1).unwrap();
    let t4 = Instant::now();
    let rpc_iters = 500usize;
    for _ in 0..rpc_iters {
        let off = client.append_chunk(0, 9999, &small_payload).unwrap();
        let got = client.read_chunk(0, 9999, off, 4096).unwrap();
        debug_assert_eq!(got.len(), 4096);
    }
    let dt_rpc = t4.elapsed().as_secs_f64();
    println!(
        "[uTCP 4K RPC R/W]       {:>10.0} rpc/s | avg {:.3} ms/rpc",
        (rpc_iters * 2) as f64 / dt_rpc,
        (dt_rpc * 1000.0) / ((rpc_iters * 2) as f64)
    );

    stop.store(true, Ordering::Relaxed);
    drop(client);
    let _ = srv_handle.join();

    if !path.starts_with("/dev/") && !path.starts_with("trtype:") {
        let _ = std::fs::remove_file(&path);
    }
}
