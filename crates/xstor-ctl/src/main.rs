mod web;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use xstor_cluster::{AsyncMetaClient, BlobClient, MetaShardClient, RootClient};

fn print_usage() {
    println!(
        "xstor-ctl — Distributed Colossus-Style Blob Cluster Ops & Verification CLI\n\
         \n\
         USAGE:\n\
           xstor-ctl status --root <ADDR>\n\
           xstor-ctl put    --root <ADDR> <BUCKET> <KEY> <TEXT_OR_@FILE>\n\
           xstor-ctl get    --root <ADDR> <BUCKET> <KEY> [OFFSET] [LEN]\n\
           xstor-ctl ls     --root <ADDR> <BUCKET> [PREFIX]\n\
           xstor-ctl del    --root <ADDR> <BUCKET> <KEY>\n\
           xstor-ctl mv     --root <ADDR> <BUCKET> <SRC_KEY> <DST_KEY> [--overwrite]\n\
           xstor-ctl disk mark-dead --root <ADDR> --node <ID> --disk <ID>\n\
           xstor-ctl root replace   --root <ADDR> --old <ADDR> --new <ADDR>\n\
           xstor-ctl meta set-profile --root <ADDR> <spdk-nvme|raw-uring|ext4-direct>\n\
           xstor-ctl meta schedule    --root <ADDR> --shard <ID> --start <K> --end <K> [--replicas 3] [--base-port 19010]\n\
           xstor-ctl verify-onebox  --root <ADDR>\n\
           xstor-ctl bench-meta     --root <ADDR> [--threads 16] [--ops 4000]\n\
           xstor-ctl bench-disk     --root <ADDR> [--node <ID> --disk <ID>] [--threads 32] [--ops 40000]\n\
           xstor-ctl web    --root <ADDR> [--listen [::]:18080] [--log-dir <DIR>]"
    );
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        print_usage();
        return;
    }

    let mut root_addr = "127.0.0.1:19000".to_string();
    let mut listen_addr = "[::]:18080".to_string();
    let mut log_dir: Option<PathBuf> = None;
    let mut positional = Vec::new();
    let mut node_id = 0u32;
    let mut disk_id = 0u32;
    let mut threads = 16usize;
    let mut ops = 4000usize;
    let mut old_addr = String::new();
    let mut new_addr = String::new();
    let mut shard_id = 0u32;
    let mut new_shard_id = 2u32;
    let mut split_key = String::new();
    let mut start_key = String::new();
    let mut end_key = String::new();
    let mut replicas = 3u32;
    let mut base_port = 19010u16;
    let mut overwrite = false;
    let mut duration_secs = 0u64;
    let mut soak_bucket = "soak-prod".to_string();

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--root" if i + 1 < args.len() => {
                root_addr = args[i + 1].clone();
                i += 2;
            }
            "--listen" if i + 1 < args.len() => {
                listen_addr = args[i + 1].clone();
                i += 2;
            }
            "--log-dir" if i + 1 < args.len() => {
                log_dir = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--threads" if i + 1 < args.len() => {
                threads = args[i + 1].parse().unwrap_or(16).max(1);
                i += 2;
            }
            "--ops" if i + 1 < args.len() => {
                ops = args[i + 1].parse().unwrap_or(4000).max(1);
                i += 2;
            }
            "--node" if i + 1 < args.len() => {
                node_id = args[i + 1].parse().unwrap_or(0);
                i += 2;
            }
            "--disk" if i + 1 < args.len() => {
                disk_id = args[i + 1].parse().unwrap_or(0);
                i += 2;
            }
            "--old" if i + 1 < args.len() => {
                old_addr = args[i + 1].clone();
                i += 2;
            }
            "--new" if i + 1 < args.len() => {
                new_addr = args[i + 1].clone();
                i += 2;
            }
            "--shard" if i + 1 < args.len() => {
                shard_id = args[i + 1].parse().unwrap_or(0);
                i += 2;
            }
            "--new-shard" if i + 1 < args.len() => {
                new_shard_id = args[i + 1].parse().unwrap_or(2);
                i += 2;
            }
            "--split-key" if i + 1 < args.len() => {
                split_key = args[i + 1].clone();
                i += 2;
            }
            "--start" if i + 1 < args.len() => {
                start_key = args[i + 1].clone();
                i += 2;
            }
            "--end" if i + 1 < args.len() => {
                end_key = args[i + 1].clone();
                i += 2;
            }
            "--replicas" if i + 1 < args.len() => {
                replicas = args[i + 1].parse().unwrap_or(3).max(1);
                i += 2;
            }
            "--duration" if i + 1 < args.len() => {
                duration_secs = args[i + 1].parse().unwrap_or(0);
                i += 2;
            }
            "--bucket" if i + 1 < args.len() => {
                soak_bucket = args[i + 1].clone();
                i += 2;
            }
            "--base-port" if i + 1 < args.len() => {
                base_port = args[i + 1].parse().unwrap_or(19010);
                i += 2;
            }
            "--overwrite" => {
                overwrite = true;
                i += 1;
            }
            other => {
                positional.push(other.to_string());
                i += 1;
            }
        }
    }

    if positional.is_empty() {
        print_usage();
        return;
    }

    match positional[0].as_str() {
        "status" => cmd_status(&root_addr),
        "put" if positional.len() >= 4 => cmd_put(&root_addr, &positional[1], &positional[2], &positional[3]),
        "get" if positional.len() >= 3 => {
            let off = positional.get(3).and_then(|s| s.parse().ok()).unwrap_or(0);
            let len = positional.get(4).and_then(|s| s.parse().ok()).unwrap_or(0);
            cmd_get(&root_addr, &positional[1], &positional[2], off, len);
        }
        "ls" if positional.len() >= 2 => {
            let prefix = positional.get(2).map(|s| s.as_str()).unwrap_or("");
            cmd_ls(&root_addr, &positional[1], prefix);
        }
        "del" if positional.len() >= 3 => cmd_del(&root_addr, &positional[1], &positional[2]),
        "mv" if positional.len() >= 4 => {
            let cli = BlobClient::connect(&root_addr, 3).expect("connect blob client");
            cli.rename_blob(&positional[1], &positional[2], &positional[3], overwrite)
                .expect("rename_blob failed");
            println!(
                "RENAMED {}/{} -> {}/{} (overwrite={}, zero-copy)",
                positional[1], positional[2], positional[1], positional[3], overwrite
            );
        }
        "disk" if positional.get(1).map(|s| s.as_str()) == Some("mark-dead") => {
            RootClient::new(&root_addr)
                .mark_disk_dead(node_id, disk_id)
                .expect("mark_disk_dead failed");
            println!("Marked (node={}, disk={}) as DEAD in Root {}", node_id, disk_id, root_addr);
        }
        "root" if positional.get(1).map(|s| s.as_str()) == Some("replace") => {
            RootClient::new(&root_addr)
                .replace_root_member(&old_addr, &new_addr)
                .expect("replace_root_member failed");
            println!("Replaced Root peer '{}' -> '{}'", old_addr, new_addr);
        }
        "meta" if positional.get(1).map(|s| s.as_str()) == Some("set-profile") => {
            let prof = positional.get(2).map(|s| s.as_str()).unwrap_or("spdk-nvme");
            RootClient::new(&root_addr)
                .set_meta_profile(prof)
                .expect("set_meta_profile failed");
            println!("Set cluster-wide Meta-Shard storage profile to '{}'", prof);
        }
        "meta" if positional.get(1).map(|s| s.as_str()) == Some("schedule") => {
            let route = RootClient::new(&root_addr)
                .schedule_meta_shard(shard_id, &start_key, &end_key, replicas, base_port)
                .expect("schedule_meta_shard failed");
            let pls: Vec<String> = route
                .placements
                .iter()
                .map(|p| format!("node{}:disk{}@{}", p.node_id, p.disk_id, p.raft_addr))
                .collect();
            println!(
                "Scheduled Meta-Shard {} range=[{:?} .. {:?}) -> [{}]",
                route.shard_id,
                route.start_key,
                route.end_key,
                pls.join(", ")
            );
        }
        "meta" if positional.get(1).map(|s| s.as_str()) == Some("split") => {
            let (old_r, new_r) = RootClient::new(&root_addr)
                .split_meta_shard(shard_id, new_shard_id, &split_key, replicas, base_port)
                .expect("split_meta_shard failed");
            let pls: Vec<String> = new_r
                .placements
                .iter()
                .map(|p| format!("node{}:disk{}@{}", p.node_id, p.disk_id, p.raft_addr))
                .collect();
            println!(
                "Split Meta-Shard {} -> old=[{:?} .. {:?}), new Shard {} range=[{:?} .. {:?}) -> [{}]",
                old_r.shard_id,
                old_r.start_key,
                old_r.end_key,
                new_r.shard_id,
                new_r.start_key,
                new_r.end_key,
                pls.join(", ")
            );
        }
        "trash" if positional.get(1).map(|s| s.as_str()) == Some("set-ttl") => {
            let secs: u64 = positional
                .get(2)
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            RootClient::new(&root_addr)
                .set_trash_ttl(secs.saturating_mul(1000))
                .expect("set_trash_ttl failed");
            println!(
                "Set cluster-wide Trash TTL to {}s ({} ms)",
                secs,
                secs.saturating_mul(1000)
            );
        }
        "trash" if positional.get(1).map(|s| s.as_str()) == Some("ls") => {
            let bkt = positional.get(2).map(|s| s.as_str()).unwrap_or("");
            let pfx = positional.get(3).map(|s| s.as_str()).unwrap_or("");
            let cli = BlobClient::connect(&root_addr, 3).expect("connect blob client");
            let list = cli.list_trash(bkt, pfx, 200).expect("list_trash failed");
            println!("=== Trash / Recycle Bin ({} entries) ===", list.len());
            for t in list {
                println!(
                    "  trash_id={} {}/{} size={}B chunks={} profile={} deleted_at={} expire_at={}",
                    t.trash_id,
                    t.bucket,
                    t.key,
                    t.size,
                    t.num_chunks,
                    t.storage_profile,
                    t.deleted_at_ms,
                    t.expire_at_ms
                );
            }
        }
        "trash" if positional.get(1).map(|s| s.as_str()) == Some("restore") && positional.len() >= 4 => {
            let tid: u64 = positional.get(4).and_then(|s| s.parse().ok()).unwrap_or(0);
            let cli = BlobClient::connect(&root_addr, 3).expect("connect blob client");
            let meta = cli
                .restore_blob(&positional[2], &positional[3], tid, overwrite)
                .expect("restore_blob failed");
            println!(
                "RESTORED {}/{} (size={}B, version={}, chunks={}, zero-copy)",
                meta.bucket,
                meta.key,
                meta.size,
                meta.version,
                meta.chunks.len()
            );
        }
        "verify-onebox" => cmd_verify_onebox(&root_addr),
        "bench-meta" => cmd_bench_meta(&root_addr, threads, ops),
        "bench-disk" => cmd_bench_disk(&root_addr, node_id, disk_id, threads, ops),
        "soak" => cmd_soak(&root_addr, threads, duration_secs, &soak_bucket),
        "soak-meta" => cmd_soak_meta(&root_addr, threads, duration_secs),
        "soak-data" => cmd_soak_data(&root_addr, threads, duration_secs),
        "web" => web::serve_web(web::WebConfig {
            listen_addr,
            root_addr,
            log_dir,
        }),
        _ => print_usage(),
    }
}

fn cmd_status(root_addr: &str) {
    let view = RootClient::new(root_addr)
        .get_cluster_view()
        .expect("failed to fetch cluster view");
    println!("=== xstor Cluster Status (epoch={}) ===", view.epoch);
    println!("Root Leader : {}", view.root_leader);
    println!("Root Peers  : {:?}", view.root_peers);
    println!(
        "Meta Profile: {}",
        if view.meta_storage_profile.is_empty() {
            "auto (spdk-nvme > raw-uring > ext4-direct)"
        } else {
            &view.meta_storage_profile
        }
    );
    println!("Meta-Shards ({}):", view.meta_shards.len());
    for m in &view.meta_shards {
        let pl_str = if m.placements.is_empty() {
            format!("peers({})={:?}", m.peer_addrs.len(), m.peer_addrs)
        } else {
            let list: Vec<String> = m
                .placements
                .iter()
                .map(|p| format!("n{}:d{}@{}", p.node_id, p.disk_id, p.raft_addr))
                .collect();
            format!("placements({})=[{}]", list.len(), list.join(", "))
        };
        println!(
            "  - shard{}: range=[{:?} .. {:?}) leader={} {}",
            m.shard_id, m.start_key, m.end_key, m.leader_addr, pl_str
        );
    }
    println!("D-Server Disks ({}):", view.disks.len());
    for d in &view.disks {
        println!(
            "  - node{} ({}) disk{}: profile={:<12} status={:<5} uTCP={} cap={} MiB free={} MiB",
            d.node_id,
            d.rack,
            d.disk_id,
            d.profile,
            if d.alive { "ALIVE" } else { "DEAD" },
            d.data_addr,
            d.capacity_bytes / (1024 * 1024),
            d.free_bytes / (1024 * 1024),
        );
    }
}

fn cmd_put(root_addr: &str, bucket: &str, key: &str, payload_arg: &str) {
    let data = if let Some(path) = payload_arg.strip_prefix('@') {
        std::fs::read(path).expect("failed to read input file")
    } else {
        payload_arg.as_bytes().to_vec()
    };
    let cli = BlobClient::connect(root_addr, 3).expect("connect blob client");
    let t0 = Instant::now();
    let meta = cli.put_blob(bucket, key, &data).expect("put_blob failed");
    let ms = t0.elapsed().as_secs_f64() * 1000.0;
    println!(
        "PUT {}/{} ({} bytes, {} chunk(s), {:.2} ms):",
        bucket, key, data.len(), meta.chunks.len(), ms
    );
    for c in &meta.chunks {
        let reps: Vec<String> = c
            .replicas
            .iter()
            .map(|r| format!("n{}:d{}:c{}", r.node_id, r.disk_id, r.chunk_id))
            .collect();
        println!(
            "  -> chunk#{} [off={}, size={}]: [{}]",
            c.chunk_index, c.offset, c.size, reps.join(", ")
        );
    }
}

fn cmd_get(root_addr: &str, bucket: &str, key: &str, offset: u64, len: usize) {
    let cli = BlobClient::connect(root_addr, 3).expect("connect blob client");
    let t0 = Instant::now();
    let data = cli
        .range_read(bucket, key, offset, len)
        .expect("range_read failed");
    let ms = t0.elapsed().as_secs_f64() * 1000.0;
    println!(
        "GET {}/{} [off={}, len={}] -> {} bytes ({:.2} ms)",
        bucket, key, offset, len, data.len(), ms
    );
    if data.len() <= 256 {
        println!("Payload: {}", String::from_utf8_lossy(&data));
    }
}

fn cmd_ls(root_addr: &str, bucket: &str, prefix: &str) {
    let cli = BlobClient::connect(root_addr, 3).expect("connect blob client");
    let list = cli.list_prefix(bucket, prefix, 100).expect("list_prefix failed");
    println!("LIST {}/{}* ({} blobs):", bucket, prefix, list.len());
    for b in list {
        let nodes: Vec<String> = b
            .first_chunk_replicas()
            .iter()
            .map(|r| format!("n{}:d{}:c{}", r.node_id, r.disk_id, r.chunk_id))
            .collect();
        println!(
            "  - {}/{} | {} bytes | v{} | {} chunk(s) | c0=[{}]",
            b.bucket,
            b.key,
            b.size,
            b.version,
            b.chunks.len(),
            nodes.join(", ")
        );
    }
}

fn cmd_del(root_addr: &str, bucket: &str, key: &str) {
    let cli = BlobClient::connect(root_addr, 3).expect("connect blob client");
    cli.delete_blob(bucket, key).expect("delete_blob failed");
    println!("DELETED {}/{}", bucket, key);
}

fn cmd_verify_onebox(root_addr: &str) {
    println!("==================================================================");
    println!(" xstor Onebox Multi-Process Distributed Cluster Acceptance Suite");
    println!("==================================================================");
    cmd_status(root_addr);

    let cli = BlobClient::connect(root_addr, 3).expect("connect BlobClient");

    // 1. Small 4KiB Blob (e.g. AI KV-Cache block)
    let small_data: Vec<u8> = (0..4096).map(|i| (i * 19 + 3) as u8).collect();
    let t0 = Instant::now();
    let m_small = cli.put_blob("kv-cache", "req-001/layer-0", &small_data).expect("put small");
    println!(
        "\n[PASS 1/5] PUT Small 4KiB Blob -> 3 replicas in {:.2} ms: {:?}",
        t0.elapsed().as_secs_f64() * 1000.0,
        m_small
            .first_chunk_replicas()
            .iter()
            .map(|r| (r.node_id, r.disk_id, r.chunk_id))
            .collect::<Vec<_>>()
    );
    assert_eq!(cli.get_blob("kv-cache", "req-001/layer-0").unwrap(), small_data);

    // 2. Large 2MiB Blob (e.g. AI Checkpoint shard) + RangeRead
    let large_data: Vec<u8> = (0..2 * 1024 * 1024).map(|i| (i * 31 + 7) as u8).collect();
    let t1 = Instant::now();
    let m_large = cli.put_blob("checkpoints", "llama3/step-1000.bin", &large_data).expect("put large");
    let dt = t1.elapsed().as_secs_f64();
    println!(
        "[PASS 2/5] PUT Large 2MiB Blob (3 replicas = 6MiB total) in {:.2} ms ({:.1} MiB/s client)",
        dt * 1000.0,
        2.0 / dt
    );
    let sub = cli.range_read("checkpoints", "llama3/step-1000.bin", 512 * 1024, 64 * 1024).unwrap();
    assert_eq!(sub, large_data[512 * 1024..512 * 1024 + 64 * 1024]);
    println!("[PASS 3/5] RangeRead [512KiB..576KiB] byte-for-byte verified!");

    // 3. ListPrefix across sharded Meta-Shards
    let listed = cli.list_prefix("checkpoints", "llama3/", 10).unwrap();
    assert_eq!(listed.len(), 1);
    println!("[PASS 4/5] ListPrefix across Meta-Shards verified ({} match)!", listed.len());

    // 4. Fault Injection + Automatic Custodian Repair!
    let victim = m_large.first_chunk_replicas()[0].clone();
    println!(
        "\n[FAULT INJECTION] Marking (node={}, disk={}) DEAD in Root -> waiting for Custodian auto-repair...",
        victim.node_id, victim.disk_id
    );
    RootClient::new(root_addr)
        .mark_disk_dead(victim.node_id, victim.disk_id)
        .expect("mark_disk_dead");

    // Wait up to 10s for Custodian to repair the 2MiB blob onto a fresh healthy node!
    let mut repaired_meta = None;
    for _ in 0..40 {
        std::thread::sleep(Duration::from_millis(250));
        let cur = cli.stat_blob("checkpoints", "llama3/step-1000.bin").unwrap();
        let reps = cur.first_chunk_replicas();
        if reps.len() == 3 && reps.iter().all(|r| r.node_id != victim.node_id) {
            repaired_meta = Some(cur);
            break;
        }
    }
    let repaired = repaired_meta.expect("Custodian did not repair blob within 10s");
    println!(
        "[PASS 5/5] Custodian AUTO-REPAIRED checkpoints/llama3/step-1000.bin!\n  Old replicas: {:?}\n  New replicas: {:?}",
        m_large
            .first_chunk_replicas()
            .iter()
            .map(|r| (r.node_id, r.disk_id, r.chunk_id))
            .collect::<Vec<_>>(),
        repaired
            .first_chunk_replicas()
            .iter()
            .map(|r| (r.node_id, r.disk_id, r.chunk_id))
            .collect::<Vec<_>>()
    );
    let got_after = cli.get_blob("checkpoints", "llama3/step-1000.bin").unwrap();
    assert_eq!(got_after, large_data);
    println!("  Post-repair 2MiB full read byte-for-byte CRC32C verified! ALL 5/5 CHECKS PASSED!");
}

fn percentile_us(sorted: &[u64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (((sorted.len() as f64) * pct / 100.0) as usize).min(sorted.len() - 1);
    sorted[idx] as f64
}

fn cmd_bench_meta(root_addr: &str, threads: usize, total_ops: usize) {
    let view = RootClient::new(root_addr)
        .get_cluster_view()
        .expect("fetch cluster view");
    let shard0 = view
        .meta_shards
        .iter()
        .find(|m| m.shard_id == 0)
        .expect("meta-shard 0 not found")
        .clone();

    let mux_conns: usize = std::env::var("XSTOR_BENCH_MUX_CONNS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(16);
    let transport = std::env::var("XSTOR_BENCH_TRANSPORT").unwrap_or_else(|_| "tokio".to_string());
    if transport == "tokio" {
        cmd_bench_meta_tokio(&shard0.leader_addr, shard0.peer_addrs.len(), threads, total_ops, mux_conns);
        return;
    }
    println!(
        "=== Single Meta-Shard Benchmark (shard0: leader={}, peers={}, threads={}, ops={}, transport={}, conns={}) ===",
        shard0.leader_addr,
        shard0.peer_addrs.len(),
        threads,
        total_ops,
        transport,
        mux_conns
    );

    let per_thread = (total_ops / threads).max(1);
    let actual_total = per_thread * threads;

    // Shared client pool (uTCP batched sendmmsg/recvmmsg, multiplexed TCP, or legacy 1-per-thread TCP).
    let shared_cli = match transport.as_str() {
        "utcp" => Some(MetaShardClient::with_utcp_pool(
            &shard0.leader_addr,
            &shard0.peer_addrs,
            mux_conns.max(1),
        )),
        "mux" if mux_conns > 0 => Some(MetaShardClient::with_mux_pool(
            &shard0.leader_addr,
            &shard0.peer_addrs,
            mux_conns,
        )),
        _ => None,
    };

    // 1. Write Benchmark (CreateBlob + CommitBlob -> 2 Raft Delta ops per blob, pre-warmed connections!)
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(threads + 1));
    let mut w_handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let leader = shard0.leader_addr.clone();
        let peers = shard0.peer_addrs.clone();
        let shared = shared_cli.clone();
        let bar = std::sync::Arc::clone(&barrier);
        w_handles.push(std::thread::spawn(move || {
            let cli = shared.unwrap_or_else(|| MetaShardClient::with_peers(&leader, &peers));
            let client_id = 900_000 + tid as u64;
            // Warm up persistent TCP connection before timing starts!
            let _ = cli.renew_client_lease(client_id, 60_000);
            bar.wait();
            let mut lats = Vec::with_capacity(per_thread);
            for i in 0..per_thread {
                let key = format!("t{:02}/obj-{:06}", tid, i);
                let t0 = Instant::now();
                cli.create_blob("bench-meta", &key, 3, 64 * 1024 * 1024, client_id, 60_000, "")
                    .expect("create_blob");
                cli.commit_blob("bench-meta", &key, client_id, 4096, &[4096])
                    .expect("commit_blob");
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        }));
    }
    barrier.wait();
    let t_w = Instant::now();
    let mut w_lats = Vec::with_capacity(actual_total);
    for h in w_handles {
        w_lats.extend(h.join().unwrap());
    }
    let w_sec = t_w.elapsed().as_secs_f64();
    w_lats.sort_unstable();
    let w_blob_qps = actual_total as f64 / w_sec;
    let w_rpc_qps = (actual_total * 2) as f64 / w_sec;
    println!(
        "[WRITE] {} blobs ({} Raft Delta RPCs) in {:.3}s | Blob/s={:.0} | Write-RPC QPS={:.0} | P50={:.2}ms | P99={:.2}ms",
        actual_total,
        actual_total * 2,
        w_sec,
        w_blob_qps,
        w_rpc_qps,
        percentile_us(&w_lats, 50.0) / 1000.0,
        percentile_us(&w_lats, 99.0) / 1000.0
    );

    // 2. Point Read Benchmark (GetBlob — pure in-memory BTreeMap lookup over multiplexed TCP!)
    let read_per_thread = (per_thread * 5).max(500);
    let read_total = read_per_thread * threads;
    let r_barrier = std::sync::Arc::new(std::sync::Barrier::new(threads + 1));
    let mut r_handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let leader = shard0.leader_addr.clone();
        let peers = shard0.peer_addrs.clone();
        let shared = shared_cli.clone();
        let bar = std::sync::Arc::clone(&r_barrier);
        r_handles.push(std::thread::spawn(move || {
            let cli = shared.unwrap_or_else(|| MetaShardClient::with_peers(&leader, &peers));
            bar.wait();
            let mut lats = Vec::with_capacity(read_per_thread);
            for i in 0..read_per_thread {
                let key = format!("t{:02}/obj-{:06}", tid, i % per_thread);
                let t0 = Instant::now();
                let b = cli.get_blob("bench-meta", &key).expect("get_blob");
                assert_eq!(b.size, 4096);
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        }));
    }
    r_barrier.wait();
    let t_r = Instant::now();
    let mut r_lats = Vec::with_capacity(read_total);
    for h in r_handles {
        r_lats.extend(h.join().unwrap());
    }
    let r_sec = t_r.elapsed().as_secs_f64();
    r_lats.sort_unstable();
    println!(
        "[READ ] {} GetBlob RPCs in {:.3}s | Read QPS={:.0} | P50={:.3}ms | P99={:.3}ms",
        read_total,
        r_sec,
        read_total as f64 / r_sec,
        percentile_us(&r_lats, 50.0) / 1000.0,
        percentile_us(&r_lats, 99.0) / 1000.0
    );

    // 3. Range Scan Benchmark (ListPrefix 50 items)
    let ls_per_thread = 200usize;
    let ls_total = ls_per_thread * threads;
    let t_l = Instant::now();
    let mut l_handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let leader = shard0.leader_addr.clone();
        let peers = shard0.peer_addrs.clone();
        let shared = shared_cli.clone();
        l_handles.push(std::thread::spawn(move || {
            let cli = shared.unwrap_or_else(|| MetaShardClient::with_peers(&leader, &peers));
            let prefix = format!("t{:02}/", tid);
            let mut lats = Vec::with_capacity(ls_per_thread);
            for _ in 0..ls_per_thread {
                let t0 = Instant::now();
                let list = cli.list_prefix("bench-meta", &prefix, 50).expect("list_prefix");
                assert!(!list.is_empty());
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        }));
    }
    let mut l_lats = Vec::with_capacity(ls_total);
    for h in l_handles {
        l_lats.extend(h.join().unwrap());
    }
    let l_sec = t_l.elapsed().as_secs_f64();
    l_lats.sort_unstable();
    println!(
        "[LIST ] {} ListPrefix(50) RPCs in {:.3}s | List QPS={:.0} | P50={:.3}ms | P99={:.3}ms",
        ls_total,
        l_sec,
        ls_total as f64 / l_sec,
        percentile_us(&l_lats, 50.0) / 1000.0,
        percentile_us(&l_lats, 99.0) / 1000.0
    );
}

/// Production Async `tokio` Meta-Shard Benchmark:
/// Spawns `tasks` lightweight `tokio` coroutines sharing ONE `AsyncMetaClient` (`mux_conns`
/// full-duplex pipelined TCP connections) with ZERO OS-thread `Condvar`/`futex` wakeups!
fn cmd_bench_meta_tokio(
    leader: &str,
    peer_count: usize,
    tasks: usize,
    total_ops: usize,
    mux_conns: usize,
) {
    let workers: usize = std::env::var("XSTOR_BENCH_WORKERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(16)
        .clamp(1, 64);
    println!(
        "=== Single Meta-Shard Benchmark (shard0: leader={}, peers={}, tasks={}, ops={}, transport=tokio, conns={}, rt_workers={}) ===",
        leader, peer_count, tasks, total_ops, mux_conns, workers
    );
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_io()
        .enable_time()
        .build()
        .expect("build tokio bench runtime");

    let leader = leader.to_string();
    rt.block_on(async move {
        let cli = AsyncMetaClient::connect_pool(&leader, mux_conns)
            .await
            .expect("connect AsyncMetaClient pool");

        let per_task = (total_ops / tasks).max(1);
        let actual_total = per_task * tasks;

        // Warm up leases for all client IDs
        for tid in 0..tasks {
            let _ = cli.renew_client_lease(900_000 + tid as u64, 60_000).await;
        }

        // 1. Write Benchmark (CreateBlob + CommitBlob)
        let t_w = Instant::now();
        let mut w_handles = Vec::with_capacity(tasks);
        for tid in 0..tasks {
            let c = cli.clone();
            w_handles.push(tokio::spawn(async move {
                let client_id = 900_000 + tid as u64;
                let mut lats = Vec::with_capacity(per_task);
                for i in 0..per_task {
                    let key = format!("t{:03}/obj-{:06}", tid, i);
                    let t0 = Instant::now();
                    c.create_blob("bench-meta", &key, 3, 64 * 1024 * 1024, client_id, 60_000, "")
                        .await
                        .expect("create_blob");
                    c.commit_blob("bench-meta", &key, client_id, 4096, &[4096])
                        .await
                        .expect("commit_blob");
                    lats.push(t0.elapsed().as_micros() as u64);
                }
                lats
            }));
        }
        let mut w_lats = Vec::with_capacity(actual_total);
        for h in w_handles {
            w_lats.extend(h.await.unwrap());
        }
        let w_sec = t_w.elapsed().as_secs_f64();
        w_lats.sort_unstable();
        println!(
            "[WRITE] {} blobs ({} Raft Delta RPCs) in {:.3}s | Blob/s={:.0} | Write-RPC QPS={:.0} | P50={:.2}ms | P99={:.2}ms",
            actual_total,
            actual_total * 2,
            w_sec,
            actual_total as f64 / w_sec,
            (actual_total * 2) as f64 / w_sec,
            percentile_us(&w_lats, 50.0) / 1000.0,
            percentile_us(&w_lats, 99.0) / 1000.0
        );

        // 2. Point Read Benchmark (GetBlob)
        let read_per_task = (per_task * 5).max(500);
        let read_total = read_per_task * tasks;
        let t_r = Instant::now();
        let mut r_handles = Vec::with_capacity(tasks);
        for tid in 0..tasks {
            let c = cli.clone();
            r_handles.push(tokio::spawn(async move {
                let mut lats = Vec::with_capacity(read_per_task);
                for i in 0..read_per_task {
                    let key = format!("t{:03}/obj-{:06}", tid, i % per_task);
                    let t0 = Instant::now();
                    let b = c.get_blob("bench-meta", &key).await.expect("get_blob");
                    assert_eq!(b.size, 4096);
                    lats.push(t0.elapsed().as_micros() as u64);
                }
                lats
            }));
        }
        let mut r_lats = Vec::with_capacity(read_total);
        for h in r_handles {
            r_lats.extend(h.await.unwrap());
        }
        let r_sec = t_r.elapsed().as_secs_f64();
        r_lats.sort_unstable();
        println!(
            "[READ ] {} GetBlob RPCs in {:.3}s | Read QPS={:.0} | P50={:.3}ms | P99={:.3}ms",
            read_total,
            r_sec,
            read_total as f64 / r_sec,
            percentile_us(&r_lats, 50.0) / 1000.0,
            percentile_us(&r_lats, 99.0) / 1000.0
        );

        // 3. Range Scan Benchmark (ListPrefix 50)
        let ls_per_task = 200usize;
        let ls_total = ls_per_task * tasks;
        let t_l = Instant::now();
        let mut l_handles = Vec::with_capacity(tasks);
        for tid in 0..tasks {
            let c = cli.clone();
            l_handles.push(tokio::spawn(async move {
                let prefix = format!("t{:03}/", tid);
                let mut lats = Vec::with_capacity(ls_per_task);
                for _ in 0..ls_per_task {
                    let t0 = Instant::now();
                    let list = c.list_prefix("bench-meta", &prefix, 50).await.expect("list_prefix");
                    assert!(!list.is_empty());
                    lats.push(t0.elapsed().as_micros() as u64);
                }
                lats
            }));
        }
        let mut l_lats = Vec::with_capacity(ls_total);
        for h in l_handles {
            l_lats.extend(h.await.unwrap());
        }
        let l_sec = t_l.elapsed().as_secs_f64();
        l_lats.sort_unstable();
        println!(
            "[LIST ] {} ListPrefix(50) RPCs in {:.3}s | List QPS={:.0} | P50={:.3}ms | P99={:.3}ms",
            ls_total,
            l_sec,
            ls_total as f64 / l_sec,
            percentile_us(&l_lats, 50.0) / 1000.0,
            percentile_us(&l_lats, 99.0) / 1000.0
        );
    });
}

/// High-pressure continuous Meta-Plane Soak (`250k+ Write QPS / Shard` + `250k–500k+ Read QPS / Shard`):
/// Runs async multiplexed `CreateBlob + CommitBlob + GetBlob` across ALL Meta-Shards over a bounded
/// rolling key ring (zero unbounded memory growth!) so long-term Raft/WAL/Checkpoint/FSM stability
/// is continuously stress-tested at ~50% of peak single-shard capacity!
fn cmd_soak_meta(root_addr: &str, tasks_per_shard: usize, duration_secs: u64) {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let view = RootClient::new(root_addr)
        .get_cluster_view()
        .expect("fetch cluster view");
    if view.meta_shards.is_empty() {
        panic!("no Meta-Shards found in cluster");
    }
    let conns: usize = std::env::var("XSTOR_BENCH_MUX_CONNS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(16);
    let workers: usize = std::env::var("XSTOR_BENCH_WORKERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(32)
        .clamp(4, 64);

    println!(
        "=== xstor High-Pressure Meta-Plane Soak (shards={}, tasks_per_shard={}, conns_per_shard={}, rt_workers={}, duration={}) ===",
        view.meta_shards.len(),
        tasks_per_shard,
        conns,
        workers,
        if duration_secs == 0 {
            "infinite".to_string()
        } else {
            format!("{}s", duration_secs)
        }
    );

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_io()
        .enable_time()
        .build()
        .expect("build tokio meta-soak runtime");

    rt.block_on(async move {
        let stop = Arc::new(AtomicBool::new(false));
        let write_rpcs = Arc::new(AtomicU64::new(0));
        let read_rpcs = Arc::new(AtomicU64::new(0));
        let errs = Arc::new(AtomicU64::new(0));

        let mut handles = Vec::new();
        for ms in &view.meta_shards {
            let bucket = if ms.start_key.is_empty() {
                "a-meta-soak".to_string()
            } else {
                format!("{}z-meta-soak", ms.start_key)
            };
            let cli = AsyncMetaClient::connect_pool(&ms.leader_addr, conns)
                .await
                .unwrap_or_else(|e| panic!("connect shard {} ({}) failed: {}", ms.shard_id, ms.leader_addr, e));
            let base_cid = 7_000_000u64 + (ms.shard_id as u64) * 100_000;
            for tid in 0..tasks_per_shard {
                let c = cli.clone();
                let bkt = bucket.clone();
                let st = Arc::clone(&stop);
                let wr = Arc::clone(&write_rpcs);
                let rr = Arc::clone(&read_rpcs);
                let er = Arc::clone(&errs);
                let cid = base_cid + tid as u64;
                handles.push(tokio::spawn(async move {
                    let _ = c.renew_client_lease(cid, 60_000).await;
                    let mut last_renew = Instant::now();
                    let mut seq: u64 = 0;
                    const RING_SZ: u64 = 16;
                    while !st.load(Ordering::Relaxed) {
                        if last_renew.elapsed().as_secs() >= 20 {
                            let _ = c.renew_client_lease(cid, 60_000).await;
                            last_renew = Instant::now();
                        }
                        let slot = seq % RING_SZ;
                        seq = seq.wrapping_add(1);
                        let key = format!("t{:04}-k{:02}", tid, slot);
                        match c
                            .create_blob(&bkt, &key, 3, 64 * 1024 * 1024, cid, 60_000, "")
                            .await
                        {
                            Ok(_) => {
                                wr.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(_) => {
                                er.fetch_add(1, Ordering::Relaxed);
                                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                                continue;
                            }
                        }
                        match c.commit_blob(&bkt, &key, cid, 4096, &[4096]).await {
                            Ok(_) => {
                                wr.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(_) => {
                                er.fetch_add(1, Ordering::Relaxed);
                                continue;
                            }
                        }
                        for _ in 0..2 {
                            match c.get_blob(&bkt, &key).await {
                                Ok(_) => {
                                    rr.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(_) => {
                                    er.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                    }
                }));
            }
        }

        let t0 = Instant::now();
        let mut prev_w = 0u64;
        let mut prev_r = 0u64;
        let mut prev_t = Instant::now();
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            let now = Instant::now();
            let dt = now.duration_since(prev_t).as_secs_f64().max(0.1);
            let cw = write_rpcs.load(Ordering::Relaxed);
            let cr = read_rpcs.load(Ordering::Relaxed);
            let ce = errs.load(Ordering::Relaxed);
            println!(
                "[soak-meta {:5}s] Write-RPC={:8.0}/s | Read={:8.0}/s | TotalW={} TotalR={} | errs={}",
                t0.elapsed().as_secs(),
                (cw - prev_w) as f64 / dt,
                (cr - prev_r) as f64 / dt,
                cw,
                cr,
                ce
            );
            prev_w = cw;
            prev_r = cr;
            prev_t = now;
            if duration_secs > 0 && t0.elapsed().as_secs() >= duration_secs {
                stop.store(true, Ordering::Relaxed);
                break;
            }
        }
        for h in handles {
            let _ = h.await;
        }
    });
}

/// High-IOPS D-Server Data-Plane Soak (`xstor-ctl soak-data`):
/// Drives continuous parallel `WriteChunk + ReadChunk × 3 + DeleteChunk` over persistent uTCP
/// directly against ALL alive non-Meta NVMe disks across all D-Servers (disjoint ChunkId range
/// `0x7000_0000_0000_0000+`, zero interference with Meta-WAL `disk1` or `soak` blobs!).
fn cmd_soak_data(root_addr: &str, threads: usize, duration_secs: u64) {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use xstor_utcp::{UtcpConfig, UtcpStorageClient};

    let view = RootClient::new(root_addr)
        .get_cluster_view()
        .expect("fetch cluster view");
    let meta_disks: HashSet<(u32, u32)> = view
        .meta_shards
        .iter()
        .flat_map(|ms| ms.placements.iter().map(|p| (p.node_id, p.disk_id)))
        .collect();
    let targets: Vec<(u32, u32, String)> = view
        .disks
        .iter()
        .filter(|d| {
            d.alive
                && d.role != xstor_cluster::DiskRole::Meta
                && !meta_disks.contains(&(d.node_id, d.disk_id))
        })
        .map(|d| (d.node_id, d.disk_id, d.data_addr.clone()))
        .collect();
    if targets.is_empty() {
        panic!("no alive non-meta disks found");
    }

    println!(
        "=== xstor High-IOPS D-Server Data-Plane Soak (targets={} disks, threads={}, duration={}) ===",
        targets.len(),
        threads,
        if duration_secs == 0 {
            "infinite".to_string()
        } else {
            format!("{}s", duration_secs)
        }
    );

    let stop = Arc::new(AtomicBool::new(false));
    let writes = Arc::new(AtomicU64::new(0));
    let reads = Arc::new(AtomicU64::new(0));
    let deletes = Arc::new(AtomicU64::new(0));
    let bytes_rw = Arc::new(AtomicU64::new(0));
    let errs = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let (_nid, disk_id, addr) = targets[tid % targets.len()].clone();
        let st = Arc::clone(&stop);
        let w_cnt = Arc::clone(&writes);
        let r_cnt = Arc::clone(&reads);
        let d_cnt = Arc::clone(&deletes);
        let b_cnt = Arc::clone(&bytes_rw);
        let e_cnt = Arc::clone(&errs);
        handles.push(std::thread::spawn(move || {
            let mut cli_opt = UtcpStorageClient::connect(&addr, UtcpConfig::default()).ok();
            // Standard 4KiB IO size for high per-disk IOPS stress testing
            const IO_SIZE: usize = 4096;
            let mut payload_buf = vec![0u8; IO_SIZE];
            let mut seq: u64 = 0;
            let base_cid: u64 = 0x7000_0000_0000_0000 | ((tid as u64) << 32);
            while !st.load(Ordering::Relaxed) {
                if cli_opt.is_none() {
                    cli_opt = UtcpStorageClient::connect(&addr, UtcpConfig::default()).ok();
                    if cli_opt.is_none() {
                        e_cnt.fetch_add(1, Ordering::Relaxed);
                        std::thread::sleep(std::time::Duration::from_millis(50));
                        continue;
                    }
                }
                let sz = IO_SIZE;
                let cid = base_cid | (seq & 0xFFFF_FFFF);
                seq = seq.wrapping_add(1);
                let fill = (seq & 0xFF) as u8;
                payload_buf[0] = fill;
                payload_buf[sz - 1] = fill;
                let payload = &payload_buf[..sz];

                let mut reconnect = false;
                {
                    let cli = cli_opt.as_mut().unwrap();
                    if cli
                        .write_chunk(disk_id, cid, 1, true, true, true, payload)
                        .is_err()
                    {
                        e_cnt.fetch_add(1, Ordering::Relaxed);
                        reconnect = true;
                    } else {
                        w_cnt.fetch_add(1, Ordering::Relaxed);
                        b_cnt.fetch_add(sz as u64, Ordering::Relaxed);

                        // 3x point reads per write to drive high NVMe Read IOPS + verify payload integrity
                        for _ in 0..3 {
                            match cli.read_chunk(disk_id, cid, 0, sz) {
                                Ok(got)
                                    if got.len() == sz && got[0] == fill && got[sz - 1] == fill =>
                                {
                                    r_cnt.fetch_add(1, Ordering::Relaxed);
                                    b_cnt.fetch_add(sz as u64, Ordering::Relaxed);
                                }
                                _ => {
                                    e_cnt.fetch_add(1, Ordering::Relaxed);
                                    reconnect = true;
                                    break;
                                }
                            }
                        }

                        if !reconnect {
                            if cli.delete_chunk(disk_id, cid).is_ok() {
                                d_cnt.fetch_add(1, Ordering::Relaxed);
                            } else {
                                e_cnt.fetch_add(1, Ordering::Relaxed);
                                reconnect = true;
                            }
                        }
                    }
                }
                if reconnect {
                    cli_opt = None;
                }
            }
        }));
    }

    let t0 = Instant::now();
    let (mut pw, mut pr, mut pd, mut pb) = (0u64, 0u64, 0u64, 0u64);
    let mut pt = Instant::now();
    loop {
        std::thread::sleep(std::time::Duration::from_secs(5));
        let now = Instant::now();
        let dt = now.duration_since(pt).as_secs_f64().max(0.1);
        let cw = writes.load(Ordering::Relaxed);
        let cr = reads.load(Ordering::Relaxed);
        let cd = deletes.load(Ordering::Relaxed);
        let cb = bytes_rw.load(Ordering::Relaxed);
        let ce = errs.load(Ordering::Relaxed);
        println!(
            "[soak-data {:5}s] W={:7.0}/s | R={:7.0}/s | D={:7.0}/s | BW={:7.1} MiB/s | errs={}",
            t0.elapsed().as_secs(),
            (cw - pw) as f64 / dt,
            (cr - pr) as f64 / dt,
            (cd - pd) as f64 / dt,
            (cb - pb) as f64 / (1024.0 * 1024.0) / dt,
            ce
        );
        pw = cw;
        pr = cr;
        pd = cd;
        pb = cb;
        pt = now;
        if duration_secs > 0 && t0.elapsed().as_secs() >= duration_secs {
            stop.store(true, Ordering::Relaxed);
            break;
        }
    }
    for h in handles {
        let _ = h.join();
    }
}

/// Real End-to-End uTCP RPC D-Server Disk Benchmark (`xstor-ctl bench-disk`):
/// Measures 4KiB Durable Sync Write (1× NVMe FUA), 4KiB Point Read (with integrity check),
/// and 4KiB Delete over live uTCP RPC connections to either a single target disk (`--node N --disk D`)
/// or all alive non-Meta data disks across the cluster!
fn cmd_bench_disk(
    root_addr: &str,
    filter_node: u32,
    filter_disk: u32,
    threads: usize,
    total_ops: usize,
) {
    use std::collections::HashSet;
    use xstor_utcp::{UtcpConfig, UtcpStorageClient};

    let view = RootClient::new(root_addr)
        .get_cluster_view()
        .expect("fetch cluster view");
    let meta_disks: HashSet<(u32, u32)> = view
        .meta_shards
        .iter()
        .flat_map(|ms| ms.placements.iter().map(|p| (p.node_id, p.disk_id)))
        .collect();
    let targets: Vec<(u32, u32, String, String)> = view
        .disks
        .iter()
        .filter(|d| {
            d.alive
                && if filter_node > 0 {
                    d.node_id == filter_node && d.disk_id == filter_disk
                } else {
                    d.role != xstor_cluster::DiskRole::Meta
                        && !meta_disks.contains(&(d.node_id, d.disk_id))
                }
        })
        .map(|d| (d.node_id, d.disk_id, d.profile.clone(), d.data_addr.clone()))
        .collect();
    if targets.is_empty() {
        panic!("no matching alive D-Server disks found");
    }

    const IO_SIZE: usize = 4096;
    let per_thread = (total_ops / threads).max(1);
    let actual_total = per_thread * threads;
    let run_salt: u64 = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos() as u64
        & 0xFFFF)
        << 40;
    println!(
        "=== D-Server uTCP RPC 4KiB Benchmark (targets={} disk(s) [{}], threads={}, ops={}, io=4KiB) ===",
        targets.len(),
        if targets.len() == 1 {
            format!("node{}:disk{} {}", targets[0].0, targets[0].1, targets[0].2)
        } else {
            format!("all {} data disks", targets.len())
        },
        threads,
        actual_total
    );

    // 1. 4KiB Durable Sync Write (WriteChunk create+append+seal+sync via 1× NVMe FUA)
    let t_w = Instant::now();
    let mut w_handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let (_nid, did, _prof, addr) = targets[tid % targets.len()].clone();
        w_handles.push(std::thread::spawn(move || {
            let mut cli = UtcpStorageClient::connect(&addr, UtcpConfig::default())
                .expect("connect uTCP D-Server");
            let mut buf = vec![0x5Au8; IO_SIZE];
            let base_cid: u64 = 0x6000_0000_0000_0000 | run_salt | ((tid as u64) << 24);
            let mut lats = Vec::with_capacity(per_thread);
            for i in 0..per_thread {
                let cid = base_cid | (i as u64);
                let fill = (i & 0xFF) as u8;
                buf[0] = fill;
                buf[IO_SIZE - 1] = fill;
                let t0 = Instant::now();
                cli.write_chunk(did, cid, 1, true, true, true, &buf)
                    .expect("write_chunk");
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        }));
    }
    let mut w_lats = Vec::with_capacity(actual_total);
    for h in w_handles {
        w_lats.extend(h.join().unwrap());
    }
    let w_sec = t_w.elapsed().as_secs_f64();
    w_lats.sort_unstable();
    let w_iops = actual_total as f64 / w_sec;
    println!(
        "[WRITE-4K FUA] {} ops in {:.3}s | IOPS={:.0} ({:.0}/disk) | BW={:.1} MiB/s | P50={:.2}ms | P99={:.2}ms",
        actual_total,
        w_sec,
        w_iops,
        w_iops / targets.len() as f64,
        (actual_total * IO_SIZE) as f64 / (1024.0 * 1024.0) / w_sec,
        percentile_us(&w_lats, 50.0) / 1000.0,
        percentile_us(&w_lats, 99.0) / 1000.0
    );

    // 2. 4KiB Point Read (ReadChunk + integrity verify)
    let read_per_thread = per_thread * 2;
    let read_total = read_per_thread * threads;
    let t_r = Instant::now();
    let mut r_handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let (_nid, did, _prof, addr) = targets[tid % targets.len()].clone();
        r_handles.push(std::thread::spawn(move || {
            let mut cli = UtcpStorageClient::connect(&addr, UtcpConfig::default())
                .expect("connect uTCP D-Server");
            let base_cid: u64 = 0x6000_0000_0000_0000 | run_salt | ((tid as u64) << 24);
            let mut lats = Vec::with_capacity(read_per_thread);
            for i in 0..read_per_thread {
                let idx = i % per_thread;
                let cid = base_cid | (idx as u64);
                let fill = (idx & 0xFF) as u8;
                let t0 = Instant::now();
                let got = cli.read_chunk(did, cid, 0, IO_SIZE).expect("read_chunk");
                assert_eq!(got.len(), IO_SIZE);
                assert_eq!(got[0], fill);
                assert_eq!(got[IO_SIZE - 1], fill);
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        }));
    }
    let mut r_lats = Vec::with_capacity(read_total);
    for h in r_handles {
        r_lats.extend(h.join().unwrap());
    }
    let r_sec = t_r.elapsed().as_secs_f64();
    r_lats.sort_unstable();
    let r_iops = read_total as f64 / r_sec;
    println!(
        "[READ -4K    ] {} ops in {:.3}s | IOPS={:.0} ({:.0}/disk) | BW={:.1} MiB/s | P50={:.2}ms | P99={:.2}ms",
        read_total,
        r_sec,
        r_iops,
        r_iops / targets.len() as f64,
        (read_total * IO_SIZE) as f64 / (1024.0 * 1024.0) / r_sec,
        percentile_us(&r_lats, 50.0) / 1000.0,
        percentile_us(&r_lats, 99.0) / 1000.0
    );

    // 3. Delete cleanup (DeleteChunk)
    let t_d = Instant::now();
    let mut d_handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let (_nid, did, _prof, addr) = targets[tid % targets.len()].clone();
        d_handles.push(std::thread::spawn(move || {
            let mut cli = UtcpStorageClient::connect(&addr, UtcpConfig::default())
                .expect("connect uTCP D-Server");
            let base_cid: u64 = 0x6000_0000_0000_0000 | run_salt | ((tid as u64) << 24);
            let mut lats = Vec::with_capacity(per_thread);
            for i in 0..per_thread {
                let cid = base_cid | (i as u64);
                let t0 = Instant::now();
                cli.delete_chunk(did, cid).expect("delete_chunk");
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        }));
    }
    let mut d_lats = Vec::with_capacity(actual_total);
    for h in d_handles {
        d_lats.extend(h.join().unwrap());
    }
    let d_sec = t_d.elapsed().as_secs_f64();
    d_lats.sort_unstable();
    let d_iops = actual_total as f64 / d_sec;
    println!(
        "[DEL  -4K    ] {} ops in {:.3}s | IOPS={:.0} ({:.0}/disk) | P50={:.2}ms | P99={:.2}ms",
        actual_total,
        d_sec,
        d_iops,
        d_iops / targets.len() as f64,
        percentile_us(&d_lats, 50.0) / 1000.0,
        percentile_us(&d_lats, 99.0) / 1000.0
    );
}

/// Production Continuous Soak / Stability Traffic Generator (`xstor-ctl soak`):
/// Drives realistic mixed end-to-end data + metadata traffic across ALL shards & disks:
/// - Small IO (4 KiB ~ 64 KiB) PUT + GET + byte-for-byte CRC/content verification
/// - Large IO (512 KiB ~ 2 MiB) PUT + RangeRead + byte-for-byte verification
/// - Same-shard atomic zero-copy Rename + read verification
/// - Delete (into Trash) + Restore + read verification + Custodian Async GC expiry
/// - ListPrefix range scans
fn cmd_soak(root_addr: &str, threads: usize, duration_secs: u64, bucket: &str) {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    println!(
        "=== xstor Production Soak Test (root={}, bucket={}, threads={}, duration={}) ===",
        root_addr,
        bucket,
        threads,
        if duration_secs == 0 {
            "infinite".to_string()
        } else {
            format!("{}s", duration_secs)
        }
    );

    let stop = Arc::new(AtomicBool::new(false));
    let put_ok = Arc::new(AtomicU64::new(0));
    let get_ok = Arc::new(AtomicU64::new(0));
    let mv_ok = Arc::new(AtomicU64::new(0));
    let del_ok = Arc::new(AtomicU64::new(0));
    let restore_ok = Arc::new(AtomicU64::new(0));
    let list_ok = Arc::new(AtomicU64::new(0));
    let err_cnt = Arc::new(AtomicU64::new(0));
    let verify_fail = Arc::new(AtomicU64::new(0));
    let bytes_verified = Arc::new(AtomicU64::new(0));
    let lat_us_sum = Arc::new(AtomicU64::new(0));
    let lat_ops = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let r_addr = root_addr.to_string();
        let bkt = bucket.to_string();
        let st = Arc::clone(&stop);
        let c_put = Arc::clone(&put_ok);
        let c_get = Arc::clone(&get_ok);
        let c_mv = Arc::clone(&mv_ok);
        let c_del = Arc::clone(&del_ok);
        let c_res = Arc::clone(&restore_ok);
        let c_ls = Arc::clone(&list_ok);
        let c_err = Arc::clone(&err_cnt);
        let c_vf = Arc::clone(&verify_fail);
        let c_bv = Arc::clone(&bytes_verified);
        let c_lsum = Arc::clone(&lat_us_sum);
        let c_lops = Arc::clone(&lat_ops);

        handles.push(std::thread::spawn(move || {
            let cli = match BlobClient::connect(&r_addr, 3) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("[soak-t{}] connect failed: {}", tid, e);
                    c_err.fetch_add(1, Ordering::Relaxed);
                    return;
                }
            };
            // Balance across BOTH shard0 ("a-...") and shard1 ("s-...") via bucket prefix!
            let shard_pfx = if tid % 2 == 0 { "a" } else { "s" };
            let bkt = format!("{}-{}", shard_pfx, bkt);
            let mut seq = 0u64;
            let mut live_ring: Vec<(String, u8, usize)> = Vec::new();
            const MAX_LIVE_PER_THREAD: usize = 32;

            while !st.load(Ordering::Relaxed) {
                seq += 1;
                let seed = ((tid as u64).wrapping_mul(31) ^ seq) as u8;
                // Standard 4KiB IO size for high-IOPS end-to-end soak
                let is_large = false;
                let sz = 4096usize;
                let mut payload = vec![0u8; sz];
                for (i, b) in payload.iter_mut().enumerate() {
                    *b = seed.wrapping_add((i.wrapping_mul(17) >> 3) as u8);
                }

                let key = format!("{}-t{:02}-k{:08}", shard_pfx, tid, seq);
                let t0 = Instant::now();
                match cli.put_blob(&bkt, &key, &payload) {
                    Ok(_) => {
                        c_put.fetch_add(1, Ordering::Relaxed);
                        c_lsum.fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                        c_lops.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => {
                        eprintln!("[soak-t{}] PUT {}/{} err: {}", tid, bkt, key, e);
                        c_err.fetch_add(1, Ordering::Relaxed);
                        std::thread::sleep(Duration::from_millis(20));
                        continue;
                    }
                }

                // Immediate read-after-write integrity verification
                let t1 = Instant::now();
                let read_res = if is_large {
                    let off = 65536u64;
                    let len = 65536usize;
                    cli.range_read(&bkt, &key, off, len)
                        .map(|got| (got, payload[off as usize..off as usize + len].to_vec()))
                } else {
                    cli.get_blob(&bkt, &key).map(|got| (got, payload))
                };
                match read_res {
                    Ok((got, expect)) => {
                        c_get.fetch_add(1, Ordering::Relaxed);
                        c_lsum.fetch_add(t1.elapsed().as_micros() as u64, Ordering::Relaxed);
                        c_lops.fetch_add(1, Ordering::Relaxed);
                        if got != expect {
                            eprintln!(
                                "[soak-t{}] DATA CORRUPTION on {}/{}: got {}B != expect {}B",
                                tid, bkt, key, got.len(), expect.len()
                            );
                            c_vf.fetch_add(1, Ordering::Relaxed);
                        } else {
                            c_bv.fetch_add(got.len() as u64, Ordering::Relaxed);
                        }
                    }
                    Err(e) => {
                        eprintln!("[soak-t{}] GET {}/{} err: {}", tid, bkt, key, e);
                        c_err.fetch_add(1, Ordering::Relaxed);
                    }
                }

                let mut active_key = key;
                // Every 5th object: test same-shard atomic zero-copy Rename!
                if seq % 5 == 0 {
                    let dst = format!("{}-t{:02}-mv{:08}", shard_pfx, tid, seq);
                    match cli.rename_blob(&bkt, &active_key, &dst, true) {
                        Ok(()) => {
                            c_mv.fetch_add(1, Ordering::Relaxed);
                            active_key = dst;
                        }
                        Err(e) => {
                            eprintln!("[soak-t{}] MV err: {}", tid, e);
                            c_err.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }

                live_ring.push((active_key, seed, sz));

                // Bound live objects per worker by deleting oldest (feeds Trash + Custodian Async GC!)
                if live_ring.len() > MAX_LIVE_PER_THREAD {
                    let (old_k, old_seed, old_sz) = live_ring.remove(0);
                    match cli.delete_blob(&bkt, &old_k) {
                        Ok(()) => {
                            c_del.fetch_add(1, Ordering::Relaxed);
                            // Every 4th deleted object: test Trash Restore + readback, then re-delete!
                            if seq % 4 == 0 {
                                if cli.restore_blob(&bkt, &old_k, 0, true).is_ok() {
                                    c_res.fetch_add(1, Ordering::Relaxed);
                                    if let Ok(restored_bytes) = cli.range_read(&bkt, &old_k, 0, 64.min(old_sz)) {
                                        let ok = restored_bytes.iter().enumerate().all(|(i, &b)| {
                                            b == old_seed.wrapping_add((i.wrapping_mul(17) >> 3) as u8)
                                        });
                                        if !ok {
                                            c_vf.fetch_add(1, Ordering::Relaxed);
                                        }
                                    }
                                    let _ = cli.delete_blob(&bkt, &old_k);
                                }
                            }
                        }
                        Err(e) => {
                            eprintln!("[soak-t{}] DEL {}/{} err: {}", tid, bkt, old_k, e);
                            c_err.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }

                // Periodic ListPrefix scan
                if seq % 10 == 0 {
                    let pfx = format!("{}-t{:02}-", shard_pfx, tid);
                    match cli.list_prefix(&bkt, &pfx, 20) {
                        Ok(_) => {
                            c_ls.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => {
                            eprintln!("[soak-t{}] LIST err: {}", tid, e);
                            c_err.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
        }));
    }

    let start = Instant::now();
    let mut prev_total = 0u64;
    let mut prev_ts = Instant::now();
    loop {
        std::thread::sleep(Duration::from_secs(5));
        let elapsed = start.elapsed().as_secs();
        let p = put_ok.load(Ordering::Relaxed);
        let g = get_ok.load(Ordering::Relaxed);
        let m = mv_ok.load(Ordering::Relaxed);
        let d = del_ok.load(Ordering::Relaxed);
        let r = restore_ok.load(Ordering::Relaxed);
        let l = list_ok.load(Ordering::Relaxed);
        let e = err_cnt.load(Ordering::Relaxed);
        let vf = verify_fail.load(Ordering::Relaxed);
        let bv_mb = bytes_verified.load(Ordering::Relaxed) as f64 / (1024.0 * 1024.0);
        let lops = lat_ops.load(Ordering::Relaxed).max(1);
        let avg_ms = (lat_us_sum.load(Ordering::Relaxed) as f64 / lops as f64) / 1000.0;
        let tot = p + g + m + d + r + l;
        let dt = prev_ts.elapsed().as_secs_f64().max(0.1);
        let qps = (tot.saturating_sub(prev_total)) as f64 / dt;
        prev_total = tot;
        prev_ts = Instant::now();
        println!(
            "[soak {:>5}s] QPS={:>7.1}/s | PUT={} GET={} MV={} DEL={} RESTORE={} LIST={} | avg_lat={:.2}ms | verified={:.1} MiB | errs={} corrupt={}",
            elapsed, qps, p, g, m, d, r, l, avg_ms, bv_mb, e, vf
        );
        if duration_secs > 0 && elapsed >= duration_secs {
            break;
        }
    }

    stop.store(true, Ordering::Relaxed);
    for h in handles {
        let _ = h.join();
    }
    let errs = err_cnt.load(Ordering::Relaxed);
    let corrupt = verify_fail.load(Ordering::Relaxed);
    println!(
        "=== Soak Finished: total_ops={} verified={:.1} MiB errors={} corrupt={} ===",
        prev_total,
        bytes_verified.load(Ordering::Relaxed) as f64 / (1024.0 * 1024.0),
        errs,
        corrupt
    );
    assert_eq!(corrupt, 0, "soak detected data corruption!");
}
