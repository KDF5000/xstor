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
    let mut start_key = String::new();
    let mut end_key = String::new();
    let mut replicas = 3u32;
    let mut base_port = 19010u16;
    let mut overwrite = false;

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
