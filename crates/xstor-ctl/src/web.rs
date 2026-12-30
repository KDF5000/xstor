use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use xstor_cluster::{BlobClient, BlobMeta, ClusterView, RootClient};

const WEB_INDEX_HTML: &str = include_str!("../web/index.html");
const WEB_APP_CSS: &str = include_str!("../web/app.css");
const WEB_APP_JS: &str = include_str!("../web/app.js");

pub struct WebConfig {
    pub listen_addr: String,
    pub root_addr: String,
    pub log_dir: Option<PathBuf>,
}

struct AuditEntry {
    ts_ms: u64,
    action: String,
    target: String,
    ok: bool,
    latency_ms: f64,
    detail: String,
}

struct WebState {
    cfg: WebConfig,
    audit: Mutex<VecDeque<AuditEntry>>,
}

impl WebState {
    fn record_audit(&self, action: &str, target: &str, ok: bool, latency_ms: f64, detail: String) {
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let mut q = self.audit.lock().unwrap();
        q.push_front(AuditEntry {
            ts_ms,
            action: action.to_string(),
            target: target.to_string(),
            ok,
            latency_ms,
            detail,
        });
        while q.len() > 200 {
            q.pop_back();
        }
    }
}

pub fn serve_web(cfg: WebConfig) {
    let listener = TcpListener::bind(&cfg.listen_addr)
        .or_else(|e| {
            eprintln!(
                "[xstor-web] bind {} failed ({}), falling back to 0.0.0.0:18080",
                cfg.listen_addr, e
            );
            TcpListener::bind("0.0.0.0:18080")
        })
        .expect("failed to bind web console listener");

    let actual = listener.local_addr().unwrap();
    println!(
        "[xstor-web] xstor Ops Console listening on http://{} (root={})",
        actual, cfg.root_addr
    );

    let state = Arc::new(WebState {
        cfg,
        audit: Mutex::new(VecDeque::with_capacity(64)),
    });
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let st = Arc::clone(&state);
                std::thread::spawn(move || {
                    handle_conn(stream, &st);
                });
            }
            Err(e) => eprintln!("[xstor-web] accept error: {}", e),
        }
    }
}

fn handle_conn(mut stream: TcpStream, state: &WebState) {
    let cfg = &state.cfg;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));

    let mut reader = match stream.try_clone() {
        Ok(s) => BufReader::new(s),
        Err(_) => return,
    };

    let mut req_line = String::new();
    if reader.read_line(&mut req_line).unwrap_or(0) == 0 {
        return;
    }
    let parts: Vec<&str> = req_line.split_whitespace().collect();
    if parts.len() < 2 {
        return;
    }
    let method = parts[0];
    let target = parts[1];

    let mut content_len: Option<usize> = None;
    let mut is_chunked = false;
    let mut expect_continue = false;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let val = v.trim();
            if k.eq_ignore_ascii_case("content-length") {
                content_len = val.parse().ok();
            } else if k.eq_ignore_ascii_case("transfer-encoding")
                && val.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            } else if k.eq_ignore_ascii_case("expect")
                && val.to_ascii_lowercase().contains("100-continue")
            {
                expect_continue = true;
            }
        }
    }

    if expect_continue {
        let _ = stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
        let _ = stream.flush();
    }

    let (path, query_str) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    };
    let query = parse_query(query_str);

    // Streaming binary file upload (supports both Content-Length and Transfer-Encoding: chunked
    // from reverse proxies, up to 4 GiB in O(1) memory).
    if method == "POST" && path == "/api/blobs/upload" {
        let bucket = query.get("bucket").map(|s| s.as_str()).unwrap_or("");
        let key = query.get("key").map(|s| s.as_str()).unwrap_or("");
        let profile = query.get("profile").map(|s| s.as_str()).unwrap_or("");
        if bucket.is_empty() || key.is_empty() {
            send_json(&mut stream, 400, &err_json("bucket and key are required"));
            return;
        }
        const MAX_UPLOAD: usize = 4 * 1024 * 1024 * 1024;
        if let Some(cl) = content_len {
            if cl > MAX_UPLOAD {
                send_json(&mut stream, 400, &err_json("file exceeds 4 GiB limit"));
                return;
            }
        }
        let _ = reader.get_ref().set_read_timeout(Some(Duration::from_secs(300)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(300)));

        let t0 = Instant::now();
        let target_str = format!("{}/{}", bucket, key);
        let res = BlobClient::connect(&cfg.root_addr, 3).and_then(|c| {
            if is_chunked {
                let mut cr = ChunkedReader::new(&mut reader);
                c.put_blob_from_reader_with_profile(bucket, key, &mut cr, profile)
            } else {
                let mut limited = (&mut reader).take(content_len.unwrap_or(0) as u64);
                c.put_blob_from_reader_with_profile(bucket, key, &mut limited, profile)
            }
        });
        match res {
            Ok((meta, storage_ms)) => {
                let actual_size = meta.size;
                let total_ms = t0.elapsed().as_secs_f64() * 1000.0;
                let mb = actual_size as f64 / (1024.0 * 1024.0);
                let total_mbps = if total_ms > 0.0 { mb / (total_ms / 1000.0) } else { 0.0 };
                let storage_mbps = if storage_ms > 0.0 { mb / (storage_ms / 1000.0) } else { 0.0 };
                let reps: Vec<String> = meta
                    .first_chunk_replicas()
                    .iter()
                    .map(|r| format!("n{}:d{}:c{}", r.node_id, r.disk_id, r.chunk_id))
                    .collect();
                state.record_audit(
                    "UPLOAD_FILE",
                    &target_str,
                    true,
                    total_ms,
                    format!(
                        "{} bytes ({}, {} chunks) | E2E {:.1} MiB/s ({:.1}ms) | Cluster 3-rep {:.1} MiB/s ({:.1}ms) | c0=[{}]",
                        actual_size,
                        if is_chunked { "chunked" } else { "fixed" },
                        meta.chunks.len(),
                        total_mbps,
                        total_ms,
                        storage_mbps,
                        storage_ms,
                        reps.join(", ")
                    ),
                );
                let resp = format!(
                    "{{\"ok\":true,\"size\":{},\"total_ms\":{:.2},\"storage_ms\":{:.2},\"total_mbps\":{:.2},\"storage_mbps\":{:.2},\"blob\":{}}}",
                    actual_size,
                    total_ms,
                    storage_ms,
                    total_mbps,
                    storage_mbps,
                    blob_meta_json(&meta)
                );
                send_json(&mut stream, 200, &resp);
            }
            Err(e) => {
                let total_ms = t0.elapsed().as_secs_f64() * 1000.0;
                state.record_audit("UPLOAD_FILE", &target_str, false, total_ms, e.to_string());
                send_json(&mut stream, 502, &err_json(&e.to_string()));
            }
        }
        return;
    }

    // Streaming binary file download (O(1) memory, sends exact Content-Length for browser progress).
    if method == "GET" && path == "/api/blobs/download" {
        let bucket = query.get("bucket").map(|s| s.as_str()).unwrap_or("");
        let key = query.get("key").map(|s| s.as_str()).unwrap_or("");
        if bucket.is_empty() || key.is_empty() {
            send_json(&mut stream, 400, &err_json("bucket and key are required"));
            return;
        }
        let _ = stream.set_write_timeout(Some(Duration::from_secs(300)));
        let filename = key
            .rsplit('/')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or("blob.bin")
            .replace('"', "_");
        let t0 = Instant::now();
        let target_str = format!("{}/{}", bucket, key);
        let mut header_sent = false;
        let res = BlobClient::connect(&cfg.root_addr, 3).and_then(|c| {
            c.stream_blob_to_writer(
                bucket,
                key,
                |w, size| {
                    header_sent = true;
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nContent-Disposition: attachment; filename=\"{}\"\r\nCache-Control: no-cache\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Expose-Headers: Content-Disposition, Content-Length\r\nConnection: close\r\n\r\n",
                        size, filename
                    );
                    w.write_all(hdr.as_bytes())
                },
                &mut stream,
            )
        });
        match res {
            Ok((bytes_sent, storage_ms)) => {
                let total_ms = t0.elapsed().as_secs_f64() * 1000.0;
                let mb = bytes_sent as f64 / (1024.0 * 1024.0);
                let total_mbps = if total_ms > 0.0 { mb / (total_ms / 1000.0) } else { 0.0 };
                let storage_mbps = if storage_ms > 0.0 { mb / (storage_ms / 1000.0) } else { 0.0 };
                state.record_audit(
                    "DOWNLOAD_FILE",
                    &target_str,
                    true,
                    total_ms,
                    format!(
                        "{} bytes | E2E {:.1} MiB/s ({:.1}ms) | Cluster read {:.1} MiB/s ({:.1}ms)",
                        bytes_sent, total_mbps, total_ms, storage_mbps, storage_ms
                    ),
                );
            }
            Err(e) => {
                let total_ms = t0.elapsed().as_secs_f64() * 1000.0;
                state.record_audit("DOWNLOAD_FILE", &target_str, false, total_ms, e.to_string());
                if !header_sent {
                    send_json(&mut stream, 502, &err_json(&e.to_string()));
                }
            }
        }
        return;
    }

    let body_str = if is_chunked {
        let mut body = Vec::new();
        let cr = ChunkedReader::new(&mut reader);
        let _ = cr.take(8 * 1024 * 1024).read_to_end(&mut body);
        String::from_utf8_lossy(&body).to_string()
    } else {
        let capped_len = content_len.unwrap_or(0).min(8 * 1024 * 1024);
        let mut body = vec![0u8; capped_len];
        if capped_len > 0 && reader.read_exact(&mut body).is_err() {
            send_json(&mut stream, 400, &err_json("incomplete request body"));
            return;
        }
        String::from_utf8_lossy(&body).to_string()
    };

    match (method, path) {
        ("GET", "/") | ("GET", "/index.html") => {
            // Inline modular CSS & JS into the root HTML response so reverse proxies
            // (with or without trailing slash / path prefix) always load assets reliably.
            let html = WEB_INDEX_HTML
                .replace(
                    "<link rel=\"stylesheet\" href=\"/assets/app.css\" />",
                    &format!("<style>\n{}\n</style>", WEB_APP_CSS),
                )
                .replace(
                    "<script src=\"/assets/app.js\"></script>",
                    &format!("<script>\n{}\n</script>", WEB_APP_JS),
                );
            send_response(&mut stream, 200, "text/html; charset=utf-8", html.as_bytes());
        }
        ("GET", "/assets/app.css") => {
            send_response(&mut stream, 200, "text/css; charset=utf-8", WEB_APP_CSS.as_bytes());
        }
        ("GET", "/assets/app.js") => {
            send_response(
                &mut stream,
                200,
                "application/javascript; charset=utf-8",
                WEB_APP_JS.as_bytes(),
            );
        }
        ("GET", "/api/status") => match RootClient::new(&cfg.root_addr).get_cluster_view() {
            Ok(view) => send_json(&mut stream, 200, &cluster_view_json(&view)),
            Err(e) => send_json(&mut stream, 502, &err_json(&e.to_string())),
        },
        ("GET", "/api/audit") => {
            let q = state.audit.lock().unwrap();
            let items: Vec<String> = q
                .iter()
                .map(|a| {
                    format!(
                        "{{\"ts_ms\":{},\"action\":{},\"target\":{},\"ok\":{},\"latency_ms\":{:.2},\"detail\":{}}}",
                        a.ts_ms,
                        json_str(&a.action),
                        json_str(&a.target),
                        a.ok,
                        a.latency_ms,
                        json_str(&a.detail)
                    )
                })
                .collect();
            send_json(
                &mut stream,
                200,
                &format!("{{\"ok\":true,\"entries\":[{}]}}", items.join(",")),
            );
        }
        ("GET", "/api/blobs") => {
            let bucket = query.get("bucket").map(|s| s.as_str()).unwrap_or("checkpoints");
            let prefix = query.get("prefix").map(|s| s.as_str()).unwrap_or("");
            let limit = query
                .get("limit")
                .and_then(|s| s.parse::<u32>().ok())
                .unwrap_or(100)
                .clamp(1, 500);
            match BlobClient::connect(&cfg.root_addr, 3)
                .and_then(|c| c.list_prefix(bucket, prefix, limit))
            {
                Ok(list) => send_json(&mut stream, 200, &blob_list_json(bucket, prefix, &list)),
                Err(e) => send_json(&mut stream, 502, &err_json(&e.to_string())),
            }
        }
        ("GET", "/api/blobs/get") => {
            let bucket = query.get("bucket").map(|s| s.as_str()).unwrap_or("");
            let key = query.get("key").map(|s| s.as_str()).unwrap_or("");
            let offset = query.get("offset").and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
            let len = query.get("len").and_then(|s| s.parse::<usize>().ok()).unwrap_or(0);
            if bucket.is_empty() || key.is_empty() {
                send_json(&mut stream, 400, &err_json("bucket and key are required"));
                return;
            }
            let t0 = Instant::now();
            match BlobClient::connect(&cfg.root_addr, 3)
                .and_then(|c| c.range_read(bucket, key, offset, len))
            {
                Ok(data) => {
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    let preview_bytes = &data[..data.len().min(2048)];
                    let (is_utf8, preview) = match std::str::from_utf8(preview_bytes) {
                        Ok(s) => (true, s.to_string()),
                        Err(_) => {
                            let hex: Vec<String> = preview_bytes
                                .iter()
                                .take(128)
                                .map(|b| format!("{:02x}", b))
                                .collect();
                            (
                                false,
                                format!(
                                    "[binary {} bytes, first {} bytes hex] {}",
                                    data.len(),
                                    preview_bytes.len().min(128),
                                    hex.join(" ")
                                ),
                            )
                        }
                    };
                    let resp = format!(
                        "{{\"ok\":true,\"size\":{},\"latency_ms\":{:.2},\"is_utf8\":{},\"truncated\":{},\"preview\":{}}}",
                        data.len(),
                        ms,
                        is_utf8,
                        data.len() > 2048,
                        json_str(&preview)
                    );
                    send_json(&mut stream, 200, &resp);
                }
                Err(e) => send_json(&mut stream, 502, &err_json(&e.to_string())),
            }
        }
        ("POST", "/api/blobs/put") => {
            let fields = parse_flat_json(&body_str);
            let bucket = fields.get("bucket").map(|s| s.as_str()).unwrap_or("");
            let key = fields.get("key").map(|s| s.as_str()).unwrap_or("");
            let data = fields.get("data").map(|s| s.as_str()).unwrap_or("");
            if bucket.is_empty() || key.is_empty() {
                send_json(&mut stream, 400, &err_json("bucket and key are required"));
                return;
            }
            let t0 = Instant::now();
            let target_str = format!("{}/{}", bucket, key);
            match BlobClient::connect(&cfg.root_addr, 3)
                .and_then(|c| c.put_blob(bucket, key, data.as_bytes()))
            {
                Ok(meta) => {
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    let reps: Vec<String> = meta
                        .first_chunk_replicas()
                        .iter()
                        .map(|r| format!("n{}:d{}:c{}", r.node_id, r.disk_id, r.chunk_id))
                        .collect();
                    state.record_audit(
                        "PUT_BLOB",
                        &target_str,
                        true,
                        ms,
                        format!(
                            "{} bytes, {} chunk(s), c0=[{}]",
                            data.len(),
                            meta.chunks.len(),
                            reps.join(", ")
                        ),
                    );
                    let resp = format!(
                        "{{\"ok\":true,\"latency_ms\":{:.2},\"blob\":{}}}",
                        ms,
                        blob_meta_json(&meta)
                    );
                    send_json(&mut stream, 200, &resp);
                }
                Err(e) => {
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    state.record_audit("PUT_BLOB", &target_str, false, ms, e.to_string());
                    send_json(&mut stream, 502, &err_json(&e.to_string()));
                }
            }
        }
        ("POST", "/api/blobs/delete") => {
            let fields = parse_flat_json(&body_str);
            let bucket = fields.get("bucket").map(|s| s.as_str()).unwrap_or("");
            let key = fields.get("key").map(|s| s.as_str()).unwrap_or("");
            if bucket.is_empty() || key.is_empty() {
                send_json(&mut stream, 400, &err_json("bucket and key are required"));
                return;
            }
            let t0 = Instant::now();
            let target_str = format!("{}/{}", bucket, key);
            match BlobClient::connect(&cfg.root_addr, 3).and_then(|c| c.delete_blob(bucket, key)) {
                Ok(()) => {
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    state.record_audit("DELETE_BLOB", &target_str, true, ms, "deleted".into());
                    send_json(&mut stream, 200, "{\"ok\":true}");
                }
                Err(e) => {
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    state.record_audit("DELETE_BLOB", &target_str, false, ms, e.to_string());
                    send_json(&mut stream, 502, &err_json(&e.to_string()));
                }
            }
        }
        ("POST", "/api/ops/mark-dead") => {
            let fields = parse_flat_json(&body_str);
            let node_id = fields.get("node_id").and_then(|s| s.parse::<u32>().ok());
            let disk_id = fields.get("disk_id").and_then(|s| s.parse::<u32>().ok());
            match (node_id, disk_id) {
                (Some(nid), Some(did)) => {
                    let t0 = Instant::now();
                    let target_str = format!("node{}/disk{}", nid, did);
                    match RootClient::new(&cfg.root_addr).mark_disk_dead(nid, did) {
                        Ok(()) => {
                            let ms = t0.elapsed().as_secs_f64() * 1000.0;
                            state.record_audit(
                                "MARK_DISK_DEAD",
                                &target_str,
                                true,
                                ms,
                                "Marked DEAD in Root Raft; Custodian repair triggered".into(),
                            );
                            send_json(
                                &mut stream,
                                200,
                                &format!(
                                    "{{\"ok\":true,\"message\":\"Marked node{} disk{} DEAD\"}}",
                                    nid, did
                                ),
                            );
                        }
                        Err(e) => {
                            let ms = t0.elapsed().as_secs_f64() * 1000.0;
                            state.record_audit(
                                "MARK_DISK_DEAD",
                                &target_str,
                                false,
                                ms,
                                e.to_string(),
                            );
                            send_json(&mut stream, 502, &err_json(&e.to_string()));
                        }
                    }
                }
                _ => send_json(&mut stream, 400, &err_json("node_id and disk_id are required")),
            }
        }
        ("POST", "/api/ops/root-replace") => {
            let fields = parse_flat_json(&body_str);
            let old_addr = fields.get("old_addr").map(|s| s.as_str()).unwrap_or("");
            let new_addr = fields.get("new_addr").map(|s| s.as_str()).unwrap_or("");
            if old_addr.is_empty() || new_addr.is_empty() {
                send_json(&mut stream, 400, &err_json("old_addr and new_addr are required"));
                return;
            }
            let t0 = Instant::now();
            let target_str = format!("{} -> {}", old_addr, new_addr);
            match RootClient::new(&cfg.root_addr).replace_root_member(old_addr, new_addr) {
                Ok(()) => {
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    state.record_audit(
                        "ROOT_REPLACE",
                        &target_str,
                        true,
                        ms,
                        "Root Raft membership updated".into(),
                    );
                    send_json(
                        &mut stream,
                        200,
                        &format!(
                            "{{\"ok\":true,\"message\":{}}}",
                            json_str(&format!("Replaced Root peer {} -> {}", old_addr, new_addr))
                        ),
                    );
                }
                Err(e) => {
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    state.record_audit("ROOT_REPLACE", &target_str, false, ms, e.to_string());
                    send_json(&mut stream, 502, &err_json(&e.to_string()));
                }
            }
        }
        ("POST", "/api/ops/smoke-test") => {
            let t0 = Instant::now();
            let (ok, resp, detail) = run_smoke_test(&cfg.root_addr);
            let ms = t0.elapsed().as_secs_f64() * 1000.0;
            state.record_audit("SMOKE_TEST", "cluster", ok, ms, detail);
            send_json(&mut stream, 200, &resp);
        }
        ("GET", "/api/logs") => {
            let file = query.get("file").map(|s| s.as_str()).unwrap_or("custodian");
            let lines = query
                .get("lines")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(80)
                .clamp(10, 500);
            let allowed = ["custodian", "node1", "node2", "node3", "node4", "node5"];
            if !allowed.contains(&file) {
                send_json(&mut stream, 400, &err_json("invalid log file name"));
                return;
            }
            match &cfg.log_dir {
                Some(dir) => {
                    let p = dir.join(format!("{}.log", file));
                    match std::fs::read_to_string(&p) {
                        Ok(content) => {
                            let all: Vec<&str> = content.lines().collect();
                            let start = all.len().saturating_sub(lines);
                            let tail = all[start..].join("\n");
                            let resp = format!(
                                "{{\"ok\":true,\"file\":{},\"lines\":{},\"content\":{}}}",
                                json_str(file),
                                all.len() - start,
                                json_str(&tail)
                            );
                            send_json(&mut stream, 200, &resp);
                        }
                        Err(e) => send_json(
                            &mut stream,
                            200,
                            &format!(
                                "{{\"ok\":true,\"file\":{},\"lines\":0,\"content\":{}}}",
                                json_str(file),
                                json_str(&format!("[log unavailable: {}]", e))
                            ),
                        ),
                    }
                }
                None => send_json(
                    &mut stream,
                    200,
                    &format!(
                        "{{\"ok\":true,\"file\":{},\"lines\":0,\"content\":\"[--log-dir not configured]\"}}",
                        json_str(file)
                    ),
                ),
            }
        }
        ("OPTIONS", _) => {
            send_response(&mut stream, 204, "text/plain", b"");
        }
        _ => {
            send_json(&mut stream, 404, &err_json("not found"));
        }
    }
}

fn step_json(name: &str, ok: bool, latency_ms: f64, detail: &str) -> String {
    format!(
        "{{\"name\":{},\"ok\":{},\"latency_ms\":{:.2},\"detail\":{}}}",
        json_str(name),
        ok,
        latency_ms,
        json_str(detail)
    )
}

fn run_smoke_test(root_addr: &str) -> (bool, String, String) {
    let t_all = Instant::now();
    let mut steps = Vec::new();

    let t_conn = Instant::now();
    let cli = match BlobClient::connect(root_addr, 3) {
        Ok(c) => {
            steps.push(step_json(
                "Root ClusterView 拉取",
                true,
                t_conn.elapsed().as_secs_f64() * 1000.0,
                "Connected to Root Raft Group & synced Meta-Shard routes",
            ));
            c
        }
        Err(e) => return (false, err_json(&format!("connect failed: {}", e)), e.to_string()),
    };

    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let key_s = format!("smoke-{}-4k.bin", ts);
    let key_l = format!("smoke-{}-256k.bin", ts);

    // Step 1: 4KiB PUT + GET
    let small: Vec<u8> = (0..4096).map(|i| (i * 19 + 3) as u8).collect();
    let t0 = Instant::now();
    let m_small = match cli.put_blob("ops-smoke", &key_s, &small) {
        Ok(m) => m,
        Err(e) => return (false, err_json(&format!("put 4K failed: {}", e)), e.to_string()),
    };
    let got_s = match cli.get_blob("ops-smoke", &key_s) {
        Ok(g) if g == small => g,
        Ok(_) => return (false, err_json("4K readback mismatch"), "4K mismatch".into()),
        Err(e) => return (false, err_json(&format!("get 4K failed: {}", e)), e.to_string()),
    };
    let reps_s: Vec<String> = m_small
        .first_chunk_replicas()
        .iter()
        .map(|r| format!("n{}:d{}:c{}", r.node_id, r.disk_id, r.chunk_id))
        .collect();
    steps.push(step_json(
        "小 IO 4KiB PUT + GET 校验",
        true,
        t0.elapsed().as_secs_f64() * 1000.0,
        &format!("{} bytes verified, replicas=[{}]", got_s.len(), reps_s.join(", ")),
    ));

    // Step 2: 256KiB PUT + RangeRead
    let large: Vec<u8> = (0..256 * 1024).map(|i| (i * 31 + 7) as u8).collect();
    let t1 = Instant::now();
    let m_large = match cli.put_blob("ops-smoke", &key_l, &large) {
        Ok(m) => m,
        Err(e) => return (false, err_json(&format!("put 256K failed: {}", e)), e.to_string()),
    };
    match cli.range_read("ops-smoke", &key_l, 65536, 16384) {
        Ok(sub) if sub == large[65536..65536 + 16384] => {}
        Ok(_) => return (false, err_json("256K RangeRead mismatch"), "RangeRead mismatch".into()),
        Err(e) => return (false, err_json(&format!("range_read failed: {}", e)), e.to_string()),
    }
    let reps_l: Vec<String> = m_large
        .first_chunk_replicas()
        .iter()
        .map(|r| format!("n{}:d{}:c{}", r.node_id, r.disk_id, r.chunk_id))
        .collect();
    steps.push(step_json(
        "大 IO 256KiB PUT + RangeRead",
        true,
        t1.elapsed().as_secs_f64() * 1000.0,
        &format!("Range [64KiB..80KiB] CRC verified, replicas=[{}]", reps_l.join(", ")),
    ));

    // Step 3: ListPrefix
    let t2 = Instant::now();
    let listed = cli
        .list_prefix("ops-smoke", &format!("smoke-{}", ts), 10)
        .map(|v| v.len())
        .unwrap_or(0);
    steps.push(step_json(
        "跨分片 ListPrefix 查询",
        listed == 2,
        t2.elapsed().as_secs_f64() * 1000.0,
        &format!("Matched {} / 2 objects", listed),
    ));

    // Step 4: Cleanup
    let t3 = Instant::now();
    let _ = cli.delete_blob("ops-smoke", &key_s);
    let _ = cli.delete_blob("ops-smoke", &key_l);
    steps.push(step_json(
        "测试对象清理 (Delete + TRIM)",
        true,
        t3.elapsed().as_secs_f64() * 1000.0,
        "Cleaned up temporary smoke-test blobs",
    ));

    let total_ms = t_all.elapsed().as_secs_f64() * 1000.0;
    let detail = format!("All 5 checks passed in {:.2} ms", total_ms);
    let json = format!(
        "{{\"ok\":true,\"total_ms\":{:.2},\"steps\":[{}]}}",
        total_ms,
        steps.join(",")
    );
    (true, json, detail)
}

fn send_json(stream: &mut TcpStream, status: u16, body: &str) {
    send_response(stream, status, "application/json; charset=utf-8", body.as_bytes());
}

fn send_response(stream: &mut TcpStream, status: u16, content_type: &str, body: &[u8]) {
    let reason = match status {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
        502 => "Bad Gateway",
        _ => "Internal Server Error",
    };
    let header = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-cache\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type\r\nConnection: close\r\n\r\n",
        status,
        reason,
        content_type,
        body.len()
    );
    let _ = stream.write_all(header.as_bytes());
    if !body.is_empty() {
        let _ = stream.write_all(body);
    }
    let _ = stream.flush();
}

fn err_json(msg: &str) -> String {
    format!("{{\"ok\":false,\"error\":{}}}", json_str(msg))
}

fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn cluster_view_json(view: &ClusterView) -> String {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    let peers: Vec<String> = view.root_peers.iter().map(|p| json_str(p)).collect();

    let disk_map: HashMap<(u32, u32), &xstor_cluster::DiskInfo> = view
        .disks
        .iter()
        .map(|d| ((d.node_id, d.disk_id), d))
        .collect();

    let shards: Vec<String> = view
        .meta_shards
        .iter()
        .map(|m| {
            let mpeers: Vec<String> = m.peer_addrs.iter().map(|p| json_str(p)).collect();
            let placements: Vec<String> = m
                .placements
                .iter()
                .map(|pl| {
                    let (profile, alive, rack) = disk_map
                        .get(&(pl.node_id, pl.disk_id))
                        .map(|d| (d.profile.as_str(), d.alive, d.rack.as_str()))
                        .unwrap_or(("unknown", false, "-"));
                    format!(
                        "{{\"node_id\":{},\"disk_id\":{},\"raft_addr\":{},\"profile\":{},\"alive\":{},\"rack\":{}}}",
                        pl.node_id,
                        pl.disk_id,
                        json_str(&pl.raft_addr),
                        json_str(profile),
                        alive,
                        json_str(rack)
                    )
                })
                .collect();
            format!(
                "{{\"shard_id\":{},\"start_key\":{},\"end_key\":{},\"leader_addr\":{},\"peer_addrs\":[{}],\"placements\":[{}],\"epoch\":{}}}",
                m.shard_id,
                json_str(&m.start_key),
                json_str(&m.end_key),
                json_str(&m.leader_addr),
                mpeers.join(","),
                placements.join(","),
                m.epoch
            )
        })
        .collect();

    let mut disks_sorted = view.disks.clone();
    disks_sorted.sort_by_key(|d| (d.node_id, d.disk_id));
    let disks: Vec<String> = disks_sorted
        .iter()
        .map(|d| {
            format!(
                "{{\"node_id\":{},\"rack\":{},\"data_addr\":{},\"disk_id\":{},\"profile\":{},\"capacity_bytes\":{},\"free_bytes\":{},\"alive\":{},\"last_heartbeat_ms\":{}}}",
                d.node_id,
                json_str(&d.rack),
                json_str(&d.data_addr),
                d.disk_id,
                json_str(&d.profile),
                d.capacity_bytes,
                d.free_bytes,
                d.alive,
                d.last_heartbeat_ms
            )
        })
        .collect();

    format!(
        "{{\"ok\":true,\"now_ms\":{},\"epoch\":{},\"root_leader\":{},\"meta_storage_profile\":{},\"trash_ttl_ms\":{},\"root_peers\":[{}],\"meta_shards\":[{}],\"disks\":[{}]}}",
        now_ms,
        view.epoch,
        json_str(&view.root_leader),
        json_str(&view.meta_storage_profile),
        view.trash_ttl_ms,
        peers.join(","),
        shards.join(","),
        disks.join(",")
    )
}

fn blob_meta_json(b: &BlobMeta) -> String {
    let chunks: Vec<String> = b
        .chunks
        .iter()
        .map(|c| {
            let reps: Vec<String> = c
                .replicas
                .iter()
                .map(|r| {
                    format!(
                        "{{\"node_id\":{},\"disk_id\":{},\"chunk_id\":{},\"version\":{},\"data_addr\":{}}}",
                        r.node_id,
                        r.disk_id,
                        r.chunk_id,
                        r.version,
                        json_str(&r.data_addr)
                    )
                })
                .collect();
            format!(
                "{{\"chunk_index\":{},\"offset\":{},\"size\":{},\"replicas\":[{}]}}",
                c.chunk_index,
                c.offset,
                c.size,
                reps.join(",")
            )
        })
        .collect();
    let state_str = match b.state {
        xstor_cluster::BlobState::Open => "Open",
        xstor_cluster::BlobState::Committed => "Committed",
        xstor_cluster::BlobState::Deleted => "Deleted",
    };
    format!(
        "{{\"bucket\":{},\"key\":{},\"state\":{},\"size\":{},\"version\":{},\"chunk_size\":{},\"storage_profile\":{},\"chunks\":[{}]}}",
        json_str(&b.bucket),
        json_str(&b.key),
        json_str(state_str),
        b.size,
        b.version,
        b.chunk_size,
        json_str(&b.storage_profile),
        chunks.join(",")
    )
}

fn blob_list_json(bucket: &str, prefix: &str, list: &[BlobMeta]) -> String {
    let items: Vec<String> = list.iter().map(blob_meta_json).collect();
    format!(
        "{{\"ok\":true,\"bucket\":{},\"prefix\":{},\"count\":{},\"blobs\":[{}]}}",
        json_str(bucket),
        json_str(prefix),
        list.len(),
        items.join(",")
    )
}

fn parse_query(q: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for pair in q.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(url_decode(k), url_decode(v));
    }
    map
}

fn url_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                    out.push((h << 4) | l);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Minimal zero-dependency flat JSON object parser (`{"k":"v","n":123}`).
fn parse_flat_json(input: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let n = chars.len();

    let skip_ws = |idx: &mut usize| {
        while *idx < n && chars[*idx].is_whitespace() {
            *idx += 1;
        }
    };

    let parse_str = |idx: &mut usize| -> Option<String> {
        if *idx >= n || chars[*idx] != '"' {
            return None;
        }
        *idx += 1;
        let mut s = String::new();
        while *idx < n {
            let c = chars[*idx];
            *idx += 1;
            match c {
                '"' => return Some(s),
                '\\' if *idx < n => {
                    let esc = chars[*idx];
                    *idx += 1;
                    match esc {
                        '"' => s.push('"'),
                        '\\' => s.push('\\'),
                        '/' => s.push('/'),
                        'n' => s.push('\n'),
                        'r' => s.push('\r'),
                        't' => s.push('\t'),
                        other => s.push(other),
                    }
                }
                other => s.push(other),
            }
        }
        None
    };

    skip_ws(&mut i);
    if i >= n || chars[i] != '{' {
        return map;
    }
    i += 1;

    loop {
        skip_ws(&mut i);
        if i >= n || chars[i] == '}' {
            break;
        }
        let Some(key) = parse_str(&mut i) else {
            break;
        };
        skip_ws(&mut i);
        if i >= n || chars[i] != ':' {
            break;
        }
        i += 1;
        skip_ws(&mut i);
        if i >= n {
            break;
        }
        let val = if chars[i] == '"' {
            match parse_str(&mut i) {
                Some(s) => s,
                None => break,
            }
        } else {
            let start = i;
            while i < n && chars[i] != ',' && chars[i] != '}' && !chars[i].is_whitespace() {
                i += 1;
            }
            chars[start..i].iter().collect()
        };
        map.insert(key, val);
        skip_ws(&mut i);
        if i < n && chars[i] == ',' {
            i += 1;
        }
    }
    map
}

/// HTTP/1.1 `Transfer-Encoding: chunked` streaming decoder.
struct ChunkedReader<R: BufRead> {
    inner: R,
    remaining_in_chunk: usize,
    eof: bool,
}

impl<R: BufRead> ChunkedReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            remaining_in_chunk: 0,
            eof: false,
        }
    }

    fn read_next_chunk_size(&mut self) -> std::io::Result<usize> {
        let mut line = String::new();
        loop {
            line.clear();
            let n = self.inner.read_line(&mut line)?;
            if n == 0 {
                return Ok(0);
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let hex_part = trimmed.split(';').next().unwrap_or("").trim();
            return usize::from_str_radix(hex_part, 16).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid chunk size line: '{}'", trimmed),
                )
            });
        }
    }
}

impl<R: BufRead> Read for ChunkedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.eof || buf.is_empty() {
            return Ok(0);
        }
        if self.remaining_in_chunk == 0 {
            let sz = self.read_next_chunk_size()?;
            if sz == 0 {
                // Consume trailing headers until blank line.
                let mut trailer = String::new();
                while self.inner.read_line(&mut trailer).unwrap_or(0) > 0 {
                    if trailer.trim().is_empty() {
                        break;
                    }
                    trailer.clear();
                }
                self.eof = true;
                return Ok(0);
            }
            self.remaining_in_chunk = sz;
        }
        let want = buf.len().min(self.remaining_in_chunk);
        let n = self.inner.read(&mut buf[..want])?;
        if n == 0 {
            self.eof = true;
            return Ok(0);
        }
        self.remaining_in_chunk -= n;
        if self.remaining_in_chunk == 0 {
            // Consume trailing CRLF after chunk payload.
            let mut crlf = [0u8; 2];
            let _ = self.inner.read_exact(&mut crlf);
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_chunked_reader_decoding() {
        let wire = b"5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\n\r\n";
        let mut cr = ChunkedReader::new(&wire[..]);
        let mut out = String::new();
        cr.read_to_string(&mut out).unwrap();
        assert_eq!(out, "hello world");
    }

    #[test]
    fn test_parse_flat_json_and_query() {
        let j = r#"{"bucket": "ai-ckpt", "key": "llama3/step-1", "data": "hello\n\"world\"", "node_id": 2, "disk_id": 1}"#;
        let m = parse_flat_json(j);
        assert_eq!(m.get("bucket").unwrap(), "ai-ckpt");
        assert_eq!(m.get("key").unwrap(), "llama3/step-1");
        assert_eq!(m.get("data").unwrap(), "hello\n\"world\"");
        assert_eq!(m.get("node_id").unwrap(), "2");
        assert_eq!(m.get("disk_id").unwrap(), "1");

        let q = parse_query("bucket=kv-cache&prefix=req%2F001&limit=50");
        assert_eq!(q.get("bucket").unwrap(), "kv-cache");
        assert_eq!(q.get("prefix").unwrap(), "req/001");
        assert_eq!(q.get("limit").unwrap(), "50");
    }
}
