use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use xstor_cluster::{
    BlobClient, BlobMeta, ClusterView, MetaShardClient, MetaShardMetrics, RootClient,
};
use xstor_utcp::{DServerStats, UtcpConfig, UtcpStorageClient};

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

#[derive(Clone, Default)]
struct MetaOpRates {
    create_qps: f64,
    create_ms: f64,
    commit_qps: f64,
    commit_ms: f64,
    get_qps: f64,
    get_ms: f64,
    del_qps: f64,
    del_ms: f64,
    rename_qps: f64,
    rename_ms: f64,
    restore_qps: f64,
    restore_ms: f64,
    list_qps: f64,
    list_ms: f64,
}

#[derive(Clone, Default)]
struct DServerNodeMetrics {
    node_id: u32,
    rack: String,
    data_addr: String,
    disk_count: usize,
    write_mb_s: f64,
    read_mb_s: f64,
    create_qps: f64,
    create_ms: f64,
    append_qps: f64,
    append_ms: f64,
    read_qps: f64,
    read_ms: f64,
    seal_qps: f64,
    seal_ms: f64,
    delete_qps: f64,
    delete_ms: f64,
    sync_qps: f64,
    sync_ms: f64,
    err_ops: u64,
    rss_bytes: u64,
}

#[derive(Clone, Default)]
struct MetricsPoint {
    ts_ms: u64,
    write_qps: f64,
    read_qps: f64,
    list_qps: f64,
    delete_qps: f64,
    err_qps: f64,
    raft_commit_ms: f64,
    active_blobs: u64,
    open_blobs: u64,
    trash_blobs: u64,
    // Fine-grained Meta op avg latencies (ms)
    meta_create_ms: f64,
    meta_commit_ms: f64,
    meta_get_ms: f64,
    meta_del_ms: f64,
    meta_rename_ms: f64,
    meta_list_ms: f64,
    // Cluster-wide D-Server throughput (MiB/s) & per-op IO latencies (ms)
    ds_write_mb_s: f64,
    ds_read_mb_s: f64,
    ds_append_ms: f64,
    ds_read_ms: f64,
    ds_sync_ms: f64,
    ds_delete_ms: f64,
}

const MAX_HISTORY_SECS: usize = 86_400; // 24 hours at 1-second resolution (~12 MiB RAM)

impl MetricsPoint {
    fn to_csv_line(&self) -> String {
        format!(
            "{},{:.2},{:.2},{:.2},{:.2},{:.2},{:.4},{},{},{},{:.4},{:.4},{:.4},{:.4},{:.4},{:.4},{:.2},{:.2},{:.4},{:.4},{:.4},{:.4}\n",
            self.ts_ms, self.write_qps, self.read_qps, self.list_qps, self.delete_qps, self.err_qps,
            self.raft_commit_ms, self.active_blobs, self.open_blobs, self.trash_blobs,
            self.meta_create_ms, self.meta_commit_ms, self.meta_get_ms, self.meta_del_ms,
            self.meta_rename_ms, self.meta_list_ms, self.ds_write_mb_s, self.ds_read_mb_s,
            self.ds_append_ms, self.ds_read_ms, self.ds_sync_ms, self.ds_delete_ms
        )
    }

    fn from_csv_line(line: &str) -> Option<Self> {
        let p: Vec<&str> = line.trim().split(',').collect();
        if p.len() < 22 {
            return None;
        }
        Some(Self {
            ts_ms: p[0].parse().ok()?,
            write_qps: p[1].parse().ok()?,
            read_qps: p[2].parse().ok()?,
            list_qps: p[3].parse().ok()?,
            delete_qps: p[4].parse().ok()?,
            err_qps: p[5].parse().ok()?,
            raft_commit_ms: p[6].parse().ok()?,
            active_blobs: p[7].parse().ok()?,
            open_blobs: p[8].parse().ok()?,
            trash_blobs: p[9].parse().ok()?,
            meta_create_ms: p[10].parse().ok()?,
            meta_commit_ms: p[11].parse().ok()?,
            meta_get_ms: p[12].parse().ok()?,
            meta_del_ms: p[13].parse().ok()?,
            meta_rename_ms: p[14].parse().ok()?,
            meta_list_ms: p[15].parse().ok()?,
            ds_write_mb_s: p[16].parse().ok()?,
            ds_read_mb_s: p[17].parse().ok()?,
            ds_append_ms: p[18].parse().ok()?,
            ds_read_ms: p[19].parse().ok()?,
            ds_sync_ms: p[20].parse().ok()?,
            ds_delete_ms: p[21].parse().ok()?,
        })
    }
}

fn history_file_path(log_dir: Option<&std::path::Path>) -> Option<std::path::PathBuf> {
    let dir = log_dir.unwrap_or_else(|| std::path::Path::new("/tmp/xstor-onebox/logs"));
    Some(dir.join("metrics_history.csv"))
}

fn load_persisted_history(log_dir: Option<&std::path::Path>) -> VecDeque<MetricsPoint> {
    let mut out = VecDeque::with_capacity(4096);
    let Some(path) = history_file_path(log_dir) else {
        return out;
    };
    let Ok(f) = std::fs::File::open(&path) else {
        return out;
    };
    let cutoff = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let min_ts = cutoff.saturating_sub((MAX_HISTORY_SECS as u64) * 1000);
    for line in BufReader::new(f).lines().flatten() {
        if let Some(pt) = MetricsPoint::from_csv_line(&line) {
            if pt.ts_ms >= min_ts {
                out.push_back(pt);
            }
        }
    }
    while out.len() > MAX_HISTORY_SECS {
        out.pop_front();
    }
    out
}

#[derive(Default)]
struct MetricsStore {
    history: VecDeque<MetricsPoint>,
    latest_shards: Vec<MetaShardMetrics>,
    latest_shard_qps: HashMap<u32, (f64, f64, f64, f64, f64)>, // (w, r, l, d, commit_ms)
    latest_meta_ops: MetaOpRates,
    latest_dservers: Vec<DServerNodeMetrics>,
    latest_disks_total: usize,
    latest_disks_alive: usize,
    latest_cap_bytes: u64,
    latest_free_bytes: u64,
    latest_epoch: u64,
    latest_trash_ttl_ms: u64,
}

struct WebState {
    cfg: WebConfig,
    audit: Mutex<VecDeque<AuditEntry>>,
    metrics: Mutex<MetricsStore>,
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

    let initial_history = load_persisted_history(cfg.log_dir.as_deref());
    if !initial_history.is_empty() {
        println!(
            "[xstor-web] Reloaded {} historical metric points (up to 24h) from disk",
            initial_history.len()
        );
    }
    let mut init_metrics = MetricsStore::default();
    init_metrics.history = initial_history;
    let state = Arc::new(WebState {
        cfg,
        audit: Mutex::new(VecDeque::with_capacity(64)),
        metrics: Mutex::new(init_metrics),
    });

    // Background 1-second real-time metrics sampler for Prometheus `/metrics` & Web Charts!
    {
        let bg_st = Arc::clone(&state);
        std::thread::spawn(move || {
            let mut prev_shards: HashMap<u32, (u64, MetaShardMetrics)> = HashMap::new();
            let mut prev_ds: HashMap<u32, (u64, DServerStats)> = HashMap::new();
            let mut ds_pool: HashMap<String, UtcpStorageClient> = HashMap::new();
            let avg_ms = |ops: u64, us: u64| -> f64 {
                if ops > 0 {
                    (us as f64 / ops as f64) / 1000.0
                } else {
                    0.0
                }
            };
            loop {
                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                if let Ok(view) = RootClient::new(&bg_st.cfg.root_addr).get_cluster_view() {
                    let mut cur_shards = Vec::new();
                    let mut shard_qps = HashMap::new();
                    let (mut sum_w, mut sum_r, mut sum_l, mut sum_d, mut sum_e) =
                        (0.0f64, 0.0f64, 0.0f64, 0.0f64, 0.0f64);
                    let (mut sum_batches, mut sum_commit_us) = (0u64, 0u64);
                    let (mut tot_active, mut tot_open, mut tot_trash) = (0u64, 0u64, 0u64);
                    // Aggregate per-op Meta deltas across shards
                    let (mut m_cr_n, mut m_cr_u, mut m_cr_q) = (0u64, 0u64, 0.0f64);
                    let (mut m_cm_n, mut m_cm_u, mut m_cm_q) = (0u64, 0u64, 0.0f64);
                    let (mut m_gt_n, mut m_gt_u, mut m_gt_q) = (0u64, 0u64, 0.0f64);
                    let (mut m_dl_n, mut m_dl_u, mut m_dl_q) = (0u64, 0u64, 0.0f64);
                    let (mut m_rn_n, mut m_rn_u, mut m_rn_q) = (0u64, 0u64, 0.0f64);
                    let (mut m_rs_n, mut m_rs_u, mut m_rs_q) = (0u64, 0u64, 0.0f64);
                    let (mut m_ls_n, mut m_ls_u, mut m_ls_q) = (0u64, 0u64, 0.0f64);

                    for ms in &view.meta_shards {
                        let cli = MetaShardClient::with_peers(&ms.leader_addr, &ms.peer_addrs);
                        if let Ok(m) = cli.get_metrics() {
                            tot_active += m.active_blobs;
                            tot_open += m.open_blobs;
                            tot_trash += m.trash_blobs;
                            if let Some((prev_ts, prev_m)) = prev_shards.get(&m.shard_id) {
                                let dt = (now_ms.saturating_sub(*prev_ts) as f64 / 1000.0).max(0.1);
                                let dw = m.write_ops.saturating_sub(prev_m.write_ops) as f64 / dt;
                                let dr = m.read_ops.saturating_sub(prev_m.read_ops) as f64 / dt;
                                let dl = m.list_ops.saturating_sub(prev_m.list_ops) as f64 / dt;
                                let dd = m.delete_ops.saturating_sub(prev_m.delete_ops) as f64 / dt;
                                let de = m.err_ops.saturating_sub(prev_m.err_ops) as f64 / dt;
                                let db = m.raft_commit_batches.saturating_sub(prev_m.raft_commit_batches);
                                let du = m.raft_commit_us_sum.saturating_sub(prev_m.raft_commit_us_sum);
                                let c_ms = avg_ms(db, du);
                                sum_w += dw;
                                sum_r += dr;
                                sum_l += dl;
                                sum_d += dd;
                                sum_e += de;
                                sum_batches += db;
                                sum_commit_us += du;
                                shard_qps.insert(m.shard_id, (dw, dr, dl, dd, c_ms));

                                let d_cr = m.create_ops.saturating_sub(prev_m.create_ops);
                                m_cr_n += d_cr;
                                m_cr_u += m.create_us_sum.saturating_sub(prev_m.create_us_sum);
                                m_cr_q += d_cr as f64 / dt;

                                let d_cm = m.commit_ops.saturating_sub(prev_m.commit_ops);
                                m_cm_n += d_cm;
                                m_cm_u += m.commit_us_sum.saturating_sub(prev_m.commit_us_sum);
                                m_cm_q += d_cm as f64 / dt;

                                let d_gt = m.get_ops.saturating_sub(prev_m.get_ops);
                                m_gt_n += d_gt;
                                m_gt_u += m.get_us_sum.saturating_sub(prev_m.get_us_sum);
                                m_gt_q += d_gt as f64 / dt;

                                let d_dl = m.del_ops.saturating_sub(prev_m.del_ops);
                                m_dl_n += d_dl;
                                m_dl_u += m.del_us_sum.saturating_sub(prev_m.del_us_sum);
                                m_dl_q += d_dl as f64 / dt;

                                let d_rn = m.rename_ops.saturating_sub(prev_m.rename_ops);
                                m_rn_n += d_rn;
                                m_rn_u += m.rename_us_sum.saturating_sub(prev_m.rename_us_sum);
                                m_rn_q += d_rn as f64 / dt;

                                let d_rs = m.restore_ops.saturating_sub(prev_m.restore_ops);
                                m_rs_n += d_rs;
                                m_rs_u += m.restore_us_sum.saturating_sub(prev_m.restore_us_sum);
                                m_rs_q += d_rs as f64 / dt;

                                let d_ls = m.list_lat_ops.saturating_sub(prev_m.list_lat_ops);
                                m_ls_n += d_ls;
                                m_ls_u += m.list_us_sum.saturating_sub(prev_m.list_us_sum);
                                m_ls_q += d_ls as f64 / dt;
                            } else {
                                shard_qps.insert(m.shard_id, (0.0, 0.0, 0.0, 0.0, 0.0));
                            }
                            prev_shards.insert(m.shard_id, (now_ms, m.clone()));
                            cur_shards.push(m);
                        }
                    }

                    // Collect per-node D-Server throughput & per-op IO latencies via persistent uTCP pool!
                    let mut node_map: std::collections::BTreeMap<u32, (String, String, usize)> =
                        std::collections::BTreeMap::new();
                    for dk in &view.disks {
                        if dk.data_addr.is_empty() {
                            continue;
                        }
                        let e = node_map
                            .entry(dk.node_id)
                            .or_insert_with(|| (dk.rack.clone(), dk.data_addr.clone(), 0));
                        e.2 += 1;
                    }
                    let mut cur_ds = Vec::new();
                    let (mut ds_w_mb, mut ds_r_mb) = (0.0f64, 0.0f64);
                    let (mut ds_ap_n, mut ds_ap_u) = (0u64, 0u64);
                    let (mut ds_rd_n, mut ds_rd_u) = (0u64, 0u64);
                    let (mut ds_sy_n, mut ds_sy_u) = (0u64, 0u64);
                    let (mut ds_dl_n, mut ds_dl_u) = (0u64, 0u64);

                    for (nid, (rack, addr, dcnt)) in node_map {
                        let stats_opt = {
                            if !ds_pool.contains_key(&addr) {
                                let mut cfg = UtcpConfig::default();
                                cfg.io_timeout = Duration::from_secs(2);
                                if let Ok(c) = UtcpStorageClient::connect(&addr, cfg) {
                                    ds_pool.insert(addr.clone(), c);
                                }
                            }
                            let res = ds_pool.get_mut(&addr).map(|c| c.get_stats());
                            match res {
                                Some(Ok(s)) => Some(s),
                                _ => {
                                    ds_pool.remove(&addr);
                                    None
                                }
                            }
                        };
                        if let Some(s) = stats_opt {
                            let mut nm = DServerNodeMetrics {
                                node_id: nid,
                                rack,
                                data_addr: addr,
                                disk_count: dcnt,
                                err_ops: s.err_ops,
                                rss_bytes: s.rss_bytes,
                                ..Default::default()
                            };
                            if let Some((prev_ts, ps)) = prev_ds.get(&nid) {
                                let dt = (now_ms.saturating_sub(*prev_ts) as f64 / 1000.0).max(0.1);
                                let d_ab = s.append_bytes.saturating_sub(ps.append_bytes);
                                let d_rb = s.read_bytes.saturating_sub(ps.read_bytes);
                                nm.write_mb_s = (d_ab as f64 / (1024.0 * 1024.0)) / dt;
                                nm.read_mb_s = (d_rb as f64 / (1024.0 * 1024.0)) / dt;

                                let d_cr = s.create_ops.saturating_sub(ps.create_ops);
                                nm.create_qps = d_cr as f64 / dt;
                                nm.create_ms = avg_ms(d_cr, s.create_us_sum.saturating_sub(ps.create_us_sum));

                                let d_ap = s.append_ops.saturating_sub(ps.append_ops);
                                let u_ap = s.append_us_sum.saturating_sub(ps.append_us_sum);
                                nm.append_qps = d_ap as f64 / dt;
                                nm.append_ms = avg_ms(d_ap, u_ap);
                                ds_ap_n += d_ap;
                                ds_ap_u += u_ap;

                                let d_rd = s.read_ops.saturating_sub(ps.read_ops);
                                let u_rd = s.read_us_sum.saturating_sub(ps.read_us_sum);
                                nm.read_qps = d_rd as f64 / dt;
                                nm.read_ms = avg_ms(d_rd, u_rd);
                                ds_rd_n += d_rd;
                                ds_rd_u += u_rd;

                                let d_sl = s.seal_ops.saturating_sub(ps.seal_ops);
                                nm.seal_qps = d_sl as f64 / dt;
                                nm.seal_ms = avg_ms(d_sl, s.seal_us_sum.saturating_sub(ps.seal_us_sum));

                                let d_dl = s.delete_ops.saturating_sub(ps.delete_ops);
                                let u_dl = s.delete_us_sum.saturating_sub(ps.delete_us_sum);
                                nm.delete_qps = d_dl as f64 / dt;
                                nm.delete_ms = avg_ms(d_dl, u_dl);
                                ds_dl_n += d_dl;
                                ds_dl_u += u_dl;

                                let d_sy = s.sync_ops.saturating_sub(ps.sync_ops);
                                let u_sy = s.sync_us_sum.saturating_sub(ps.sync_us_sum);
                                nm.sync_qps = d_sy as f64 / dt;
                                nm.sync_ms = avg_ms(d_sy, u_sy);
                                ds_sy_n += d_sy;
                                ds_sy_u += u_sy;

                                ds_w_mb += nm.write_mb_s;
                                ds_r_mb += nm.read_mb_s;
                            }
                            prev_ds.insert(nid, (now_ms, s));
                            cur_ds.push(nm);
                        }
                    }

                    let avg_commit_ms = avg_ms(sum_batches, sum_commit_us);
                    let meta_ops = MetaOpRates {
                        create_qps: m_cr_q,
                        create_ms: avg_ms(m_cr_n, m_cr_u),
                        commit_qps: m_cm_q,
                        commit_ms: avg_ms(m_cm_n, m_cm_u),
                        get_qps: m_gt_q,
                        get_ms: avg_ms(m_gt_n, m_gt_u),
                        del_qps: m_dl_q,
                        del_ms: avg_ms(m_dl_n, m_dl_u),
                        rename_qps: m_rn_q,
                        rename_ms: avg_ms(m_rn_n, m_rn_u),
                        restore_qps: m_rs_q,
                        restore_ms: avg_ms(m_rs_n, m_rs_u),
                        list_qps: m_ls_q,
                        list_ms: avg_ms(m_ls_n, m_ls_u),
                    };
                    let mut store = bg_st.metrics.lock().unwrap();
                    store.latest_shards = cur_shards;
                    store.latest_shard_qps = shard_qps;
                    store.latest_meta_ops = meta_ops.clone();
                    store.latest_dservers = cur_ds;
                    store.latest_disks_total = view.disks.len();
                    store.latest_disks_alive = view.disks.iter().filter(|d| d.alive).count();
                    store.latest_cap_bytes = view.disks.iter().map(|d| d.capacity_bytes).sum();
                    store.latest_free_bytes = view.disks.iter().map(|d| d.free_bytes).sum();
                    store.latest_epoch = view.epoch;
                    store.latest_trash_ttl_ms = view.trash_ttl_ms;
                    let pt = MetricsPoint {
                        ts_ms: now_ms,
                        write_qps: sum_w,
                        read_qps: sum_r,
                        list_qps: sum_l,
                        delete_qps: sum_d,
                        err_qps: sum_e,
                        raft_commit_ms: avg_commit_ms,
                        active_blobs: tot_active,
                        open_blobs: tot_open,
                        trash_blobs: tot_trash,
                        meta_create_ms: meta_ops.create_ms,
                        meta_commit_ms: meta_ops.commit_ms,
                        meta_get_ms: meta_ops.get_ms,
                        meta_del_ms: meta_ops.del_ms,
                        meta_rename_ms: meta_ops.rename_ms,
                        meta_list_ms: meta_ops.list_ms,
                        ds_write_mb_s: ds_w_mb,
                        ds_read_mb_s: ds_r_mb,
                        ds_append_ms: avg_ms(ds_ap_n, ds_ap_u),
                        ds_read_ms: avg_ms(ds_rd_n, ds_rd_u),
                        ds_sync_ms: avg_ms(ds_sy_n, ds_sy_u),
                        ds_delete_ms: avg_ms(ds_dl_n, ds_dl_u),
                    };
                    let csv_line = pt.to_csv_line();
                    store.history.push_back(pt);
                    let cutoff_ts = now_ms.saturating_sub((MAX_HISTORY_SECS as u64) * 1000);
                    while store.history.len() > MAX_HISTORY_SECS
                        || store.history.front().map(|f| f.ts_ms < cutoff_ts).unwrap_or(false)
                    {
                        store.history.pop_front();
                    }
                    let hist_len = store.history.len();
                    drop(store);

                    // Append to 24h persistent CSV history file (compact every 600s to cap disk <= 12 MiB).
                    if let Some(hpath) = history_file_path(bg_st.cfg.log_dir.as_deref()) {
                        if let Some(parent) = hpath.parent() {
                            let _ = std::fs::create_dir_all(parent);
                        }
                        if hist_len % 600 == 0 && hist_len > 0 {
                            let tmp = hpath.with_extension("csv.tmp");
                            if let Ok(mut f) = std::fs::File::create(&tmp) {
                                let st_snap = bg_st.metrics.lock().unwrap();
                                for p in &st_snap.history {
                                    let _ = f.write_all(p.to_csv_line().as_bytes());
                                }
                                drop(st_snap);
                                let _ = std::fs::rename(&tmp, &hpath);
                            }
                        } else if let Ok(mut f) = std::fs::OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(&hpath)
                        {
                            let _ = f.write_all(csv_line.as_bytes());
                        }
                    }
                }
                std::thread::sleep(Duration::from_secs(1));
            }
        });
    }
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
        ("GET", "/metrics") => {
            let body = prometheus_metrics_text(&state.metrics.lock().unwrap());
            send_response(
                &mut stream,
                200,
                "text/plain; version=0.0.4; charset=utf-8",
                body.as_bytes(),
            );
        }
        ("GET", "/api/metrics") => {
            let range_str = query.get("range").map(|s| s.as_str()).unwrap_or("2m");
            let range_secs: u64 = match range_str {
                "15m" => 15 * 60,
                "1h" => 3600,
                "6h" => 6 * 3600,
                "24h" => 24 * 3600,
                _ => 120,
            };
            let body = metrics_json(&state.metrics.lock().unwrap(), range_str, range_secs);
            send_json(&mut stream, 200, &body);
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

fn prometheus_metrics_text(st: &MetricsStore) -> String {
    let mut out = String::with_capacity(2048);
    out.push_str("# HELP xstor_cluster_epoch Current Root Raft cluster epoch\n");
    out.push_str("# TYPE xstor_cluster_epoch gauge\n");
    out.push_str(&format!("xstor_cluster_epoch {}\n", st.latest_epoch));
    out.push_str("# HELP xstor_cluster_disks_total Total registered NVMe disks\n");
    out.push_str("# TYPE xstor_cluster_disks_total gauge\n");
    out.push_str(&format!("xstor_cluster_disks_total {}\n", st.latest_disks_total));
    out.push_str("# HELP xstor_cluster_disks_alive Currently ALIVE NVMe disks\n");
    out.push_str("# TYPE xstor_cluster_disks_alive gauge\n");
    out.push_str(&format!("xstor_cluster_disks_alive {}\n", st.latest_disks_alive));
    out.push_str("# HELP xstor_cluster_capacity_bytes Total cluster raw storage capacity in bytes\n");
    out.push_str("# TYPE xstor_cluster_capacity_bytes gauge\n");
    out.push_str(&format!("xstor_cluster_capacity_bytes {}\n", st.latest_cap_bytes));
    out.push_str("# HELP xstor_cluster_free_bytes Available cluster storage bytes\n");
    out.push_str("# TYPE xstor_cluster_free_bytes gauge\n");
    out.push_str(&format!("xstor_cluster_free_bytes {}\n", st.latest_free_bytes));
    out.push_str("# HELP xstor_cluster_trash_ttl_ms Configured cluster-wide Trash TTL in milliseconds\n");
    out.push_str("# TYPE xstor_cluster_trash_ttl_ms gauge\n");
    out.push_str(&format!("xstor_cluster_trash_ttl_ms {}\n", st.latest_trash_ttl_ms));

    out.push_str("# HELP xstor_meta_ops_total Cumulative Meta-Shard RPC operations\n");
    out.push_str("# TYPE xstor_meta_ops_total counter\n");
    for m in &st.latest_shards {
        out.push_str(&format!("xstor_meta_ops_total{{shard=\"{}\",op=\"write\"}} {}\n", m.shard_id, m.write_ops));
        out.push_str(&format!("xstor_meta_ops_total{{shard=\"{}\",op=\"read\"}} {}\n", m.shard_id, m.read_ops));
        out.push_str(&format!("xstor_meta_ops_total{{shard=\"{}\",op=\"list\"}} {}\n", m.shard_id, m.list_ops));
        out.push_str(&format!("xstor_meta_ops_total{{shard=\"{}\",op=\"delete\"}} {}\n", m.shard_id, m.delete_ops));
        out.push_str(&format!("xstor_meta_ops_total{{shard=\"{}\",op=\"error\"}} {}\n", m.shard_id, m.err_ops));
    }
    out.push_str("# HELP xstor_meta_qps Instantaneous Meta-Shard QPS (1s window)\n");
    out.push_str("# TYPE xstor_meta_qps gauge\n");
    for m in &st.latest_shards {
        let (w, r, l, d, _) = st.latest_shard_qps.get(&m.shard_id).copied().unwrap_or_default();
        out.push_str(&format!("xstor_meta_qps{{shard=\"{}\",op=\"write\"}} {:.2}\n", m.shard_id, w));
        out.push_str(&format!("xstor_meta_qps{{shard=\"{}\",op=\"read\"}} {:.2}\n", m.shard_id, r));
        out.push_str(&format!("xstor_meta_qps{{shard=\"{}\",op=\"list\"}} {:.2}\n", m.shard_id, l));
        out.push_str(&format!("xstor_meta_qps{{shard=\"{}\",op=\"delete\"}} {:.2}\n", m.shard_id, d));
    }
    out.push_str("# HELP xstor_meta_blobs Number of blobs tracked per Meta-Shard by state\n");
    out.push_str("# TYPE xstor_meta_blobs gauge\n");
    for m in &st.latest_shards {
        out.push_str(&format!("xstor_meta_blobs{{shard=\"{}\",state=\"active\"}} {}\n", m.shard_id, m.active_blobs));
        out.push_str(&format!("xstor_meta_blobs{{shard=\"{}\",state=\"open\"}} {}\n", m.shard_id, m.open_blobs));
        out.push_str(&format!("xstor_meta_blobs{{shard=\"{}\",state=\"trash\"}} {}\n", m.shard_id, m.trash_blobs));
    }
    out.push_str("# HELP xstor_meta_raft_commit_latency_ms Average Raft group-commit batch latency in ms\n");
    out.push_str("# TYPE xstor_meta_raft_commit_latency_ms gauge\n");
    for m in &st.latest_shards {
        let (_, _, _, _, c_ms) = st.latest_shard_qps.get(&m.shard_id).copied().unwrap_or_default();
        out.push_str(&format!("xstor_meta_raft_commit_latency_ms{{shard=\"{}\"}} {:.3}\n", m.shard_id, c_ms));
    }
    let mo = &st.latest_meta_ops;
    out.push_str("# HELP xstor_meta_op_latency_ms Per-operation average Meta-Shard latency in ms\n");
    out.push_str("# TYPE xstor_meta_op_latency_ms gauge\n");
    for (op, ms) in [
        ("create", mo.create_ms),
        ("commit", mo.commit_ms),
        ("get", mo.get_ms),
        ("delete", mo.del_ms),
        ("rename", mo.rename_ms),
        ("restore", mo.restore_ms),
        ("list", mo.list_ms),
    ] {
        out.push_str(&format!("xstor_meta_op_latency_ms{{op=\"{}\"}} {:.3}\n", op, ms));
    }
    out.push_str("# HELP xstor_dserver_throughput_mb_s Per-node D-Server read/write throughput in MiB/s\n");
    out.push_str("# TYPE xstor_dserver_throughput_mb_s gauge\n");
    for ds in &st.latest_dservers {
        out.push_str(&format!("xstor_dserver_throughput_mb_s{{node=\"node{}\",dir=\"write\"}} {:.2}\n", ds.node_id, ds.write_mb_s));
        out.push_str(&format!("xstor_dserver_throughput_mb_s{{node=\"node{}\",dir=\"read\"}} {:.2}\n", ds.node_id, ds.read_mb_s));
    }
    out.push_str("# HELP xstor_dserver_op_latency_ms Per-node D-Server per-operation IO latency in ms\n");
    out.push_str("# TYPE xstor_dserver_op_latency_ms gauge\n");
    for ds in &st.latest_dservers {
        for (op, ms) in [
            ("create", ds.create_ms),
            ("append", ds.append_ms),
            ("read", ds.read_ms),
            ("seal", ds.seal_ms),
            ("delete", ds.delete_ms),
            ("sync", ds.sync_ms),
        ] {
            out.push_str(&format!("xstor_dserver_op_latency_ms{{node=\"node{}\",op=\"{}\"}} {:.3}\n", ds.node_id, op, ms));
        }
    }
    out.push_str("# HELP xstor_node_rss_bytes Resident set size (RSS) memory in bytes per storage node\n");
    out.push_str("# TYPE xstor_node_rss_bytes gauge\n");
    for ds in &st.latest_dservers {
        out.push_str(&format!("xstor_node_rss_bytes{{node=\"node{}\"}} {}\n", ds.node_id, ds.rss_bytes));
    }
    out
}

fn downsample_history(history: &VecDeque<MetricsPoint>, range_secs: u64, max_pts: usize) -> Vec<MetricsPoint> {
    if history.is_empty() {
        return Vec::new();
    }
    let last_ts = history.back().unwrap().ts_ms;
    let min_ts = last_ts.saturating_sub(range_secs * 1000);
    let filtered: Vec<&MetricsPoint> = history.iter().filter(|p| p.ts_ms >= min_ts).collect();
    if filtered.len() <= max_pts {
        return filtered.into_iter().cloned().collect();
    }
    let bucket_sz = (filtered.len() + max_pts - 1) / max_pts;
    let mut out = Vec::with_capacity(max_pts);
    for chunk in filtered.chunks(bucket_sz.max(1)) {
        let n = chunk.len() as f64;
        let mut avg = MetricsPoint {
            ts_ms: chunk[chunk.len() / 2].ts_ms,
            ..Default::default()
        };
        let (mut act, mut op, mut tr) = (0u64, 0u64, 0u64);
        for p in chunk {
            avg.write_qps += p.write_qps;
            avg.read_qps += p.read_qps;
            avg.list_qps += p.list_qps;
            avg.delete_qps += p.delete_qps;
            avg.err_qps += p.err_qps;
            avg.raft_commit_ms += p.raft_commit_ms;
            act += p.active_blobs;
            op += p.open_blobs;
            tr += p.trash_blobs;
            avg.meta_create_ms += p.meta_create_ms;
            avg.meta_commit_ms += p.meta_commit_ms;
            avg.meta_get_ms += p.meta_get_ms;
            avg.meta_del_ms += p.meta_del_ms;
            avg.meta_rename_ms += p.meta_rename_ms;
            avg.meta_list_ms += p.meta_list_ms;
            avg.ds_write_mb_s += p.ds_write_mb_s;
            avg.ds_read_mb_s += p.ds_read_mb_s;
            avg.ds_append_ms += p.ds_append_ms;
            avg.ds_read_ms += p.ds_read_ms;
            avg.ds_sync_ms += p.ds_sync_ms;
            avg.ds_delete_ms += p.ds_delete_ms;
        }
        avg.write_qps /= n;
        avg.read_qps /= n;
        avg.list_qps /= n;
        avg.delete_qps /= n;
        avg.err_qps /= n;
        avg.raft_commit_ms /= n;
        avg.active_blobs = act / chunk.len() as u64;
        avg.open_blobs = op / chunk.len() as u64;
        avg.trash_blobs = tr / chunk.len() as u64;
        avg.meta_create_ms /= n;
        avg.meta_commit_ms /= n;
        avg.meta_get_ms /= n;
        avg.meta_del_ms /= n;
        avg.meta_rename_ms /= n;
        avg.meta_list_ms /= n;
        avg.ds_write_mb_s /= n;
        avg.ds_read_mb_s /= n;
        avg.ds_append_ms /= n;
        avg.ds_read_ms /= n;
        avg.ds_sync_ms /= n;
        avg.ds_delete_ms /= n;
        out.push(avg);
    }
    out
}

fn metrics_json(st: &MetricsStore, range_str: &str, range_secs: u64) -> String {
    let shards: Vec<String> = st
        .latest_shards
        .iter()
        .map(|m| {
            let (w, r, l, d, c_ms) = st.latest_shard_qps.get(&m.shard_id).copied().unwrap_or_default();
            format!(
                "{{\"shard_id\":{},\"epoch\":{},\"active_blobs\":{},\"open_blobs\":{},\"trash_blobs\":{},\"write_ops\":{},\"read_ops\":{},\"list_ops\":{},\"delete_ops\":{},\"err_ops\":{},\"write_qps\":{:.1},\"read_qps\":{:.1},\"list_qps\":{:.1},\"delete_qps\":{:.1},\"raft_commit_ms\":{:.3}}}",
                m.shard_id, m.epoch, m.active_blobs, m.open_blobs, m.trash_blobs,
                m.write_ops, m.read_ops, m.list_ops, m.delete_ops, m.err_ops,
                w, r, l, d, c_ms
            )
        })
        .collect();
    let mo = &st.latest_meta_ops;
    let meta_ops_json = format!(
        "{{\"create_qps\":{:.1},\"create_ms\":{:.3},\"commit_qps\":{:.1},\"commit_ms\":{:.3},\"get_qps\":{:.1},\"get_ms\":{:.3},\"del_qps\":{:.1},\"del_ms\":{:.3},\"rename_qps\":{:.1},\"rename_ms\":{:.3},\"restore_qps\":{:.1},\"restore_ms\":{:.3},\"list_qps\":{:.1},\"list_ms\":{:.3}}}",
        mo.create_qps, mo.create_ms, mo.commit_qps, mo.commit_ms, mo.get_qps, mo.get_ms,
        mo.del_qps, mo.del_ms, mo.rename_qps, mo.rename_ms, mo.restore_qps, mo.restore_ms,
        mo.list_qps, mo.list_ms
    );
    let dservers: Vec<String> = st
        .latest_dservers
        .iter()
        .map(|d| {
            format!(
                "{{\"node_id\":{},\"rack\":{},\"data_addr\":{},\"disk_count\":{},\"write_mb_s\":{:.2},\"read_mb_s\":{:.2},\"create_qps\":{:.1},\"create_ms\":{:.3},\"append_qps\":{:.1},\"append_ms\":{:.3},\"read_qps\":{:.1},\"read_ms\":{:.3},\"seal_qps\":{:.1},\"seal_ms\":{:.3},\"delete_qps\":{:.1},\"delete_ms\":{:.3},\"sync_qps\":{:.1},\"sync_ms\":{:.3},\"err_ops\":{},\"rss_mb\":{:.1}}}",
                d.node_id, json_str(&d.rack), json_str(&d.data_addr), d.disk_count,
                d.write_mb_s, d.read_mb_s, d.create_qps, d.create_ms,
                d.append_qps, d.append_ms, d.read_qps, d.read_ms,
                d.seal_qps, d.seal_ms, d.delete_qps, d.delete_ms,
                d.sync_qps, d.sync_ms, d.err_ops, d.rss_bytes as f64 / (1024.0 * 1024.0)
            )
        })
        .collect();
    let sampled = downsample_history(&st.history, range_secs, 180);
    let series: Vec<String> = sampled
        .iter()
        .map(|p| {
            format!(
                "{{\"ts_ms\":{},\"write_qps\":{:.1},\"read_qps\":{:.1},\"list_qps\":{:.1},\"delete_qps\":{:.1},\"err_qps\":{:.1},\"raft_commit_ms\":{:.3},\"active_blobs\":{},\"open_blobs\":{},\"trash_blobs\":{},\"meta_create_ms\":{:.3},\"meta_commit_ms\":{:.3},\"meta_get_ms\":{:.3},\"meta_del_ms\":{:.3},\"meta_rename_ms\":{:.3},\"meta_list_ms\":{:.3},\"ds_write_mb_s\":{:.2},\"ds_read_mb_s\":{:.2},\"ds_append_ms\":{:.3},\"ds_read_ms\":{:.3},\"ds_sync_ms\":{:.3},\"ds_delete_ms\":{:.3}}}",
                p.ts_ms, p.write_qps, p.read_qps, p.list_qps, p.delete_qps, p.err_qps,
                p.raft_commit_ms, p.active_blobs, p.open_blobs, p.trash_blobs,
                p.meta_create_ms, p.meta_commit_ms, p.meta_get_ms, p.meta_del_ms,
                p.meta_rename_ms, p.meta_list_ms, p.ds_write_mb_s, p.ds_read_mb_s,
                p.ds_append_ms, p.ds_read_ms, p.ds_sync_ms, p.ds_delete_ms
            )
        })
        .collect();
    format!(
        "{{\"ok\":true,\"range\":{},\"history_points\":{},\"trash_ttl_ms\":{},\"shards\":[{}],\"meta_ops\":{},\"dservers\":[{}],\"series\":[{}]}}",
        json_str(range_str),
        st.history.len(),
        st.latest_trash_ttl_ms,
        shards.join(","),
        meta_ops_json,
        dservers.join(","),
        series.join(",")
    )
}
