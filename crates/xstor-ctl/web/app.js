(function () {
  "use strict";

  const VIEW_TITLES = {
    overview: "集群概览",
    topology: "集群拓扑",
    metrics: "实时监控",
    disks: "节点与磁盘",
    raft: "元数据与共识",
    blobs: "对象浏览",
    diagnostics: "诊断与日志",
    audit: "操作审计",
  };

  let state = {
    view: "overview",
    cluster: null,
    blobs: [],
    audit: [],
    transfers: [],
    rawLog: "",
  };
  let nextTransferId = 1;
  let selectedUploadFile = null;

  // --- Utilities ---
  function esc(s) {
    return String(s ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function fmtBytes(b) {
    const n = Number(b || 0);
    if (n >= 1024 ** 4) return (n / 1024 ** 4).toFixed(2) + " TiB";
    if (n >= 1024 ** 3) return (n / 1024 ** 3).toFixed(2) + " GiB";
    if (n >= 1024 ** 2) return (n / 1024 ** 2).toFixed(1) + " MiB";
    if (n >= 1024) return (n / 1024).toFixed(1) + " KiB";
    return n + " B";
  }

  function fmtTime(ms) {
    if (!ms) return "-";
    const d = new Date(ms);
    return d.toLocaleString("zh-CN", { hour12: false });
  }

  function profileKey(p) {
    const s = String(p || "").toLowerCase();
    if (s.includes("spdk")) return "spdk-nvme";
    if (s.includes("ext4")) return "ext4-direct";
    return "raw-uring";
  }

  function profileTag(p) {
    const k = profileKey(p);
    if (k === "spdk-nvme") return `<span class="tag tag-purple mono">spdk-nvme</span>`;
    if (k === "ext4-direct") return `<span class="tag tag-amber mono">ext4-direct</span>`;
    return `<span class="tag tag-blue mono">raw-uring</span>`;
  }

  function notify(msg, type = "info") {
    const stack = document.getElementById("toast-stack");
    const el = document.createElement("div");
    el.className = "toast " + (type === "ok" ? "ok" : type === "err" ? "err" : "");
    el.textContent = msg;
    stack.appendChild(el);
    setTimeout(() => el.remove(), 4500);
  }

  // Resolve API URLs relative to the current page path / proxy prefix so both
  // direct access, path-prefix proxies (/proxy/<host>/), and ?target=<url> proxies work.
  function apiUrl(relPath) {
    const clean = relPath.replace(/^\/+/, "");
    const params = new URLSearchParams(window.location.search || "");
    const targetParam = params.get("target") || params.get("url");
    if ((window.location.pathname === "/" || window.location.pathname === "") && targetParam && /^https?:\/\//i.test(targetParam)) {
      const key = params.has("target") ? "target" : "url";
      const base = targetParam.endsWith("/") ? targetParam : targetParam + "/";
      const next = new URLSearchParams(params);
      next.set(key, base + clean);
      return "/?" + next.toString();
    }
    let p = window.location.pathname || "/";
    if (p.endsWith("/index.html")) {
      p = p.slice(0, -"index.html".length);
    } else if (!p.endsWith("/")) {
      p = p + "/";
    }
    return p + clean;
  }

  async function apiJson(relPath, opts) {
    const url = apiUrl(relPath);
    const resp = await fetch(url, opts);
    const text = await resp.text();
    let data;
    try {
      data = JSON.parse(text);
    } catch (_) {
      throw new Error(`HTTP ${resp.status} (${url}): ${text.slice(0, 160)}`);
    }
    if (!data.ok) throw new Error(data.error || `HTTP ${resp.status}`);
    return data;
  }

  // --- Navigation ---
  function closeMobileSidebar() {
    const sidebar = document.getElementById("sidebar");
    const backdrop = document.getElementById("sidebar-backdrop");
    if (sidebar) sidebar.classList.remove("open");
    if (backdrop) backdrop.classList.remove("open");
  }

  function toggleMobileSidebar() {
    const sidebar = document.getElementById("sidebar");
    const backdrop = document.getElementById("sidebar-backdrop");
    if (!sidebar || !backdrop) return;
    const open = sidebar.classList.toggle("open");
    backdrop.classList.toggle("open", open);
  }

  window.navigateTo = function (view) {
    state.view = view;
    closeMobileSidebar();
    document.querySelectorAll(".nav-item").forEach((el) => {
      el.classList.toggle("active", el.dataset.view === view);
    });
    document.querySelectorAll(".view").forEach((el) => {
      el.classList.toggle("active", el.id === "view-" + view);
    });
    document.getElementById("page-title").textContent = VIEW_TITLES[view] || view;
    if (view === "metrics") loadMetrics();
    if (view === "blobs") loadBlobs();
    if (view === "diagnostics") loadLogs();
    if (view === "audit") loadAudit();
  };

  // --- Drawer & Modal ---
  function openDrawer(title, html) {
    document.getElementById("drawer-title").textContent = title;
    document.getElementById("drawer-body").innerHTML = html;
    document.getElementById("drawer-backdrop").classList.add("open");
    document.getElementById("detail-drawer").classList.add("open");
  }

  window.closeDrawer = function () {
    document.getElementById("drawer-backdrop").classList.remove("open");
    document.getElementById("detail-drawer").classList.remove("open");
  };

  function openModal(title, bodyHtml, footerHtml) {
    document.getElementById("modal-title").textContent = title;
    document.getElementById("modal-body").innerHTML = bodyHtml;
    document.getElementById("modal-footer").innerHTML = footerHtml;
    document.getElementById("modal-backdrop").classList.add("open");
  }

  window.closeModal = function () {
    document.getElementById("modal-backdrop").classList.remove("open");
  };

  // --- Cluster Status ---
  async function loadStatus() {
    try {
      const data = await apiJson("/api/status");
      state.cluster = data;
      renderAllClusterViews(data);
      document.getElementById("last-sync").textContent = new Date().toLocaleTimeString("zh-CN", { hour12: false });
    } catch (e) {
      setConnectionError(e.message);
    }
  }

  function setConnectionError(msg) {
    const chip = document.getElementById("top-health-chip");
    chip.className = "status-chip err";
    chip.innerHTML = `<span class="dot"></span><span>集群失联</span>`;
    document.getElementById("sidebar-dot").className = "dot dot-err";
    document.getElementById("sidebar-conn-text").textContent = "连接异常";
    const alert = document.getElementById("overview-alert");
    alert.className = "alert-banner err";
    alert.style.display = "flex";
    alert.textContent = "无法连接到 Root Raft Group: " + msg;
  }

  function renderAllClusterViews(d) {
    const totalDisks = d.disks.length;
    const aliveDisks = d.disks.filter((x) => x.alive).length;
    const deadDisks = totalDisks - aliveDisks;
    const totalCap = d.disks.reduce((s, x) => s + x.capacity_bytes, 0);
    const totalFree = d.disks.reduce((s, x) => s + x.free_bytes, 0);
    const usedBytes = Math.max(0, totalCap - totalFree);
    const usedPct = totalCap > 0 ? Math.round((usedBytes / totalCap) * 100) : 0;
    const nodeIds = [...new Set(d.disks.map((x) => x.node_id))].sort((a, b) => a - b);

    // Topbar & Sidebar status
    const chip = document.getElementById("top-health-chip");
    const sDot = document.getElementById("sidebar-dot");
    const sTxt = document.getElementById("sidebar-conn-text");
    const alert = document.getElementById("overview-alert");

    if (deadDisks > 0) {
      chip.className = "status-chip warn";
      chip.innerHTML = `<span class="dot"></span><span>降级 (${deadDisks} 盘离线)</span>`;
      sDot.className = "dot dot-warn";
      sTxt.textContent = "集群降级运行";
      alert.className = "alert-banner";
      alert.style.display = "flex";
      alert.innerHTML = `<span>检测到 ${deadDisks} 块磁盘处于 DEAD 状态，Custodian 自动修复服务正在后台补齐副本。</span>
        <button class="btn btn-text" onclick="navigateTo('diagnostics')">查看 Custodian 日志</button>`;
    } else {
      chip.className = "status-chip ok";
      chip.innerHTML = `<span class="dot"></span><span>集群健康</span>`;
      sDot.className = "dot dot-ok";
      sTxt.textContent = "Root 已连接";
      alert.style.display = "none";
    }
    document.getElementById("sidebar-epoch").textContent = `Epoch ${d.epoch}`;
    document.getElementById("nav-disk-badge").textContent = `${aliveDisks}/${totalDisks}`;

    // Overview KPIs
    document.getElementById("ov-node-count").textContent = `${nodeIds.length} 节点`;
    document.getElementById("ov-disks").innerHTML = `${aliveDisks} <span class="muted" style="font-size:16px;">/ ${totalDisks}</span>`;
    document.getElementById("ov-disks-foot").textContent =
      deadDisks > 0 ? `${deadDisks} 块离线磁盘待恢复` : "全部 NVMe SSD 心跳正常";
    document.getElementById("ov-usage-pct").textContent = `${usedPct}% 已用`;
    document.getElementById("ov-cap").textContent = fmtBytes(totalCap);
    document.getElementById("ov-cap-bar").style.width = usedPct + "%";
    document.getElementById("ov-free").textContent = `可用: ${fmtBytes(totalFree)} · 已用: ${fmtBytes(usedBytes)}`;

    const quorum = Math.floor(d.root_peers.length / 2) + 1;
    document.getElementById("ov-root-quorum").textContent = `Quorum ${quorum}/${d.root_peers.length}`;
    document.getElementById("ov-root-leader").textContent = d.root_leader;
    document.getElementById("ov-root-epoch").textContent = `Cluster Epoch: ${d.epoch}`;
    document.getElementById("ov-meta-count").textContent = `${d.meta_shards.length} Shards`;
    document.getElementById("ov-meta-foot").textContent =
      d.meta_shards.map((m) => `Shard ${m.shard_id} (${m.peer_addrs.length}r)`).join(" · ");

    renderOverviewTables(d, nodeIds);
    renderTopology(d, nodeIds);
    renderDiskTable(d);
    renderRaftTables(d);
  }

  function renderOverviewTables(d, nodeIds) {
    // Profile breakdown
    const profMap = {};
    for (const dk of d.disks) {
      const k = profileKey(dk.profile);
      if (!profMap[k]) profMap[k] = { total: 0, alive: 0, cap: 0, free: 0 };
      profMap[k].total++;
      if (dk.alive) profMap[k].alive++;
      profMap[k].cap += dk.capacity_bytes;
      profMap[k].free += dk.free_bytes;
    }
    const order = ["raw-uring", "spdk-nvme", "ext4-direct"];
    document.getElementById("ov-profile-tbody").innerHTML = order
      .filter((k) => profMap[k])
      .map((k) => {
        const s = profMap[k];
        const pct = s.cap > 0 ? Math.round(((s.cap - s.free) / s.cap) * 100) : 0;
        return `<tr>
          <td>${profileTag(k)}</td>
          <td class="mono">${s.alive} / ${s.total}</td>
          <td class="mono">${fmtBytes(s.cap)}</td>
          <td class="mono">${fmtBytes(s.free)}</td>
          <td style="width:140px;">
            <div class="cap-cell">
              <div class="cap-cell-top mono"><span>${pct}%</span></div>
              <div class="progress-track"><div class="progress-bar" style="width:${pct}%"></div></div>
            </div>
          </td>
        </tr>`;
      })
      .join("");

    // Node summary
    document.getElementById("ov-node-tbody").innerHTML = nodeIds
      .map((nid) => {
        const nd = d.disks.filter((x) => x.node_id === nid);
        const alive = nd.filter((x) => x.alive).length;
        const free = nd.reduce((s, x) => s + x.free_bytes, 0);
        const rack = nd[0]?.rack || "-";
        const addr = nd[0]?.data_addr || "-";
        const tag = alive === nd.length
          ? `<span class="tag tag-green mono">${alive}/${nd.length} ALIVE</span>`
          : `<span class="tag tag-red mono">${alive}/${nd.length} ALIVE</span>`;
        return `<tr>
          <td><strong>node${nid}</strong></td>
          <td class="mono muted">${esc(rack)}</td>
          <td class="mono">${esc(addr)}</td>
          <td>${tag}</td>
          <td class="mono">${fmtBytes(free)}</td>
        </tr>`;
      })
      .join("");
  }

  function renderTopology(d, nodeIds) {
    const q = Math.floor(d.root_peers.length / 2) + 1;
    document.getElementById("topo-root-summary").textContent =
      `Leader: ${d.root_leader} · Quorum ${q}/${d.root_peers.length}`;

    document.getElementById("topo-root-grid").innerHTML = d.root_peers
      .map((p, i) => {
        const isL = p === d.root_leader;
        return `<div class="topo-peer-card ${isL ? "leader" : ""}">
          <div>
            <div style="font-weight:600;font-size:12.5px;">Root #${i + 1}</div>
            <div class="mono muted" style="font-size:11.5px;">${esc(p)}</div>
          </div>
          <span class="tag ${isL ? "tag-green" : "tag-neutral"}">${isL ? "LEADER" : "FOLLOWER"}</span>
        </div>`;
      })
      .join("");

    document.getElementById("topo-meta-grid").innerHTML = d.meta_shards
      .map((m) => {
        const range = `[ "${esc(m.start_key)}" .. ${m.end_key ? '"' + esc(m.end_key) + '"' : "+∞"} )`;
        const pls = Array.isArray(m.placements) && m.placements.length ? m.placements : null;
        const peers = pls
          ? pls
              .map((pl) => {
                const isL = pl.raft_addr === m.leader_addr;
                const cls = !pl.alive ? "tag-red" : isL ? "tag-green" : "tag-neutral";
                const pk = profileKey(pl.profile);
                return `<span class="tag ${cls} mono" style="cursor:pointer;" title="点击查看磁盘详情: ${esc(pl.raft_addr)}" onclick="inspectDisk(${pl.node_id},${pl.disk_id})">node${pl.node_id}:disk${pl.disk_id} (${pk}) · ${esc(pl.raft_addr)}${isL ? " [L]" : ""}</span>`;
              })
              .join("")
          : m.peer_addrs
              .map((p) => {
                const isL = p === m.leader_addr;
                return `<span class="tag ${isL ? "tag-green" : "tag-neutral"} mono">${esc(p)}${isL ? " (L)" : ""}</span>`;
              })
              .join("");
        const profBadge = d.meta_storage_profile ? profileTag(d.meta_storage_profile) : "";
        return `<div class="topo-meta-card">
          <div class="topo-meta-top">
            <div><strong>Meta-Shard ${m.shard_id}</strong> ${profBadge}</div>
            <span class="mono muted" style="font-size:11.5px;">Range ${range} · e${m.epoch}</span>
          </div>
          <div class="topo-meta-peers">${peers}</div>
        </div>`;
      })
      .join("");

    // Reverse lookup: which Meta-Shards live on each (node_id, disk_id)
    const diskMetaMap = {};
    for (const m of d.meta_shards || []) {
      for (const pl of m.placements || []) {
        const key = `${pl.node_id}:${pl.disk_id}`;
        if (!diskMetaMap[key]) diskMetaMap[key] = [];
        diskMetaMap[key].push({ shard_id: m.shard_id, is_leader: pl.raft_addr === m.leader_addr });
      }
    }

    const alive = d.disks.filter((x) => x.alive).length;
    document.getElementById("topo-disk-summary").textContent =
      `${nodeIds.length} Nodes · ${alive}/${d.disks.length} NVMe SSDs ALIVE`;

    document.getElementById("topo-rack-grid").innerHTML = nodeIds
      .map((nid) => {
        const nd = d.disks.filter((x) => x.node_id === nid);
        const rack = nd[0]?.rack || "-";
        const addr = nd[0]?.data_addr || "-";
        const items = nd
          .map((dk) => {
            const pk = profileKey(dk.profile);
            const cls = pk === "spdk-nvme" ? "p-spdk" : pk === "ext4-direct" ? "p-ext4" : "";
            const usedPct = dk.capacity_bytes > 0
              ? Math.round(((dk.capacity_bytes - dk.free_bytes) / dk.capacity_bytes) * 100)
              : 0;
            const mtags = (diskMetaMap[`${dk.node_id}:${dk.disk_id}`] || [])
              .map((x) => `<span class="tag ${x.is_leader ? "tag-green" : "tag-purple"} mono" style="font-size:10px;padding:1px 5px;margin-left:4px;">Meta S${x.shard_id}${x.is_leader ? "(L)" : ""}</span>`)
              .join("");
            return `<button class="topo-disk-item ${cls} ${dk.alive ? "" : "dead"}" onclick="inspectDisk(${dk.node_id},${dk.disk_id})">
              <div class="topo-disk-row1">
                <span><strong class="mono">disk${dk.disk_id}</strong>${mtags}</span>
                <span class="tag ${dk.alive ? "tag-green" : "tag-red"}">${dk.alive ? "ALIVE" : "DEAD"}</span>
              </div>
              <div class="topo-disk-row2 mono">
                <span>${pk}</span>
                <span>${fmtBytes(dk.free_bytes)} free (${usedPct}%)</span>
              </div>
            </button>`;
          })
          .join("");

        return `<div class="topo-node-card">
          <div class="topo-node-head">
            <div><strong>node${nid}</strong> <span class="muted mono" style="font-size:11px;">${esc(rack)}</span></div>
            <span class="mono muted" style="font-size:11px;">${esc(addr)}</span>
          </div>
          <div class="topo-disk-list">${items}</div>
        </div>`;
      })
      .join("");
  }

  function renderDiskTable(d) {
    const q = (document.getElementById("disk-search").value || "").trim().toLowerCase();
    const fp = document.getElementById("disk-filter-profile").value;
    const fs = document.getElementById("disk-filter-status").value;

    const rows = d.disks.filter((dk) => {
      if (fp && profileKey(dk.profile) !== fp) return false;
      if (fs === "alive" && !dk.alive) return false;
      if (fs === "dead" && dk.alive) return false;
      if (q) {
        const hay = `node${dk.node_id} ${dk.rack} disk${dk.disk_id} ${dk.data_addr} ${dk.profile}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    const tbody = document.getElementById("disk-table-body");
    if (!rows.length) {
      tbody.innerHTML = `<tr><td colspan="7" class="empty-cell">没有匹配的磁盘记录</td></tr>`;
      return;
    }

    tbody.innerHTML = rows
      .map((dk) => {
        const used = Math.max(0, dk.capacity_bytes - dk.free_bytes);
        const pct = dk.capacity_bytes > 0 ? Math.round((used / dk.capacity_bytes) * 100) : 0;
        const barCls = pct > 85 ? "danger" : pct > 70 ? "warn" : "";
        return `<tr>
          <td><strong>node${dk.node_id}</strong> <span class="muted mono">(${esc(dk.rack)})</span></td>
          <td class="mono">disk${dk.disk_id}</td>
          <td>${profileTag(dk.profile)}</td>
          <td class="mono">${esc(dk.data_addr)}</td>
          <td>
            <div class="cap-cell">
              <div class="cap-cell-top mono">
                <span>${fmtBytes(dk.free_bytes)} 可用</span>
                <span>${pct}%</span>
              </div>
              <div class="progress-track"><div class="progress-bar ${barCls}" style="width:${pct}%"></div></div>
            </div>
          </td>
          <td><span class="tag ${dk.alive ? "tag-green" : "tag-red"}"><i class="dot ${dk.alive ? "dot-ok" : "dot-err"}"></i>${dk.alive ? "ALIVE" : "DEAD"}</span></td>
          <td style="text-align:right;white-space:nowrap;">
            <button class="btn btn-text" onclick="inspectDisk(${dk.node_id},${dk.disk_id})">详情</button>
            ${dk.alive ? `<button class="btn btn-text-danger" onclick="openMarkDeadModal(${dk.node_id},${dk.disk_id})">标记离线</button>` : ""}
          </td>
        </tr>`;
      })
      .join("");
  }

  function renderRaftTables(d) {
    document.getElementById("raft-root-tbody").innerHTML = d.root_peers
      .map((p, i) => {
        const isL = p === d.root_leader;
        return `<tr>
          <td class="mono">Root #${i + 1}</td>
          <td class="mono"><strong>${esc(p)}</strong></td>
          <td><span class="tag ${isL ? "tag-green" : "tag-neutral"}">${isL ? "LEADER" : "FOLLOWER"}</span></td>
          <td class="mono">${d.epoch}</td>
          <td style="text-align:right;">
            <button class="btn btn-text" onclick="openRootReplaceModal('${esc(p)}')">替换成员</button>
          </td>
        </tr>`;
      })
      .join("");

    document.getElementById("raft-meta-tbody").innerHTML = d.meta_shards
      .map((m) => {
        const range = `[ "${esc(m.start_key)}" .. ${m.end_key ? '"' + esc(m.end_key) + '"' : "+∞"} )`;
        const pls = Array.isArray(m.placements) && m.placements.length ? m.placements : null;
        const leaderPl = pls ? pls.find((pl) => pl.raft_addr === m.leader_addr) : null;
        const leaderHtml = leaderPl
          ? `<span class="mono" style="cursor:pointer;" onclick="inspectDisk(${leaderPl.node_id},${leaderPl.disk_id})"><strong>node${leaderPl.node_id}:disk${leaderPl.disk_id}</strong> <span class="muted">@ ${esc(m.leader_addr)}</span></span>`
          : `<span class="mono">${esc(m.leader_addr)}</span>`;
        const peers = pls
          ? pls
              .map((pl) => {
                const isL = pl.raft_addr === m.leader_addr;
                const cls = !pl.alive ? "tag-red" : isL ? "tag-green" : "tag-neutral";
                return `<span class="tag ${cls} mono" style="margin:2px 4px 2px 0;cursor:pointer;" onclick="inspectDisk(${pl.node_id},${pl.disk_id})">node${pl.node_id}:disk${pl.disk_id} (${profileKey(pl.profile)}) @ ${esc(pl.raft_addr)}${isL ? " · L" : ""}</span>`;
              })
              .join("")
          : m.peer_addrs
              .map((p) => {
                const isL = p === m.leader_addr;
                return `<span class="tag ${isL ? "tag-green" : "tag-neutral"} mono" style="margin-right:4px;">${esc(p)}${isL ? " · L" : ""}</span>`;
              })
              .join("");
        return `<tr>
          <td class="mono"><strong>Shard ${m.shard_id}</strong></td>
          <td class="mono">${range}</td>
          <td class="mono">${m.epoch}</td>
          <td>${leaderHtml}</td>
          <td>${peers}</td>
        </tr>`;
      })
      .join("");
  }

  // --- Disk Inspector & Mark Dead ---
  window.inspectDisk = function (nodeId, diskId) {
    if (!state.cluster) return;
    const dk = state.cluster.disks.find((x) => x.node_id === nodeId && x.disk_id === diskId);
    if (!dk) return;
    const used = Math.max(0, dk.capacity_bytes - dk.free_bytes);
    const pct = dk.capacity_bytes > 0 ? Math.round((used / dk.capacity_bytes) * 100) : 0;
    const hostedShards = [];
    for (const m of state.cluster.meta_shards || []) {
      for (const pl of m.placements || []) {
        if (pl.node_id === nodeId && pl.disk_id === diskId) {
          hostedShards.push(`Meta-Shard ${m.shard_id} (${pl.raft_addr}${pl.raft_addr === m.leader_addr ? ", LEADER" : ", FOLLOWER"})`);
        }
      }
    }
    const metaHtml = hostedShards.length
      ? hostedShards.map((s) => `<span class="tag tag-purple mono" style="margin:2px 4px 2px 0;">${esc(s)}</span>`).join("")
      : `<span class="muted">未承载 Meta-Shard（纯数据盘）</span>`;

    openDrawer(
      `磁盘详情 · node${dk.node_id} / disk${dk.disk_id}`,
      `
      <div class="kv-list">
        <div class="kv-k">运行状态</div>
        <div class="kv-v"><span class="tag ${dk.alive ? "tag-green" : "tag-red"}">${dk.alive ? "ALIVE" : "DEAD"}</span></div>
        <div class="kv-k">节点 / 机架</div>
        <div class="kv-v mono">node${dk.node_id} (${esc(dk.rack)})</div>
        <div class="kv-k">Disk ID</div>
        <div class="kv-v mono">disk${dk.disk_id}</div>
        <div class="kv-k">引擎形态</div>
        <div class="kv-v">${profileTag(dk.profile)} <span class="muted" style="font-size:11.5px;margin-left:6px;">${esc(dk.profile)}</span></div>
        <div class="kv-k">承载 Meta-Shard</div>
        <div class="kv-v">${metaHtml}</div>
        <div class="kv-k">uTCP 数据端点</div>
        <div class="kv-v mono">${esc(dk.data_addr)}</div>
        <div class="kv-k">总容量</div>
        <div class="kv-v mono">${fmtBytes(dk.capacity_bytes)}</div>
        <div class="kv-k">可用 / 已用</div>
        <div class="kv-v mono">${fmtBytes(dk.free_bytes)} / ${fmtBytes(used)} (${pct}%)</div>
        <div class="kv-k">最近心跳时间</div>
        <div class="kv-v mono">${fmtTime(dk.last_heartbeat_ms)}</div>
      </div>
      <div style="border-top:1px solid var(--border);padding-top:14px;">
        <div style="font-weight:600;margin-bottom:8px;">运维操作</div>
        ${
          dk.alive
            ? `<p class="form-hint" style="margin-bottom:10px;">将磁盘标记为 DEAD 后，Root 会立即广播新拓扑，Custodian 将自动扫描受影响的 3 副本 Blob 并在健康节点上补齐副本。</p>
               <button class="btn btn-danger-outline" onclick="closeDrawer();openMarkDeadModal(${dk.node_id},${dk.disk_id})">标记磁盘离线 (Mark Dead)</button>`
            : `<p class="form-hint">该磁盘当前处于离线 (DEAD) 状态。</p>`
        }
      </div>
      `
    );
  };

  window.openMarkDeadModal = function (nodeId, diskId) {
    openModal(
      "确认标记磁盘离线 (Mark Dead)",
      `<p>即将把 <strong class="mono">node${nodeId} / disk${diskId}</strong> 标记为 <strong>DEAD</strong>。</p>
       <p class="form-hint">此操作会触发以下集群自愈流程：Root Raft 持久化磁盘下线 → Meta-Shard 生成修复任务 → Custodian 从健康副本拉取数据写入新节点并原子更新元数据。</p>`,
      `<button class="btn btn-default" onclick="closeModal()">取消</button>
       <button class="btn btn-danger" onclick="confirmMarkDead(${nodeId},${diskId})">确认标记离线</button>`
    );
  };

  window.confirmMarkDead = async function (nodeId, diskId) {
    closeModal();
    try {
      const d = await apiJson("/api/ops/mark-dead", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ node_id: nodeId, disk_id: diskId }),
      });
      notify(d.message + "，Custodian 正在执行后台修复", "ok");
      loadStatus();
      loadAudit();
      setTimeout(() => {
        if (state.view === "blobs") loadBlobs();
        if (state.view === "diagnostics") loadLogs();
      }, 1000);
    } catch (e) {
      notify("操作失败: " + e.message, "err");
    }
  };

  // --- Root Replace Modal ---
  window.openRootReplaceModal = function (defaultOld = "") {
    openModal(
      "Root Raft 成员替换 (ReplaceRootMember)",
      `<div class="form-field">
         <label>待移除的旧成员地址 (Old Peer)</label>
         <input class="input mono" id="m-old-peer" value="${esc(defaultOld)}" placeholder="例如 127.0.0.1:19005" />
       </div>
       <div class="form-field">
         <label>新加入的成员地址 (New Peer)</label>
         <input class="input mono" id="m-new-peer" placeholder="例如 127.0.0.1:19006" />
         <span class="form-hint">请确认新节点进程已启动并可通过网络连通，避免破坏 5 节点多数派 Quorum。</span>
       </div>`,
      `<button class="btn btn-default" onclick="closeModal()">取消</button>
       <button class="btn btn-danger" onclick="confirmRootReplace()">执行成员变更</button>`
    );
  };

  window.confirmRootReplace = async function () {
    const old_addr = document.getElementById("m-old-peer").value.trim();
    const new_addr = document.getElementById("m-new-peer").value.trim();
    if (!old_addr || !new_addr) return notify("请完整填写旧成员与新成员地址", "err");
    closeModal();
    try {
      const d = await apiJson("/api/ops/root-replace", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ old_addr, new_addr }),
      });
      notify(d.message, "ok");
      loadStatus();
      loadAudit();
    } catch (e) {
      notify("成员变更失败: " + e.message, "err");
    }
  };

  // --- Blob Explorer ---
  async function loadBlobs() {
    const bucket = document.getElementById("blob-bucket").value.trim();
    const prefix = document.getElementById("blob-prefix").value.trim();
    const tbody = document.getElementById("blob-table-body");
    if (!bucket) {
      tbody.innerHTML = `<tr><td colspan="5" class="empty-cell">请输入 Bucket 名称</td></tr>`;
      return;
    }
    try {
      const d = await apiJson(
        `/api/blobs?bucket=${encodeURIComponent(bucket)}&prefix=${encodeURIComponent(prefix)}&limit=100`
      );
      state.blobs = d.blobs || [];
      if (!state.blobs.length) {
        tbody.innerHTML = `<tr><td colspan="5" class="empty-cell">Bucket "${esc(bucket)}" 下暂无匹配对象</td></tr>`;
        return;
      }
      const diskHealth = new Map();
      if (state.cluster) {
        for (const dk of state.cluster.disks) diskHealth.set(`${dk.node_id}:${dk.disk_id}`, dk.alive);
      }
      tbody.innerHTML = state.blobs
        .map((b, idx) => {
          const chunks = b.chunks || [];
          const c0 = chunks[0]?.replicas || [];
          const reps = c0
            .map((r) => {
              const alive = diskHealth.get(`${r.node_id}:${r.disk_id}`) !== false;
              return `<span class="rep-chip ${alive ? "" : "dead"}">n${r.node_id}:d${r.disk_id}:c${r.chunk_id}</span>`;
            })
            .join("");
          const stripeBadge =
            chunks.length > 1
              ? `<span class="tag tag-blue mono" style="margin-right:6px;">${chunks.length} Chunks</span>`
              : `<span class="tag tag-neutral mono" style="margin-right:6px;">1 Chunk</span>`;
          const moreTxt = chunks.length > 1 ? `<span class="muted mono" style="font-size:11px;">+${chunks.length - 1} stripes</span>` : "";
          return `<tr>
            <td class="mono"><strong>${esc(b.bucket)}</strong>/${esc(b.key)}</td>
            <td class="mono">${fmtBytes(b.size)}</td>
            <td class="mono">v${b.version}</td>
            <td>${stripeBadge}${reps}${moreTxt}</td>
            <td style="text-align:right;white-space:nowrap;">
              <button class="btn btn-text" onclick="downloadBlob('${esc(b.bucket)}','${esc(b.key)}',${b.size})">下载</button>
              <button class="btn btn-text" onclick="inspectBlob(${idx})">详情</button>
              <button class="btn btn-text-danger" onclick="openDeleteBlobModal('${esc(b.bucket)}','${esc(b.key)}')">删除</button>
            </td>
          </tr>`;
        })
        .join("");
    } catch (e) {
      tbody.innerHTML = `<tr><td colspan="5" class="empty-cell" style="color:var(--danger);">查询失败: ${esc(e.message)}</td></tr>`;
    }
  }

  window.inspectBlob = async function (idx) {
    const b = state.blobs[idx];
    if (!b) return;
    const diskHealth = new Map();
    if (state.cluster) {
      for (const dk of state.cluster.disks) diskHealth.set(`${dk.node_id}:${dk.disk_id}`, dk.alive);
    }
    const chunks = b.chunks || [];
    const stripeSections = chunks
      .map((c) => {
        const repRows = (c.replicas || [])
          .map((r) => {
            const alive = diskHealth.get(`${r.node_id}:${r.disk_id}`) !== false;
            return `<tr>
              <td class="mono">node${r.node_id}</td>
              <td class="mono">disk${r.disk_id}</td>
              <td class="mono">${r.chunk_id}</td>
              <td class="mono">${esc(r.data_addr)}</td>
              <td><span class="tag ${alive ? "tag-green" : "tag-red"}">${alive ? "ALIVE" : "DEAD"}</span></td>
            </tr>`;
          })
          .join("");
        return `<div style="margin-bottom:10px;">
          <div class="mono" style="font-size:12px;font-weight:600;margin-bottom:4px;display:flex;justify-content:space-between;">
            <span>Chunk #${c.chunk_index}</span>
            <span class="muted">Offset ${fmtBytes(c.offset)} · Size ${fmtBytes(c.size)}</span>
          </div>
          <table class="table" style="border:1px solid var(--border);">
            <thead><tr><th>Node</th><th>Disk</th><th>Chunk ID</th><th>uTCP</th><th>状态</th></tr></thead>
            <tbody>${repRows}</tbody>
          </table>
        </div>`;
      })
      .join("");

    openDrawer(
      `对象详情 · ${b.bucket}/${b.key}`,
      `
      <div class="kv-list">
        <div class="kv-k">Bucket</div><div class="kv-v mono">${esc(b.bucket)}</div>
        <div class="kv-k">Key</div><div class="kv-v mono">${esc(b.key)}</div>
        <div class="kv-k">对象大小</div><div class="kv-v mono">${fmtBytes(b.size)} (${b.size} B)</div>
        <div class="kv-k">对象状态</div><div class="kv-v"><span class="tag ${b.state === "Open" ? "tag-amber" : "tag-green"}">${esc(b.state || "Committed")}</span></div>
        <div class="kv-k">存储引擎亲和</div><div class="kv-v">${b.storage_profile ? profileTag(b.storage_profile) : '<span class="tag tag-neutral">Any (自动调度)</span>'}</div>
        <div class="kv-k">分片布局</div><div class="kv-v mono">${chunks.length} Chunk(s) · Stripe ${fmtBytes(b.chunk_size || 67108864)}</div>
        <div class="kv-k">元数据版本</div><div class="kv-v mono">v${b.version}</div>
      </div>
      <div>
        <div style="font-weight:600;margin-bottom:8px;">Multi-Chunk 3 副本物理分布</div>
        ${stripeSections}
      </div>
      <div>
        <div style="font-weight:600;margin-bottom:8px;">RangeRead 数据读取 / 文件下载</div>
        <div class="toolbar" style="margin-bottom:8px;">
          <input class="input mono" id="dr-off" type="number" value="0" min="0" style="width:92px;" placeholder="offset" />
          <input class="input mono" id="dr-len" type="number" value="0" min="0" style="width:92px;" placeholder="len (0=all)" />
          <button class="btn btn-primary" onclick="fetchBlobPreview('${esc(b.bucket)}','${esc(b.key)}')">读取预览</button>
          <button class="btn btn-default" onclick="downloadBlob('${esc(b.bucket)}','${esc(b.key)}',${b.size})">下载文件</button>
        </div>
        <div class="form-hint" id="dr-meta" style="margin-bottom:6px;">点击「读取预览」或「下载文件」</div>
        <pre class="log-console mono" id="dr-preview" style="max-height:220px;">(未加载预览，避免自动拉取大文件)</pre>
      </div>
      `
    );
    if (b.size <= 64 * 1024) {
      fetchBlobPreview(b.bucket, b.key);
    }
  };

  window.fetchBlobPreview = async function (bucket, key) {
    const off = document.getElementById("dr-off")?.value || 0;
    const len = document.getElementById("dr-len")?.value || 0;
    try {
      const d = await apiJson(
        `/api/blobs/get?bucket=${encodeURIComponent(bucket)}&key=${encodeURIComponent(key)}&offset=${off}&len=${len}`
      );
      document.getElementById("dr-meta").textContent =
        `读取成功 · ${fmtBytes(d.size)} · 延迟 ${d.latency_ms.toFixed(2)} ms${d.truncated ? "（已截断前 2KiB）" : ""}`;
      document.getElementById("dr-preview").textContent = d.preview;
    } catch (e) {
      document.getElementById("dr-meta").textContent = "读取失败: " + e.message;
      document.getElementById("dr-preview").textContent = "";
    }
  };

  // --- Transfer Progress Table ---
  function fmtSpeed(mbps) {
    if (!mbps || !isFinite(mbps)) return "-";
    if (mbps >= 1024) return (mbps / 1024).toFixed(2) + " GiB/s";
    return mbps.toFixed(2) + " MiB/s";
  }

  function fmtDur(ms) {
    if (!ms || !isFinite(ms)) return "-";
    if (ms >= 1000) return (ms / 1000).toFixed(2) + " s";
    return ms.toFixed(1) + " ms";
  }

  function renderTransfers() {
    const tbody = document.getElementById("transfer-tbody");
    if (!tbody) return;
    if (!state.transfers.length) {
      tbody.innerHTML = `<tr><td colspan="8" class="empty-cell">暂无传输任务，点击上方「上传文件」或对象行「下载」开始测试</td></tr>`;
      return;
    }
    tbody.innerHTML = state.transfers
      .map((t) => {
        const pct = t.total > 0 ? Math.min(100, Math.round((t.loaded / t.total) * 100)) : t.status === "done" ? 100 : 0;
        const dirTag =
          t.dir === "upload"
            ? `<span class="tag tag-blue">上传</span>`
            : `<span class="tag tag-purple">下载</span>`;
        const stTag =
          t.status === "done"
            ? `<span class="tag tag-green">已完成</span>`
            : t.status === "err"
            ? `<span class="tag tag-red">失败</span>`
            : `<span class="tag tag-amber">传输中</span>`;
        return `<tr>
          <td>${dirTag}</td>
          <td class="mono">${esc(t.target)}</td>
          <td class="mono">${fmtBytes(t.total || t.loaded)}</td>
          <td>
            <div class="cap-cell">
              <div class="cap-cell-top mono">
                <span>${fmtBytes(t.loaded)} / ${fmtBytes(t.total || t.loaded)}</span>
                <span>${pct}%</span>
              </div>
              <div class="progress-track"><div class="progress-bar ${t.status === "err" ? "danger" : ""}" style="width:${pct}%"></div></div>
            </div>
          </td>
          <td class="mono">${fmtDur(t.elapsedMs)}</td>
          <td class="mono"><strong>${fmtSpeed(t.e2eMbps)}</strong></td>
          <td class="mono muted">${t.clusterMbps ? fmtSpeed(t.clusterMbps) : "-"}</td>
          <td>${stTag}</td>
        </tr>`;
      })
      .join("");
  }

  window.clearTransfers = function () {
    state.transfers = state.transfers.filter((t) => t.status === "running");
    renderTransfers();
  };

  // --- File Upload (Streaming Binary via XHR with Live Progress & Speed) ---
  window.openPutBlobModal = function () {
    selectedUploadFile = null;
    const curBucket = document.getElementById("blob-bucket").value.trim() || "checkpoints";
    openModal(
      "上传文件到集群 (3 副本流式落盘)",
      `<div class="form-field">
         <label>Bucket</label>
         <input class="input mono" id="m-put-bucket" value="${esc(curBucket)}" />
       </div>
       <div class="form-field">
         <label>选择本地文件 (支持大文件流式上传，单文件最大 4 GiB)</label>
         <div class="dropzone" id="upload-dropzone" onclick="document.getElementById('m-put-file').click()">
           <div class="dropzone-title" id="dropzone-title">点击选择文件，或将文件拖拽至此处</div>
           <div class="dropzone-sub" id="dropzone-sub">上传过程中实时显示传输进度、耗时、端到端速度与集群 3 副本落盘速度</div>
         </div>
         <input type="file" id="m-put-file" style="display:none;" />
       </div>
       <div class="form-field">
         <label>Object Key</label>
         <input class="input mono" id="m-put-key" placeholder="选择文件后自动填充，可自定义路径前缀" />
       </div>
       <div class="form-field">
         <label>存储引擎形态 (Storage Profile 亲和性)</label>
         <select class="select" id="m-put-profile">
           <option value="">默认不限 (Any — 跨所有健康盘自动调度)</option>
           <option value="raw-uring">raw-uring (纯裸盘 io_uring)</option>
           <option value="spdk-nvme">spdk-nvme (SPDK 用户态 NVMe)</option>
           <option value="ext4-direct">ext4-direct (ext4 O_DIRECT 基线)</option>
         </select>
       </div>
       <div class="upload-progress-box" id="upload-progress-box">
         <div class="upload-stat-row mono">
           <span id="up-bytes">0 B / 0 B</span>
           <span id="up-pct">0%</span>
         </div>
         <div class="progress-track" style="margin-top:0;"><div class="progress-bar" id="up-bar" style="width:0%"></div></div>
         <div class="upload-stat-row mono">
           <span id="up-speed">速率: -</span>
           <span id="up-time">耗时: 0.00 s</span>
         </div>
         <div class="form-hint mono" id="up-detail"></div>
       </div>`,
      `<button class="btn btn-default" id="btn-up-cancel" onclick="closeModal()">取消</button>
       <button class="btn btn-primary" id="btn-up-start" onclick="startFileUpload()">开始上传</button>`
    );

    const fileInput = document.getElementById("m-put-file");
    const dz = document.getElementById("upload-dropzone");
    const applyFile = (f) => {
      if (!f) return;
      selectedUploadFile = f;
      document.getElementById("dropzone-title").textContent = `${f.name} (${fmtBytes(f.size)})`;
      document.getElementById("dropzone-sub").textContent = `类型: ${f.type || "application/octet-stream"} · 已就绪`;
      const keyInput = document.getElementById("m-put-key");
      if (!keyInput.value.trim() || keyInput.dataset.auto === "1") {
        keyInput.value = f.name;
        keyInput.dataset.auto = "1";
      }
    };
    fileInput.addEventListener("change", () => applyFile(fileInput.files[0]));
    dz.addEventListener("dragover", (e) => { e.preventDefault(); dz.classList.add("dragover"); });
    dz.addEventListener("dragleave", () => dz.classList.remove("dragover"));
    dz.addEventListener("drop", (e) => {
      e.preventDefault();
      dz.classList.remove("dragover");
      if (e.dataTransfer.files.length) applyFile(e.dataTransfer.files[0]);
    });
  };

  window.startFileUpload = function () {
    const bucket = document.getElementById("m-put-bucket").value.trim();
    const key = document.getElementById("m-put-key").value.trim();
    const profile = document.getElementById("m-put-profile")?.value || "";
    const file = selectedUploadFile;
    if (!bucket || !key) return notify("Bucket 与 Object Key 不能为空", "err");
    if (!file) return notify("请先选择一个本地文件", "err");

    const btnStart = document.getElementById("btn-up-start");
    btnStart.disabled = true;
    btnStart.textContent = "上传中...";

    const box = document.getElementById("upload-progress-box");
    box.style.display = "flex";

    const task = {
      id: nextTransferId++,
      dir: "upload",
      target: `${bucket}/${key}`,
      loaded: 0,
      total: file.size,
      elapsedMs: 0,
      e2eMbps: 0,
      clusterMbps: 0,
      status: "running",
    };
    state.transfers.unshift(task);
    if (state.transfers.length > 20) state.transfers.pop();
    renderTransfers();

    const t0 = performance.now();
    const xhr = new XMLHttpRequest();
    const url = apiUrl(`/api/blobs/upload?bucket=${encodeURIComponent(bucket)}&key=${encodeURIComponent(key)}&profile=${encodeURIComponent(profile)}`);
    xhr.open("POST", url, true);
    xhr.setRequestHeader("Content-Type", "application/octet-stream");

    xhr.upload.onprogress = (e) => {
      const elapsedMs = performance.now() - t0;
      const loaded = e.loaded;
      const total = e.total || file.size;
      const pct = total > 0 ? Math.min(100, Math.round((loaded / total) * 100)) : 100;
      const mbps = elapsedMs > 0 ? (loaded / (1024 * 1024)) / (elapsedMs / 1000) : 0;

      task.loaded = loaded;
      task.total = total;
      task.elapsedMs = elapsedMs;
      task.e2eMbps = mbps;
      renderTransfers();

      const bar = document.getElementById("up-bar");
      if (bar) {
        bar.style.width = pct + "%";
        document.getElementById("up-bytes").textContent = `${fmtBytes(loaded)} / ${fmtBytes(total)}`;
        document.getElementById("up-pct").textContent = pct + "%";
        document.getElementById("up-speed").textContent = `端到端速率: ${fmtSpeed(mbps)}`;
        document.getElementById("up-time").textContent = `耗时: ${fmtDur(elapsedMs)}`;
        if (pct >= 100) {
          document.getElementById("up-detail").textContent = "数据已发送完毕，等待 3 副本 NVMe Sync & Meta-Shard Commit...";
        }
      }
    };

    xhr.onload = () => {
      const elapsedMs = performance.now() - t0;
      task.elapsedMs = elapsedMs;
      let data;
      try {
        data = JSON.parse(xhr.responseText);
      } catch (_) {
        data = { ok: false, error: `HTTP ${xhr.status}: ${xhr.responseText.slice(0, 120)}` };
      }
      if (xhr.status === 200 && data.ok) {
        task.loaded = file.size;
        task.status = "done";
        task.e2eMbps = elapsedMs > 0 ? (file.size / (1024 * 1024)) / (elapsedMs / 1000) : 0;
        task.clusterMbps = data.storage_mbps || 0;
        renderTransfers();

        const bar = document.getElementById("up-bar");
        if (bar) {
          bar.style.width = "100%";
          document.getElementById("up-pct").textContent = "100%";
          document.getElementById("up-bytes").textContent = `${fmtBytes(file.size)} / ${fmtBytes(file.size)}`;
          document.getElementById("up-speed").textContent = `端到端: ${fmtSpeed(task.e2eMbps)}`;
          document.getElementById("up-time").textContent = `总耗时: ${fmtDur(elapsedMs)}`;
          document.getElementById("up-detail").textContent =
            `完成 · 集群 3 副本落盘耗时 ${fmtDur(data.storage_ms)} (${fmtSpeed(data.storage_mbps)})`;
          btnStart.textContent = "上传完成";
          document.getElementById("btn-up-cancel").textContent = "关闭";
        }
        notify(`上传完成: ${bucket}/${key} (${fmtBytes(file.size)}, 端到端 ${fmtSpeed(task.e2eMbps)}, 集群落盘 ${fmtSpeed(data.storage_mbps)})`, "ok");
        document.getElementById("blob-bucket").value = bucket;
        loadBlobs();
        loadAudit();
      } else {
        task.status = "err";
        renderTransfers();
        if (btnStart) {
          btnStart.disabled = false;
          btnStart.textContent = "重试上传";
        }
        notify("上传失败: " + (data.error || `HTTP ${xhr.status}`), "err");
      }
    };

    xhr.onerror = () => {
      task.status = "err";
      task.elapsedMs = performance.now() - t0;
      renderTransfers();
      if (btnStart) {
        btnStart.disabled = false;
        btnStart.textContent = "重试上传";
      }
      notify("上传网络中断", "err");
    };

    xhr.send(file);
  };

  // --- File Download (Streaming Binary with Live Progress & Speed) ---
  window.downloadBlob = async function (bucket, key, sizeHint) {
    const task = {
      id: nextTransferId++,
      dir: "download",
      target: `${bucket}/${key}`,
      loaded: 0,
      total: sizeHint || 0,
      elapsedMs: 0,
      e2eMbps: 0,
      clusterMbps: 0,
      status: "running",
    };
    state.transfers.unshift(task);
    if (state.transfers.length > 20) state.transfers.pop();
    renderTransfers();

    const t0 = performance.now();
    try {
      const url = apiUrl(`/api/blobs/download?bucket=${encodeURIComponent(bucket)}&key=${encodeURIComponent(key)}`);
      const resp = await fetch(url);
      if (!resp.ok) {
        const txt = await resp.text();
        throw new Error(`HTTP ${resp.status}: ${txt.slice(0, 120)}`);
      }
      const total = Number(resp.headers.get("Content-Length")) || sizeHint || 0;
      task.total = total;

      const chunks = [];
      let loaded = 0;
      let lastRender = 0;
      const reader = resp.body.getReader();
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        chunks.push(value);
        loaded += value.byteLength;
        const now = performance.now();
        if (now - lastRender > 80) {
          task.loaded = loaded;
          task.elapsedMs = now - t0;
          task.e2eMbps = task.elapsedMs > 0 ? (loaded / (1024 * 1024)) / (task.elapsedMs / 1000) : 0;
          renderTransfers();
          lastRender = now;
        }
      }

      const elapsedMs = performance.now() - t0;
      task.loaded = loaded;
      task.total = total || loaded;
      task.elapsedMs = elapsedMs;
      task.e2eMbps = elapsedMs > 0 ? (loaded / (1024 * 1024)) / (elapsedMs / 1000) : 0;
      task.status = "done";
      renderTransfers();

      const blob = new Blob(chunks, { type: "application/octet-stream" });
      const dlUrl = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = dlUrl;
      a.download = key.split("/").pop() || "blob.bin";
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(dlUrl), 5000);

      notify(`下载完成: ${bucket}/${key} (${fmtBytes(loaded)}, 耗时 ${fmtDur(elapsedMs)}, 速率 ${fmtSpeed(task.e2eMbps)})`, "ok");
      loadAudit();
    } catch (e) {
      task.elapsedMs = performance.now() - t0;
      task.status = "err";
      renderTransfers();
      notify("下载失败: " + e.message, "err");
    }
  };

  window.openDeleteBlobModal = function (bucket, key) {
    openModal(
      "确认删除对象",
      `<p>确认永久删除对象 <strong class="mono">${esc(bucket)}/${esc(key)}</strong> 及其所有 3 副本 Chunk 数据？</p>`,
      `<button class="btn btn-default" onclick="closeModal()">取消</button>
       <button class="btn btn-danger" onclick="confirmDeleteBlob('${esc(bucket)}','${esc(key)}')">确认删除</button>`
    );
  };

  window.confirmDeleteBlob = async function (bucket, key) {
    closeModal();
    try {
      await apiJson("/api/blobs/delete", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ bucket, key }),
      });
      notify(`已删除 ${bucket}/${key}`, "ok");
      loadBlobs();
      loadAudit();
    } catch (e) {
      notify("删除失败: " + e.message, "err");
    }
  };

  // --- Diagnostics & Logs ---
  async function runSmokeTest() {
    const tbody = document.getElementById("smoke-tbody");
    tbody.innerHTML = `<tr><td colspan="4" class="empty-cell">正在执行端到端诊断...</td></tr>`;
    try {
      const d = await apiJson("/api/ops/smoke-test", { method: "POST" });
      tbody.innerHTML = (d.steps || [])
        .map(
          (s) => `<tr>
          <td><strong>${esc(s.name)}</strong></td>
          <td><span class="tag ${s.ok ? "tag-green" : "tag-red"}">${s.ok ? "PASS" : "FAIL"}</span></td>
          <td class="mono">${Number(s.latency_ms).toFixed(2)} ms</td>
          <td class="mono muted">${esc(s.detail)}</td>
        </tr>`
        )
        .join("");
      notify("端到端集群健康诊断全部通过", "ok");
      loadAudit();
    } catch (e) {
      tbody.innerHTML = `<tr><td colspan="4" class="empty-cell" style="color:var(--danger);">诊断失败: ${esc(e.message)}</td></tr>`;
      notify("诊断失败: " + e.message, "err");
    }
  }

  async function loadLogs() {
    const file = document.getElementById("log-source").value;
    const lines = document.getElementById("log-lines").value;
    try {
      const d = await apiJson(`/api/logs?file=${encodeURIComponent(file)}&lines=${lines}`);
      state.rawLog = d.content || "";
      renderFilteredLogs();
    } catch (e) {
      document.getElementById("log-console").textContent = "加载日志失败: " + e.message;
    }
  }

  function renderFilteredLogs() {
    const kw = (document.getElementById("log-filter").value || "").trim().toLowerCase();
    const box = document.getElementById("log-console");
    if (!kw) {
      box.textContent = state.rawLog || "(空日志)";
      return;
    }
    const filtered = state.rawLog
      .split("\n")
      .filter((line) => line.toLowerCase().includes(kw))
      .join("\n");
    box.textContent = filtered || `(无匹配 "${kw}" 的日志行)`;
  }

  // --- Audit ---
  window.loadAudit = async function () {
    try {
      const d = await apiJson("/api/audit");
      state.audit = d.entries || [];
      const rowsHtml = state.audit.length
        ? state.audit
            .map(
              (a) => `<tr>
            <td class="mono muted">${fmtTime(a.ts_ms)}</td>
            <td class="mono"><strong>${esc(a.action)}</strong></td>
            <td class="mono">${esc(a.target)}</td>
            <td><span class="tag ${a.ok ? "tag-green" : "tag-red"}">${a.ok ? "成功" : "失败"}</span></td>
            <td class="mono">${Number(a.latency_ms).toFixed(1)} ms</td>
            <td class="muted">${esc(a.detail)}</td>
          </tr>`
            )
            .join("")
        : `<tr><td colspan="6" class="empty-cell">暂无操作记录</td></tr>`;
      document.getElementById("audit-tbody").innerHTML = rowsHtml;

      const ovRows = state.audit.slice(0, 5);
      document.getElementById("ov-audit-tbody").innerHTML = ovRows.length
        ? ovRows
            .map(
              (a) => `<tr>
            <td class="mono muted">${fmtTime(a.ts_ms)}</td>
            <td class="mono"><strong>${esc(a.action)}</strong></td>
            <td class="mono">${esc(a.target)}</td>
            <td><span class="tag ${a.ok ? "tag-green" : "tag-red"}">${a.ok ? "成功" : "失败"}</span></td>
            <td class="muted">${esc(a.detail)}</td>
          </tr>`
            )
            .join("")
        : `<tr><td colspan="5" class="empty-cell">暂无操作记录</td></tr>`;
    } catch (_) {}
  };

  // --- Event Wiring ---
  function init() {
    document.querySelectorAll(".nav-item").forEach((btn) => {
      btn.addEventListener("click", () => navigateTo(btn.dataset.view));
    });
    const navToggle = document.getElementById("nav-toggle");
    if (navToggle) navToggle.addEventListener("click", toggleMobileSidebar);
    const sidebarBackdrop = document.getElementById("sidebar-backdrop");
    if (sidebarBackdrop) sidebarBackdrop.addEventListener("click", closeMobileSidebar);
    window.addEventListener("resize", () => {
      if (window.innerWidth > 900) closeMobileSidebar();
    });
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") closeMobileSidebar();
    });
    document.getElementById("btn-refresh").addEventListener("click", () => {
      loadStatus();
      loadAudit();
      if (state.view === "metrics") loadMetrics();
      if (state.view === "blobs") loadBlobs();
      if (state.view === "diagnostics") loadLogs();
    });
    document.getElementById("disk-search").addEventListener("input", () => state.cluster && renderDiskTable(state.cluster));
    document.getElementById("disk-filter-profile").addEventListener("change", () => state.cluster && renderDiskTable(state.cluster));
    document.getElementById("disk-filter-status").addEventListener("change", () => state.cluster && renderDiskTable(state.cluster));
    document.getElementById("btn-blob-search").addEventListener("click", loadBlobs);
    document.querySelectorAll(".btn-chip").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.getElementById("blob-bucket").value = btn.dataset.bucket;
        document.getElementById("blob-prefix").value = "";
        loadBlobs();
      });
    });
    document.getElementById("btn-run-smoke").addEventListener("click", runSmokeTest);
    document.getElementById("log-source").addEventListener("change", loadLogs);
    document.getElementById("log-lines").addEventListener("change", loadLogs);
    document.getElementById("log-filter").addEventListener("input", renderFilteredLogs);
    document.getElementById("btn-log-refresh").addEventListener("click", loadLogs);
    document.getElementById("drawer-backdrop").addEventListener("click", closeDrawer);
    document.getElementById("modal-backdrop").addEventListener("click", (e) => {
      if (e.target.id === "modal-backdrop") closeModal();
    });

    loadStatus();
    loadAudit();
    loadMetrics();
    setInterval(() => {
      if (document.getElementById("auto-refresh").checked) {
        loadStatus();
        if (state.view === "metrics") loadMetrics();
        if (state.view === "diagnostics") loadLogs();
      }
    }, 2000);
  }

  function renderSvgLines(containerId, series, lines, unit) {
    const el = document.getElementById(containerId);
    if (!el) return;
    if (!series || series.length < 2) {
      el.innerHTML = `<div class="empty-cell" style="padding:70px 0;">采样中（等待至少 2 秒数据）...</div>`;
      return;
    }
    const W = Math.max(360, Math.round(el.clientWidth || 560));
    const H = Math.max(160, Math.round(el.clientHeight || 190));
    const padL = 52, padR = 14, padT = 12, padB = 24;
    let maxV = 0.001;
    for (const p of series) {
      for (const ln of lines) {
        const v = Number(p[ln.key] || 0);
        if (v > maxV) maxV = v;
      }
    }
    maxV = maxV * 1.15;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;
    const grid = [0, 0.25, 0.5, 0.75, 1]
      .map((f) => {
        const y = padT + plotH * (1 - f);
        const val = maxV * f;
        const lbl = val >= 1000 ? (val / 1000).toFixed(1) + "k" : val >= 10 ? val.toFixed(0) : val.toFixed(2);
        return `<line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="#e5e7eb" stroke-dasharray="3,3"/>
          <text x="${padL - 6}" y="${(y + 3.5).toFixed(1)}" text-anchor="end" font-size="10" fill="#6b7280" font-family="monospace">${lbl}${unit}</text>`;
      })
      .join("");
    const paths = lines
      .map((ln) => {
        const pts = series
          .map((p, idx) => {
            const x = padL + (idx / (series.length - 1)) * plotW;
            const y = padT + plotH * (1 - Math.min(1, Number(p[ln.key] || 0) / maxV));
            return `${x.toFixed(1)},${y.toFixed(1)}`;
          })
          .join(" ");
        const sw = ln.width || 2;
        const da = ln.dash ? ` stroke-dasharray="${ln.dash}"` : "";
        return `<polyline fill="none" stroke="${ln.color}" stroke-width="${sw}"${da} stroke-linejoin="round" points="${pts}" />`;
      })
      .join("");
    const t0 = new Date(series[0].ts_ms).toLocaleTimeString("zh-CN", { hour12: false });
    const t1 = new Date(series[series.length - 1].ts_ms).toLocaleTimeString("zh-CN", { hour12: false });
    el.innerHTML = `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:100%;display:block;">
      ${grid}
      ${paths}
      <text x="${padL}" y="${H - 6}" font-size="10" fill="#6b7280" font-family="monospace">${t0}</text>
      <text x="${W - padR}" y="${H - 6}" text-anchor="end" font-size="10" fill="#6b7280" font-family="monospace">${t1}</text>
    </svg>`;
  }

  let metricsRange = "2m";
  window.setMetricsRange = function (r) {
    metricsRange = r;
    document.querySelectorAll(".met-range-btn").forEach((btn) => {
      const active = btn.getAttribute("data-range") === r;
      btn.classList.toggle("btn-primary", active);
      btn.classList.toggle("btn-secondary", !active);
    });
    const titleEl = document.getElementById("met-qps-title");
    if (titleEl) titleEl.textContent = `Meta 实时 QPS 趋势 (最近 ${r})`;
    loadMetrics();
  };

  async function loadMetrics() {
    try {
      const d = await apiJson(`/api/metrics?range=${encodeURIComponent(metricsRange)}`);
      const series = d.series || [];
      const hInfo = document.getElementById("met-history-info");
      if (hInfo && typeof d.history_points === "number") {
        const secs = d.history_points;
        const fmtDur = secs >= 3600
          ? `${(secs / 3600).toFixed(1)}h`
          : secs >= 60
          ? `${Math.floor(secs / 60)}m${secs % 60}s`
          : `${secs}s`;
        hInfo.textContent = `历史已存 ${fmtDur} / 24h · 落盘持久化 (${series.length} 点)`;
      }
      const last = series.length ? series[series.length - 1] : null;
      if (last) {
        document.getElementById("met-write-qps").textContent = Math.round(last.write_qps).toLocaleString();
        document.getElementById("met-read-qps").textContent = Math.round(last.read_qps).toLocaleString();
        document.getElementById("met-del-qps").textContent = `Del ${last.delete_qps.toFixed(1)}/s`;
        document.getElementById("met-list-qps").textContent = `List ${last.list_qps.toFixed(1)}/s`;
        document.getElementById("met-raft-lat").textContent = `Raft Commit: ${last.raft_commit_ms.toFixed(2)} ms`;
        document.getElementById("met-err-qps").textContent = `Errors: ${last.err_qps.toFixed(1)}/s`;
        document.getElementById("met-active-blobs").textContent = last.active_blobs.toLocaleString();
        document.getElementById("met-open-blobs").textContent = `Open ${last.open_blobs}`;
        document.getElementById("met-trash-blobs").textContent = last.trash_blobs.toLocaleString();
      }
      document.getElementById("met-trash-ttl").textContent = `TTL ${Math.round((d.trash_ttl_ms || 0) / 1000)}s`;

      renderSvgLines("chart-qps", series, [
        { key: "write_qps", color: "#2563eb", width: 2.2 },
        { key: "read_qps", color: "#16a34a", width: 2.6 },
        { key: "delete_qps", color: "#9333ea", width: 2.0, dash: "5,3" },
      ], "");
      renderSvgLines("chart-lat", series, [
        { key: "raft_commit_ms", color: "#d97706", width: 2.2 },
      ], "ms");
      renderSvgLines("chart-meta-ops", series, [
        { key: "meta_create_ms", color: "#2563eb", width: 2.0 },
        { key: "meta_commit_ms", color: "#0891b2", width: 2.0 },
        { key: "meta_get_ms", color: "#16a34a", width: 2.2 },
        { key: "meta_del_ms", color: "#9333ea", width: 1.8, dash: "5,3" },
        { key: "meta_rename_ms", color: "#ea580c", width: 1.8, dash: "3,3" },
      ], "ms");
      renderSvgLines("chart-ds-bw", series, [
        { key: "ds_write_mb_s", color: "#2563eb", width: 2.2 },
        { key: "ds_read_mb_s", color: "#16a34a", width: 2.2 },
      ], "M");
      renderSvgLines("chart-ds-lat", series, [
        { key: "ds_append_ms", color: "#2563eb", width: 2.0 },
        { key: "ds_read_ms", color: "#16a34a", width: 2.0 },
        { key: "ds_sync_ms", color: "#d97706", width: 2.2 },
        { key: "ds_delete_ms", color: "#9333ea", width: 1.8, dash: "5,3" },
      ], "ms");

      const opsBody = document.getElementById("met-ops-tbody");
      if (opsBody && d.meta_ops) {
        const mo = d.meta_ops;
        const cell = (q, ms) => `<td class="mono"><strong>${ms.toFixed(2)} ms</strong><br><span style="color:var(--text-muted);font-size:11px">${q.toFixed(1)} /s</span></td>`;
        opsBody.innerHTML = `<tr>
          ${cell(mo.create_qps, mo.create_ms)}
          ${cell(mo.commit_qps, mo.commit_ms)}
          ${cell(mo.get_qps, mo.get_ms)}
          ${cell(mo.del_qps, mo.del_ms)}
          ${cell(mo.rename_qps, mo.rename_ms)}
          ${cell(mo.restore_qps, mo.restore_ms)}
          ${cell(mo.list_qps, mo.list_ms)}
        </tr>`;
      }

      const dsBody = document.getElementById("met-ds-tbody");
      if (dsBody && Array.isArray(d.dservers) && d.dservers.length) {
        dsBody.innerHTML = d.dservers
          .map((n) => `<tr>
            <td class="mono"><strong>node${n.node_id}</strong> <span style="color:var(--text-muted);font-size:11px">(${n.rack} · ${n.disk_count}盘 · ${(n.rss_mb || 0).toFixed(0)} MiB)</span></td>
            <td class="mono" style="color:#2563eb;font-weight:600">${n.write_mb_s.toFixed(1)} MiB/s</td>
            <td class="mono" style="color:#16a34a;font-weight:600">${n.read_mb_s.toFixed(1)} MiB/s</td>
            <td class="mono">${n.append_qps.toFixed(0)}/s · <strong>${n.append_ms.toFixed(2)} ms</strong></td>
            <td class="mono">${n.read_qps.toFixed(0)}/s · <strong>${n.read_ms.toFixed(2)} ms</strong></td>
            <td class="mono">${n.sync_qps.toFixed(0)}/s · <strong>${n.sync_ms.toFixed(2)} ms</strong></td>
            <td class="mono">${n.create_ms.toFixed(2)} / ${n.seal_ms.toFixed(2)} ms</td>
            <td class="mono">${n.delete_qps.toFixed(0)}/s · ${n.delete_ms.toFixed(2)} ms</td>
          </tr>`)
          .join("");
      }

      const tbody = document.getElementById("met-shard-tbody");
      if (tbody && Array.isArray(d.shards)) {
        tbody.innerHTML = d.shards
          .map((s) => `<tr>
            <td class="mono"><strong>Shard ${s.shard_id}</strong></td>
            <td class="mono">${s.write_qps.toFixed(1)} /s</td>
            <td class="mono">${s.read_qps.toFixed(1)} /s</td>
            <td class="mono">${s.list_qps.toFixed(1)} /s</td>
            <td class="mono">${s.delete_qps.toFixed(1)} /s</td>
            <td class="mono">${s.raft_commit_ms.toFixed(2)} ms</td>
            <td class="mono">${s.active_blobs} / ${s.open_blobs} / ${s.trash_blobs}</td>
            <td class="mono">${s.write_ops} / ${s.read_ops} / ${s.err_ops}</td>
          </tr>`)
          .join("");
      }
    } catch (_) {}
  }

  init();
})();
