(() => {
  const STATUS = {
    "in_flight": "在途",
    "admitted": "入账",
    "dropped": "丢弃",
    "failed": "失败",
    "timeout": "超时",
    "invalid": "无效",
    "ok": "成功",
  };
  const TARGET = { fixed: "固定目标", migrated: "迁移目标" };
  const SHARD = { old: "旧分片", new: "新分片" };
  const BATCH_MODE = { fast: "正常", slow: "批内慢", fail: "批内失败" };

  const form = document.getElementById("config-form");
  const tbody = document.querySelector("#rounds tbody");
  const dispatchesBox = document.getElementById("dispatches");
  const attemptsBox = document.getElementById("attempts");
  const takeoversBox = document.getElementById("takeovers");
  const summary = document.getElementById("summary");
  const warnBox = document.getElementById("warnings");

  function esc(s) {
    return String(s == null ? "" : s)
      .replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;");
  }

  function fmtMs(ms) {
    if (ms == null) return "—";
    return `${Number(ms).toFixed(0)} ms`;
  }

  function admissionText(sample) {
    if (!sample || sample.admitted_elapsed_ms == null) return "";
    return `入账于开轮 +${Number(sample.admitted_elapsed_ms).toFixed(0)}ms`;
  }

  function sourceCell(target, r) {
    const t = r.targets[target];
    if (t.sample) {
      const a = t.sample;
      const batchTag = a.batched
        ? ` <span class="pill batch" title="与另一目标合并为同一个 HTTP 请求">批次#${a.dispatch_id}</span>`
        : "";
      const unusedTag = target === "fixed" && !r.fixed_slot_used
        ? " · 名额未用" : "";
      return `<strong class="ok">${esc(a.source)}</strong>${batchTag}
        <br><span class="muted">${esc(admissionText(a))} · demo_seq=${esc(a.value)}${unusedTag}</span>`;
    }
    if (t.inflight > 0) return `<em class="wait">在途 ${t.inflight} 项</em>`;
    if (target === "fixed" && !r.fixed_slot_used)
      return `<strong class="bad">缺样</strong><br><span class="muted">本挂旧分片，保留名额未用</span>`;
    return `<strong class="bad">缺样</strong>`;
  }

  function durationCell(round) {
    const base = fmtMs(round.duration_ms);
    return round.in_flight > 0 ? `${base} <em class="wait">(未完成)</em>` : base;
  }

  function itemChip(item) {
    const label = TARGET[item.target] || item.target;
    const seq = item.seq ? ` #${esc(item.seq)}` : "";
    const when = item.admitted_elapsed_ms != null
      ? ` +${Number(item.admitted_elapsed_ms).toFixed(0)}ms` : "";
    const title = item.reason ? ` title="${esc(item.reason)}"` : "";
    return `<span class="status ${item.status}"${title}>${esc(label)} ${STATUS[item.status] || item.status}${seq}${when}</span>`;
  }

  function renderDispatches(state) {
    const blocks = state.rounds.map(r => {
      if (!r.dispatches.length) return "";
      const rows = r.dispatches.map(d => `
        <tr>
          <td>#${d.id}</td>
          <td><span class="pill ${d.shard}">${SHARD[d.shard] || d.shard}</span></td>
          <td><code>${esc(d.path)}</code>${d.kind === "batch" ? ' <span class="pill batch">合并批次</span>' : ""}</td>
          <td>${d.targets.map(t => TARGET[t] || t).join(" + ")}</td>
          <td><span class="status ${d.status}">${STATUS[d.status] || d.status}</span>${d.reason ? `<br><span class="muted">${esc(d.reason)}</span>` : ""}</td>
          <td>${d.http_status ?? "—"}</td>
          <td>${fmtMs(d.duration_ms)}</td>
          <td>${(d.items || []).map(itemChip).join(" ") || "<span class='muted'>—</span>"}</td>
        </tr>`).join("");
      return `<h3>第 ${r.round} 轮 <span class="muted">（上限 ${r.cap}，实发 ${r.dispatched} 次 HTTP 请求；固定保留 1，共享名额 ${r.shared_cap}）</span></h3>
        <table class="attempts dispatch-table">
          <thead><tr><th>请求</th><th>分片</th><th>端点</th><th>覆盖目标</th><th>请求结果</th><th>HTTP</th><th>用时</th><th>批内逐项判定 / 入账时刻</th></tr></thead>
          <tbody>${rows}</tbody>
        </table>`;
    }).join("");
    dispatchesBox.innerHTML = blocks || `<p class="muted">暂无请求。</p>`;
  }

  function renderAttempts(state) {
    attemptsBox.innerHTML = state.rounds.map(r => {
      const rows = [];
      for (const [name, t] of Object.entries(r.targets)) {
        for (const a of t.attempts) {
          rows.push(`<tr>
            <td>${a.round}</td>
            <td>${TARGET[a.target] || a.target}</td>
            <td>${SHARD[a.shard] || a.shard}</td>
            <td>${a.batched ? `批次#${a.dispatch_id}` : "单请求"}</td>
            <td><span class="status ${a.status}">${STATUS[a.status] || a.status}</span>${a.reason ? `<br><span class="muted">${esc(a.reason)}</span>` : ""}</td>
            <td>${a.http_status ?? "—"}</td>
            <td>${a.seq ?? "—"}</td>
            <td>${fmtMs(a.duration_ms)}</td>
            <td>${a.admitted_elapsed_ms != null ? `+${Number(a.admitted_elapsed_ms).toFixed(0)} ms` : "—"}</td>
          </tr>`);
        }
      }
      if (!rows.length) return "";
      return `<h3>第 ${r.round} 轮 <span class="muted">（每个目标一条判定记录；同批次两条记录共享请求号）</span></h3>
        <table class="attempts">
          <thead><tr><th>轮次</th><th>目标</th><th>分片</th><th>请求归属</th><th>结果</th><th>HTTP</th><th>项用时</th><th>入账时刻(开轮后)</th></tr></thead>
          <tbody>${rows.join("")}</tbody>
        </table>`;
    }).join("") || `<p class="muted">暂无请求。</p>`;
  }

  function render(state) {
    const cfg = state.config;
    const missingRounds = state.rounds
      .filter(r => Object.values(r.targets).some(t => t.missing))
      .map(r => `第 ${r.round} 轮`);
    const batchItemDesc = cfg.batch_migrated_mode !== "fast"
      ? ` / 批内迁移 ${BATCH_MODE[cfg.batch_migrated_mode] || cfg.batch_migrated_mode}${cfg.batch_migrated_slow_ms ? ` ${cfg.batch_migrated_slow_ms}ms` : ""}`
      : "";
    summary.innerHTML = `
      <div class="card"><span class="k">当前配置</span>
        <span>上限 ${cfg.cap} / 超时 ${cfg.timeout_s}s / 旧分片最后轮次 ${cfg.old_last_round}${batchItemDesc}</span></div>
      <div class="card"><span class="k">接管轮次</span>
        <span>${state.takeover_round ?? "未接管"}</span></div>
      <div class="card"><span class="k">累计实发 HTTP 请求</span><span>${state.totals.dispatched}
        <span class="muted small">（其中合并批次 ${state.totals.batch_dispatched}）</span></span></div>
      <div class="card"><span class="k">缺样目标轮次</span>
        <span>${missingRounds.length ? missingRounds.join("、") : "无"}</span></div>
      <div class="card"><span class="k">在途请求</span><span>${state.totals.inflight}</span></div>
      ${state.diagnostics && state.diagnostics.old_last_send_round != null
        ? `<div class="card"><span class="k">旧分片最后实发轮次</span><span>${state.diagnostics.old_last_send_round}</span></div>` : ""}`;
    warnBox.innerHTML = (state.diagnostics?.warnings || []).map(w => `<li>${esc(w)}</li>`).join("");

    tbody.innerHTML = state.rounds.map(r => `
      <tr class="${r.takeover ? "takeover" : ""}">
        <td>${r.round}</td>
        <td>${r.cap} / <strong>${r.dispatched}</strong>${r.unused_slots ? `<br><span class="muted">空额 ${r.unused_slots}</span>` : ""}${r.batch_count ? `<br><span class="pill batch">合并批次×${r.batch_count}</span>` : ""}</td>
        <td><span class="pill old">旧 ${r.by_shard.old}</span> <span class="pill new">新 ${r.by_shard.new}</span></td>
        <td>${sourceCell("fixed", r)}</td>
        <td>${sourceCell("migrated", r)}</td>
        <td>${Object.entries(r.targets).filter(([, t]) => t.missing).map(([k]) => TARGET[k] || k).join("、") || "<span class='muted'>—</span>"}</td>
        <td>${durationCell(r)}</td>
        <td>${r.takeover ? "是" : "<span class='muted'>—</span>"}</td>
        <td>${r.in_flight}</td>
      </tr>`).join("") || `<tr><td colspan="9" class="muted">还没有轮次，点“发起下一轮”。</td></tr>`;

    renderDispatches(state);
    renderAttempts(state);

    takeoversBox.innerHTML = state.takeover_events.map(e =>
      `<li>第 ${e.round} 轮由新分片样本 <strong>new#${esc(e.seq)}</strong> 触发接管；此后旧批次不再携带迁移目标，在途旧批次的迁移项迟到即丢弃，同批固定项仍入账。</li>`
    ).join("") || `<li class="muted">尚未接管。</li>`;
  }

  async function refresh() {
    try {
      const res = await fetch("/api/state", { cache: "no-store" });
      render(await res.json());
    } catch (err) {
      console.error(err);
    }
  }

  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const data = Object.fromEntries(new FormData(form).entries());
    const res = await fetch("/api/config", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(data),
    });
    const body = await res.json();
    if (!res.ok) {
      alert(body.error || "配置无效");
      return;
    }
    render(body);
  });

  document.getElementById("next-round").addEventListener("click", async () => {
    // Always allowed: an earlier round with requests still in flight does not
    // block the next round.
    const res = await fetch("/api/round", { method: "POST" });
    render(await res.json());
  });

  refresh();
  setInterval(refresh, 300);
})();
