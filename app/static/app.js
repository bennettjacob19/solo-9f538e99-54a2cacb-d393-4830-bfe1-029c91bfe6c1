(() => {
  const STATUS = {
    "in_flight": "在途",
    "admitted": "入账",
    "dropped": "丢弃",
    "failed": "失败",
    "timeout": "超时",
    "invalid": "无效",
  };
  const TARGET = { fixed: "固定目标", migrated: "迁移目标" };
  const SHARD = { old: "旧分片", new: "新分片" };

  const form = document.getElementById("config-form");
  const tbody = document.querySelector("#rounds tbody");
  const attemptsBox = document.getElementById("attempts");
  const takeoversBox = document.getElementById("takeovers");
  const summary = document.getElementById("summary");
  const warnBox = document.getElementById("warnings");

  function fmtMs(ms) {
    if (ms == null) return "—";
    return `${ms.toFixed(0)} ms`;
  }

  function attemptCell(target, round, showSlot) {
    const t = round.targets[target];
    if (t.sample) {
      const a = t.sample;
      return `<strong class="ok">${a.source}</strong><br><span class="muted">demo_seq=${a.value}${showSlot && !round.fixed_slot_used ? " · 名额未用" : ""}</span>`;
    }
    if (t.inflight > 0) return `<em class="wait">在途 ${t.inflight}</em>`;
    if (showSlot && !round.fixed_slot_used) return `<strong class="bad">缺样</strong><br><span class="muted">本挂旧分片，名额未用</span>`;
    return `<strong class="bad">缺样</strong>`;
  }

  function durationCell(round) {
    const base = fmtMs(round.duration_ms);
    return round.in_flight > 0 ? `${base} <em class="wait">(未完成)</em>` : base;
  }

  function render(state) {
    // summary
    const missingRounds = state.rounds
      .filter(r => Object.values(r.targets).some(t => t.missing))
      .map(r => `第 ${r.round} 轮`);
    summary.innerHTML = `
      <div class="card"><span class="k">当前配置</span>
        <span>上限 ${state.config.cap} / 超时 ${state.config.timeout_s}s / 旧分片最后轮次 ${state.config.old_last_round}</span></div>
      <div class="card"><span class="k">接管轮次</span>
        <span>${state.takeover_round ?? "未接管"}</span></div>
      <div class="card"><span class="k">累计实发</span><span>${state.totals.dispatched}</span></div>
      <div class="card"><span class="k">缺样目标轮次</span>
        <span>${missingRounds.length ? missingRounds.join("、") : "无"}</span></div>
      <div class="card"><span class="k">在途</span><span>${state.totals.inflight}</span></div>
      ${state.diagnostics && state.diagnostics.old_last_send_round != null
        ? `<div class="card"><span class="k">旧分片最后实发轮次</span><span>${state.diagnostics.old_last_send_round}</span></div>` : ""}`;
    warnBox.innerHTML = (state.diagnostics?.warnings || []).map(w => `<li>${w}</li>`).join("");

    // table rows (newest last)
    tbody.innerHTML = state.rounds.map(r => `
      <tr class="${r.takeover ? "takeover" : ""}">
        <td>${r.round}</td>
        <td>${r.cap} / <strong>${r.dispatched}</strong>${r.unused_slots ? `<br><span class="muted">空额 ${r.unused_slots}</span>` : ""}</td>
        <td><span class="pill old">旧 ${r.by_shard.old}</span> <span class="pill new">新 ${r.by_shard.new}</span></td>
        <td>${attemptCell("fixed", r, true)}</td>
        <td>${attemptCell("migrated", r)}</td>
        <td>${Object.entries(r.targets).filter(([, t]) => t.missing).map(([k]) => TARGET[k] || k).join("、") || "<span class='muted'>—</span>"}</td>
        <td>${durationCell(r)}</td>
        <td>${r.takeover ? "是" : "<span class='muted'>—</span>"}</td>
        <td>${r.in_flight}</td>
      </tr>`).join("") || `<tr><td colspan="9" class="muted">还没有轮次，点“发起下一轮”。</td></tr>`;

    attemptsBox.innerHTML = state.rounds.map(r => {
      const rows = [];
      for (const [name, t] of Object.entries(r.targets)) {
        for (const a of t.attempts) {
          rows.push(`<tr>
            <td>${a.round}</td>
            <td>${TARGET[a.target] || a.target}</td>
            <td>${SHARD[a.shard] || a.shard}</td>
            <td><span class="status ${a.status}">${STATUS[a.status] || a.status}</span>${a.reason ? `<br><span class="muted">${a.reason}</span>` : ""}</td>
            <td>${a.http_status ?? "—"}</td>
            <td>${a.seq ?? "—"}</td>
            <td>${fmtMs(a.duration_ms)}</td>
          </tr>`);
        }
      }
      if (!rows.length) return "";
      return `<h3>第 ${r.round} 轮 <span class="muted">（上限 ${r.cap}，固定保留 1，共享名额 ${r.shared_cap}）</span></h3>
        <table class="attempts">
          <thead><tr><th>轮次</th><th>目标</th><th>分片</th><th>结果</th><th>HTTP</th><th>样本 seq</th><th>用时</th></tr></thead>
          <tbody>${rows.join("")}</tbody>
        </table>`;
    }).join("") || `<p class="muted">暂无请求。</p>`;

    takeoversBox.innerHTML = state.takeover_events.map(e =>
      `<li>第 ${e.round} 轮由新分片样本 <strong>new#${e.seq}</strong> 触发接管；此后旧分片不再抓迁移目标，迟到回包不入账。</li>`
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
