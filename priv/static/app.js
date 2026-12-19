const state = {
  tab: "overview",
  topics: [],
  groups: [],
  dlq: [],
  hooksCatalog: [],
  liveFeed: [],
  stats: {},
  config: {},
};

const TITLES = {
  overview: ["Overview", "Live broker telemetry, WAL durability & topic partitions"],
  topics: ["Topics & Hooks", "Manage partitioned topics, log compaction, and transform plugins"],
  messages: ["Messages", "Inspect & search persisted partition events"],
  groups: ["Consumer Groups", "Track committed offsets and partition lag"],
  dlq: ["Dead Letter Queue", "Inspect failed events, replay, or purge"],
};

async function api(path, opts = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...opts,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || `Request failed (${res.status})`);
  return data;
}

function toast(msg, isError = false) {
  const el = document.createElement("div");
  el.className = `toast${isError ? " error" : ""}`;
  el.textContent = msg;
  document.getElementById("toast-container").appendChild(el);
  setTimeout(() => el.remove(), 3500);
}

function esc(str) {
  return String(str ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

function fmtTime(ms) {
  if (!ms) return "-";
  return new Date(ms).toLocaleTimeString();
}

function switchTab(tab) {
  state.tab = tab;
  document.querySelectorAll(".nav-item").forEach((b) => b.classList.toggle("active", b.dataset.tab === tab));
  document.querySelectorAll(".tab-panel").forEach((p) => p.classList.toggle("active", p.id === `tab-${tab}`));
  const [title, sub] = TITLES[tab] || TITLES.overview;
  document.getElementById("page-title").textContent = title;
  document.getElementById("page-subtitle").textContent = sub;
  if (tab === "messages") fetchMessages();
}

function renderStats() {
  const s = state.stats;
  document.getElementById("kpi-total").textContent = (s.total_messages ?? 0).toLocaleString();
  document.getElementById("kpi-produced").textContent = `${s.total_produced ?? 0} produced this session`;
  document.getElementById("kpi-rps").innerHTML = `${s.current_rps ?? 0} <small>msg/s</small>`;
  document.getElementById("kpi-topics").textContent = `${s.topic_count ?? 0} / ${s.group_count ?? 0}`;
  document.getElementById("kpi-dlq").textContent = `${s.dlq_count ?? 0} in DLQ`;
  document.getElementById("kpi-memory").textContent = `${s.memory_mb ?? 0} MB`;
  document.getElementById("kpi-runtime").textContent = `Elixir ${s.elixir_version ?? ""} / OTP ${s.otp_release ?? ""}`;
  renderSparkline(s.throughput_history || []);
}

function renderSparkline(values) {
  const svg = document.getElementById("sparkline");
  if (!values.length) { svg.innerHTML = ""; return; }
  const w = 600, h = 140, pad = 10;
  const max = Math.max(1, ...values);
  const step = (w - pad * 2) / Math.max(1, values.length - 1);
  const pts = values.map((v, i) => {
    const x = pad + i * step;
    const y = h - pad - (v / max) * (h - pad * 2);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });
  const area = `${pad},${h - pad} ${pts.join(" ")} ${w - pad},${h - pad}`;
  svg.innerHTML = `
    <polygon points="${area}" fill="rgba(94,234,212,0.14)" />
    <polyline points="${pts.join(" ")}" fill="none" stroke="var(--accent)" stroke-width="2.5" stroke-linejoin="round" />
  `;
}

function renderTopics() {
  const ov = document.getElementById("overview-topics");
  const list = document.getElementById("topics-list");
  const maxMsg = Math.max(1, ...state.topics.map((t) => t.total_messages || 0));

  ov.innerHTML = state.topics.length
    ? state.topics.map((t) => `
        <div class="bar-row">
          <div class="bar-meta"><span><strong>${esc(t.name)}</strong> (${t.partition_count}p)</span><span>${t.total_messages} msgs</span></div>
          <div class="bar-track"><div class="bar-fill" style="width:${Math.max(4, (t.total_messages / maxMsg) * 100)}%"></div></div>
        </div>
      `).join("")
    : `<div class="empty">No topics yet.</div>`;

  list.innerHTML = state.topics.length
    ? state.topics.map((t) => `
        <div class="item-card">
          <div class="item-head">
            <strong>${esc(t.name)}</strong>
            <span class="badge">${t.partition_count} partitions · ${t.total_messages} msgs</span>
          </div>
          <div class="hooks-row">
            ${state.hooksCatalog.map((h) => {
              const on = (t.hooks || []).includes(h.id);
              return `<button class="hook-chip ${on ? "on" : ""}" data-hook-topic="${esc(t.name)}" data-hook-id="${esc(h.id)}" title="${esc(h.description)}">${esc(h.name)}</button>`;
            }).join("")}
          </div>
          <div style="display:flex;gap:6px;">
            <button class="btn btn-sm" data-compact="${esc(t.name)}">Compact WAL</button>
            <button class="btn btn-danger btn-sm" data-delete-topic="${esc(t.name)}">Delete</button>
          </div>
        </div>
      `).join("")
    : `<div class="empty">Create a topic above to get started.</div>`;

  // Sync selects
  ["msg-topic-select", "new-group-topic", "pub-topic"].forEach((id) => {
    const sel = document.getElementById(id);
    if (!sel) return;
    const prev = sel.value;
    sel.innerHTML = state.topics.map((t) => `<option value="${esc(t.name)}">${esc(t.name)}</option>`).join("");
    if (prev && state.topics.some((t) => t.name === prev)) sel.value = prev;
  });
}

function renderGroups() {
  const el = document.getElementById("groups-list");
  el.innerHTML = state.groups.length
    ? state.groups.map((g) => `
        <div class="item-card">
          <div class="item-head">
            <strong>${esc(g.name)}</strong>
            <span class="badge">lag: ${g.total_lag}</span>
          </div>
          <div class="muted" style="font-size:12px;">Topic: <strong>${esc(g.topic)}</strong></div>
          <div class="mono" style="font-size:11px;">
            ${(g.partition_lag || []).map((p) => `P${p.partition}: ${p.committed}/${p.latest} (lag ${p.lag})`).join(" · ")}
          </div>
          <div style="display:flex;gap:6px;">
            <button class="btn btn-sm" data-reset-group="${esc(g.name)}" data-pos="latest">Catch up</button>
            <button class="btn btn-sm" data-reset-group="${esc(g.name)}" data-pos="earliest">Replay all</button>
            <button class="btn btn-danger btn-sm" data-delete-group="${esc(g.name)}">Delete</button>
          </div>
        </div>
      `).join("")
    : `<div class="empty">No consumer groups configured.</div>`;
}

function renderDLQ() {
  const tbody = document.getElementById("dlq-body");
  tbody.innerHTML = state.dlq.length
    ? state.dlq.map((e) => `
        <tr>
          <td class="mono">${esc(e.id)}</td>
          <td>${esc(e.topic)}</td>
          <td style="color:var(--danger)">${esc(e.reason)}</td>
          <td class="mono">${esc(JSON.stringify(e.payload))}</td>
          <td>${e.attempts}</td>
          <td><button class="btn btn-primary btn-sm" data-replay="${esc(e.id)}">Replay</button></td>
        </tr>
      `).join("")
    : `<tr><td colspan="6" class="empty">Dead Letter Queue is clean.</td></tr>`;
}

function renderLiveFeed() {
  const tbody = document.getElementById("live-feed-body");
  tbody.innerHTML = state.liveFeed.length
    ? state.liveFeed.map((m) => `
        <tr>
          <td><strong>${esc(m.topic)}</strong></td>
          <td>P${m.partition}</td>
          <td class="mono">#${m.offset}</td>
          <td class="mono">${esc(m.key || "-")}</td>
          <td class="mono">${esc(JSON.stringify(m.payload))}</td>
          <td class="muted">${fmtTime(m.timestamp_ms)}</td>
        </tr>
      `).join("")
    : `<tr><td colspan="6" class="empty">Waiting for live events...</td></tr>`;
}

async function fetchMessages() {
  const topic = document.getElementById("msg-topic-select").value;
  if (!topic) return;
  const q = document.getElementById("msg-search").value.trim();
  const tbody = document.getElementById("messages-body");
  try {
    const data = await api(`/api/topics/${encodeURIComponent(topic)}/messages?limit=60&q=${encodeURIComponent(q)}`);
    tbody.innerHTML = data.messages.length
      ? data.messages.map((m) => `
          <tr>
            <td>P${m.partition}</td>
            <td class="mono">#${m.offset}</td>
            <td class="mono">${esc(m.key || "-")}</td>
            <td class="mono">${esc(JSON.stringify(m.payload))}</td>
            <td class="mono muted">${esc(JSON.stringify(m.headers || {}))}</td>
            <td class="muted">${fmtTime(m.timestamp_ms)}</td>
          </tr>
        `).join("")
      : `<tr><td colspan="6" class="empty">No matching messages found.</td></tr>`;
  } catch (err) {
    toast(err.message, true);
  }
}

async function refreshAll() {
  try {
    const [stats, topics, groups, dlq, hooks, cfg] = await Promise.all([
      api("/api/stats"),
      api("/api/topics"),
      api("/api/groups"),
      api("/api/dlq"),
      api("/api/hooks"),
      api("/api/config"),
    ]);
    state.stats = stats;
    state.topics = topics.topics || [];
    state.groups = groups.groups || [];
    state.dlq = dlq.entries || [];
    state.hooksCatalog = hooks.hooks || [];
    state.config = cfg;

    document.documentElement.dataset.theme = cfg.theme || "obsidian";
    document.getElementById("theme-select").value = cfg.theme || "obsidian";
    document.getElementById("demo-toggle").checked = cfg.demo_enabled !== false;

    renderStats();
    renderTopics();
    renderGroups();
    renderDLQ();
    if (state.tab === "messages") fetchMessages();
  } catch (err) {
    toast(err.message, true);
  }
}

function connectSSE() {
  const pill = document.getElementById("live-status");
  const text = document.getElementById("live-text");
  const es = new EventSource("/api/stream");

  es.onopen = () => {
    pill.classList.add("connected");
    text.textContent = "Live SSE Stream";
  };

  es.onerror = () => {
    pill.classList.remove("connected");
    text.textContent = "Reconnecting...";
  };

  es.addEventListener("message", (e) => {
    try {
      const msg = JSON.parse(e.data);
      state.liveFeed.unshift(msg);
      if (state.liveFeed.length > 25) state.liveFeed.pop();
      renderLiveFeed();
    } catch (_) {}
  });
}

// Event bindings
document.querySelectorAll(".nav-item").forEach((btn) =>
  btn.addEventListener("click", () => switchTab(btn.dataset.tab))
);
document.querySelectorAll("[data-goto]").forEach((btn) =>
  btn.addEventListener("click", () => switchTab(btn.dataset.goto))
);
document.querySelectorAll("[data-close]").forEach((btn) =>
  btn.addEventListener("click", () => document.getElementById(btn.dataset.close).classList.add("hidden"))
);

document.getElementById("refresh-btn").addEventListener("click", () => refreshAll());
document.getElementById("publish-open-btn").addEventListener("click", () =>
  document.getElementById("publish-modal").classList.remove("hidden")
);
document.getElementById("help-btn").addEventListener("click", () =>
  document.getElementById("help-modal").classList.remove("hidden")
);
document.getElementById("msg-refresh-btn").addEventListener("click", fetchMessages);
document.getElementById("msg-topic-select").addEventListener("change", fetchMessages);
document.getElementById("msg-search").addEventListener("input", fetchMessages);

document.getElementById("theme-select").addEventListener("change", async (e) => {
  const theme = e.target.value;
  document.documentElement.dataset.theme = theme;
  await api("/api/config", { method: "POST", body: JSON.stringify({ theme }) }).catch(() => {});
});

document.getElementById("demo-toggle").addEventListener("change", async (e) => {
  const demo_enabled = e.target.checked;
  await api("/api/config", { method: "POST", body: JSON.stringify({ demo_enabled }) });
  toast(demo_enabled ? "Demo event stream resumed" : "Demo event stream paused");
});

document.getElementById("create-topic-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const name = document.getElementById("new-topic-name").value.trim();
  const partitions = Number(document.getElementById("new-topic-partitions").value);
  try {
    await api("/api/topics", { method: "POST", body: JSON.stringify({ name, partitions }) });
    document.getElementById("new-topic-name").value = "";
    toast(`Created topic '${name}'`);
    refreshAll();
  } catch (err) {
    toast(err.message, true);
  }
});

document.getElementById("create-group-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const name = document.getElementById("new-group-name").value.trim();
  const topic = document.getElementById("new-group-topic").value;
  try {
    await api("/api/groups", { method: "POST", body: JSON.stringify({ name, topic }) });
    document.getElementById("new-group-name").value = "";
    toast(`Created consumer group '${name}'`);
    refreshAll();
  } catch (err) {
    toast(err.message, true);
  }
});

document.getElementById("publish-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const topic = document.getElementById("pub-topic").value;
  const key = document.getElementById("pub-key").value.trim();
  const raw = document.getElementById("pub-payload").value;
  let payload;
  try {
    payload = JSON.parse(raw);
  } catch (_) {
    return toast("Payload must be valid JSON", true);
  }
  try {
    const msg = await api(`/api/topics/${encodeURIComponent(topic)}/messages`, {
      method: "POST",
      body: JSON.stringify({ key, payload }),
    });
    document.getElementById("publish-modal").classList.add("hidden");
    toast(`Published to ${topic} P${msg.partition} #${msg.offset}`);
    refreshAll();
  } catch (err) {
    toast(err.message, true);
  }
});

document.getElementById("purge-dlq-btn").addEventListener("click", async () => {
  await api("/api/dlq", { method: "DELETE" });
  toast("DLQ purged");
  refreshAll();
});

document.addEventListener("click", async (e) => {
  const t = e.target;
  try {
    if (t.dataset.hookTopic) {
      const topic = state.topics.find((x) => x.name === t.dataset.hookTopic);
      const id = t.dataset.hookId;
      const cur = new Set(topic.hooks || []);
      cur.has(id) ? cur.delete(id) : cur.add(id);
      await api(`/api/topics/${encodeURIComponent(topic.name)}/hooks`, {
        method: "POST",
        body: JSON.stringify({ hooks: [...cur] }),
      });
      toast(`Updated hooks for ${topic.name}`);
      refreshAll();
    } else if (t.dataset.compact) {
      const res = await api(`/api/topics/${encodeURIComponent(t.dataset.compact)}/compact`, { method: "POST" });
      toast(`Compacted ${res.topic}: removed ${res.removed} duplicate(s)`);
      refreshAll();
    } else if (t.dataset.deleteTopic) {
      await api(`/api/topics/${encodeURIComponent(t.dataset.deleteTopic)}`, { method: "DELETE" });
      toast(`Deleted topic '${t.dataset.deleteTopic}'`);
      refreshAll();
    } else if (t.dataset.resetGroup) {
      await api(`/api/groups/${encodeURIComponent(t.dataset.resetGroup)}/reset`, {
        method: "POST",
        body: JSON.stringify({ position: t.dataset.pos }),
      });
      toast(`Reset group '${t.dataset.resetGroup}' to ${t.dataset.pos}`);
      refreshAll();
    } else if (t.dataset.deleteGroup) {
      await api(`/api/groups/${encodeURIComponent(t.dataset.deleteGroup)}`, { method: "DELETE" });
      toast(`Deleted group '${t.dataset.deleteGroup}'`);
      refreshAll();
    } else if (t.dataset.replay) {
      const msg = await api(`/api/dlq/${encodeURIComponent(t.dataset.replay)}/replay`, { method: "POST" });
      toast(`Replayed DLQ entry to ${msg.topic} P${msg.partition} #${msg.offset}`);
      refreshAll();
    }
  } catch (err) {
    toast(err.message, true);
  }
});

// Keyboard shortcuts
document.addEventListener("keydown", (e) => {
  const tag = (e.target.tagName || "").toLowerCase();
  const inInput = tag === "input" || tag === "textarea" || tag === "select";
  if (e.key === "Escape") {
    document.querySelectorAll(".modal-backdrop").forEach((m) => m.classList.add("hidden"));
    return;
  }
  if (inInput) return;
  if (e.key === "?") document.getElementById("help-modal").classList.toggle("hidden");
  else if (e.key === "p") document.getElementById("publish-modal").classList.remove("hidden");
  else if (e.key === "r") { refreshAll(); toast("Refreshed"); }
  else if (e.key === "/") { e.preventDefault(); switchTab("messages"); document.getElementById("msg-search").focus(); }
  else if (["1", "2", "3", "4", "5"].includes(e.key)) {
    switchTab(["overview", "topics", "messages", "groups", "dlq"][Number(e.key) - 1]);
  }
});

refreshAll();
connectSSE();
setInterval(refreshAll, 2500);
