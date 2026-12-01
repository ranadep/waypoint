const $ = (id) => document.getElementById(id);
const STATUSES = ["all", "running", "waiting", "queued", "dead", "succeeded"];
let filter = "all", selected = null, lastOk = 0;

async function api(path, opts) {
  const r = await fetch(path, opts);
  if (!r.ok) throw new Error((await r.text()).trim() || r.statusText);
  return r.status === 204 ? null : r.json();
}

const ago = (t) => {
  const s = Math.max(0, Math.round((Date.now() - new Date(t)) / 1000));
  return s < 60 ? `${s}s ago` : s < 3600 ? `${Math.floor(s / 60)}m ago` : `${Math.floor(s / 3600)}h ago`;
};
const el = (tag, props = {}, ...kids) => { const n = Object.assign(document.createElement(tag), props); n.append(...kids); return n; };

function drawChart(series) {
  const max = Math.max(...series, 1), step = 300 / (series.length - 1);
  const pts = series.map((v, i) => `${(i * step).toFixed(1)} ${(96 - (v / max) * 88).toFixed(1)}`);
  $("line").setAttribute("d", "M" + pts.join(" L"));
  $("area").setAttribute("d", `M0 100 L${pts.join(" L")} L300 100 Z`);
  $("peak").textContent = `peak ${max === 1 && !series.some(Boolean) ? 0 : max} a minute`;
}

function renderStats(s) {
  $("n-queued").textContent = s.counts.queued;
  $("n-running").textContent = s.counts.running;
  $("n-waiting").textContent = s.counts.waiting;
  $("n-dead").textContent = s.failed_1h;
  drawChart(s.throughput);
  const ul = $("queues");
  ul.replaceChildren(...(s.queues.length ? s.queues : []).map((q) => {
    const li = el("li");
    const limit = q.max_running ? `${q.running} of ${q.max_running} running` : `${q.running} running, no limit`;
    li.append(el("div", {}, el("b", { textContent: q.name }), el("span", { className: "readout", textContent: `${q.depth} queued` })));
    li.append(el("span", { className: "small", textContent: limit }));
    if (q.max_running) { const m = el("div", { className: "meter" }, el("i")); m.firstChild.style.setProperty("--w", Math.min(100, (q.running / q.max_running) * 100) + "%"); li.append(m); }
    return li;
  }));
  if (!s.queues.length) ul.append(el("li", { className: "small", textContent: "Nothing queued or running." }));
}

function renderFilters(counts) {
  $("filters").replaceChildren(...STATUSES.map((s) => {
    const n = s === "all" ? Object.values(counts).reduce((a, b) => a + b, 0) : counts[s];
    const b = el("button", { textContent: `${s} ${n}`, type: "button" });
    b.setAttribute("aria-pressed", String(s === filter));
    b.onclick = () => { filter = s; refresh(); };
    return b;
  }));
}

function renderRows(jobs) {
  $("empty").hidden = jobs.length > 0;
  $("rows").replaceChildren(...jobs.map((j) => {
    const tr = el("tr", { tabIndex: 0 });
    tr.setAttribute("aria-selected", String(j.id === selected));
    const status = j.status === "waiting" && j.waiting_for ? `waiting, ${j.waiting_for}` : j.status;
    tr.append(
      el("td", { className: "num mono", textContent: `#${j.id}` }),
      el("td", { textContent: j.kind }),
      el("td", { className: "muted", textContent: j.queue }),
      el("td", { className: "st-" + j.status, textContent: status }),
      el("td", { className: "num", textContent: `${j.attempts} of ${j.max_attempts}` }),
      el("td", { className: "num muted", textContent: ago(j.updated_at) }),
    );
    const open = () => { selected = j.id; refresh(); };
    tr.onclick = open;
    tr.onkeydown = (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); open(); } };
    return tr;
  }));
}

async function renderDetail() {
  if (selected == null) return;
  let j;
  try { j = await api(`/jobs/${selected}`); } catch { return; }
  const d = $("detail");
  const kids = [el("span", { className: "readout", textContent: `${j.kind} on ${j.queue}` }), el("h2", { textContent: `job ${j.id}` })];
  kids.push(el("p", { className: "small", textContent: `${j.status}${j.waiting_for ? ", waiting for " + j.waiting_for : ""}, attempt ${j.attempts} of ${j.max_attempts}` }));
  if (j.last_error) kids.push(el("p", { className: "err", textContent: j.last_error }));

  const acts = el("div", { className: "detail__actions" });
  const act = (label, cls, path, body) => {
    const b = el("button", { className: "btn btn--small " + cls, textContent: label, type: "button" });
    b.onclick = async () => { b.disabled = true; try { await api(path, { method: "POST", body }); } catch (e) { alert(e.message); } refresh(); };
    acts.append(b);
  };
  if (j.status === "dead") act("retry once more", "btn--primary", `/jobs/${j.id}/retry`);
  if (j.waiting_for === "signal:approve") {
    act("approve", "btn--primary", `/jobs/${j.id}/signals/approve`, JSON.stringify({ approved: true }));
    act("reject", "btn--secondary", `/jobs/${j.id}/signals/approve`, JSON.stringify({ approved: false }));
  }
  if (acts.children.length) kids.push(acts);

  kids.push(el("span", { className: "readout", textContent: "saved steps" }));
  const t0 = j.steps.length ? new Date(j.steps[0].at) : null;
  const tl = el("ol", { className: "timeline" });
  j.steps.forEach((s) => {
    const off = ((new Date(s.at) - t0) / 1000).toFixed(1);
    tl.append(el("li", {}, el("span", { textContent: s.name }), el("span", { className: "readout", textContent: `+${off}s` }), el("pre", { textContent: JSON.stringify(s.output) })));
  });
  kids.push(j.steps.length ? tl : el("p", { className: "small", textContent: "No step has finished yet." }));
  d.replaceChildren(...kids);
}

async function refresh() {
  try {
    const [s, jobs] = await Promise.all([api("/stats"), api(`/jobs?limit=50${filter === "all" ? "" : "&status=" + filter}`)]);
    renderStats(s); renderFilters(s.counts); renderRows(jobs);
    lastOk = Date.now();
    await renderDetail();
  } catch { /* the pulse shows the stall */ }
}

setInterval(() => {
  const s = Math.round((Date.now() - lastOk) / 1000);
  $("pulse").textContent = lastOk ? (s < 6 ? "live" : `no answer for ${s}s`) : "connecting";
  $("pulse").className = "readout" + (lastOk && s < 6 ? " live" : "");
}, 1000);

const DEMOS = {
  plain: { fail_rate: 0.3 },
  approval: { fail_rate: 0.3, approval: true },
  fan: { fail_rate: 0.3, fan_out: 3 },
};
document.querySelectorAll("[data-demo]").forEach((b) => {
  b.onclick = async () => {
    const r = await api("/jobs", { method: "POST", body: JSON.stringify({ kind: "agent.demo", max_attempts: 5, payload: DEMOS[b.dataset.demo] }) });
    selected = r.id; refresh();
  };
});

refresh();
setInterval(refresh, 2000);
