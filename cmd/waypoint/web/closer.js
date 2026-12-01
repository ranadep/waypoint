// Each scene is a console of named cells plus a script of frames. A frame
// sets cells to a state and says one line; the loop replays it forever.
const STEP = 1000, HOLD = 2200;
const steps = (n) => Array.from({ length: n }, (_, i) => [`s${i + 1}`, `step ${i + 1}`]);
const SCENES = {
  crash: {
    cells: [["w", "worker"], ...steps(5)],
    frames: [
      ["a claims the job, attempt 1", { w: ["run", "worker a"], s1: ["run", "running"] }],
      ["", { s1: ["done", "saved"], s2: ["run", "running"] }],
      ["", { s2: ["done", "saved"], s3: ["run", "running"] }],
      ["worker a dies mid-step and stops renewing its lease", { w: ["dead", "worker a died"], s3: ["dead", "interrupted"] }],
      ["15 seconds later the lease expires and worker b claims it", { w: ["run", "worker b, attempt 2"], s3: ["wait", "waiting"] }],
      ["steps 1 and 2 are read back from postgres, not run", { s1: ["kept", "read back"], s2: ["kept", "read back"] }],
      ["", { s3: ["run", "running"] }],
      ["", { s3: ["done", "saved"], s4: ["run", "running"] }],
      ["", { s4: ["done", "saved"], s5: ["run", "running"] }],
      ["finished. the work before the crash was not repeated", { s5: ["done", "saved"], w: ["done", "job succeeded"] }],
    ],
  },
  pause: {
    cells: [["w", "worker"], ["s1", "step 1"], ["s2", "step 2"], ["g", "approval"], ["s3", "step 3"]],
    frames: [
      ["the agent drafts a plan", { w: ["run", "worker a"], s1: ["run", "running"] }],
      ["", { s1: ["done", "saved"], s2: ["run", "running"] }],
      ["", { s2: ["done", "saved"], g: ["wait", "asking a human"] }],
      ["the job parks as waiting and gives its worker back", { w: ["idle", "free, holds nothing"], g: ["wait", "waiting for approve"] }],
      ["a human posts to /jobs/42/signals/approve", { g: ["done", "approved"] }],
      ["the job wakes, finished steps replay, and it carries on", { w: ["run", "worker b, attempt 2"], s1: ["kept", "read back"], s2: ["kept", "read back"], s3: ["run", "running"] }],
      ["", { s3: ["done", "saved"], w: ["done", "job succeeded"] }],
    ],
  },
  fan: {
    cells: [["p", "parent"], ["c1", "sub-agent 1"], ["c2", "sub-agent 2"], ["c3", "sub-agent 3"]],
    frames: [
      ["the parent enqueues three children with keys derived from its own id", { p: ["run", "fanning out"], c1: ["wait", "queued"], c2: ["wait", "queued"], c3: ["wait", "queued"] }],
      ["then it parks until every child has finished", { p: ["wait", "waiting for children"], c1: ["run", "running"], c2: ["run", "running"], c3: ["run", "running"] }],
      ["", { c2: ["done", "succeeded"] }],
      ["", { c1: ["dead", "failed, retrying"] }],
      ["a failed child retries on its own; the parent keeps waiting", { c1: ["run", "attempt 2"], c3: ["done", "succeeded"] }],
      ["", { c1: ["done", "succeeded"] }],
      ["the last child to finish wakes the parent", { p: ["run", "woken, all three done"] }],
      ["", { p: ["done", "job succeeded"] }],
    ],
  },
  cron: {
    cells: [["c", "schedule"], ["a", "instance a"], ["b", "instance b"], ["j", "job"]],
    frames: [
      ["a schedule row holds the next time it is due", { c: ["wait", "*/5 * * * *, due 12:05"] }],
      ["12:05. both instances' sweepers see it due", { a: ["run", "sees it"], b: ["run", "sees it"] }],
      ["a locks the row; b skips it instead of waiting", { a: ["run", "locks the row"], b: ["idle", "row locked, skipped"] }],
      ["one transaction enqueues the job and moves the next run to 12:10", { a: ["done", "committed"], j: ["run", "queued"], c: ["done", "due 12:10"] }],
      ["it fires exactly once, and missed runs after an outage fire once", { j: ["done", "ran once"] }],
    ],
  },
  limit: {
    cells: [["q", "queue limit"], ...steps(4).map(([k, n]) => [k, n.replace("step", "job")])],
    frames: [
      ["the queue allows two running jobs at a time", { q: ["wait", "max_running 2"], s1: ["wait", "queued"], s2: ["wait", "queued"], s3: ["wait", "queued"], s4: ["wait", "queued"] }],
      ["workers claim two and leave the rest", { s1: ["run", "running"], s2: ["run", "running"] }],
      ["", { s1: ["done", "succeeded"] }],
      ["the next claim sees the freed slot", { s3: ["run", "running"] }],
      ["", { s2: ["done", "succeeded"] }],
      ["", { s4: ["run", "running"] }],
      ["never more than two at once, across every worker", { s3: ["done", "succeeded"], s4: ["done", "succeeded"] }],
    ],
  },
};

const root = document.querySelector("[data-closer]");
if (root) {
  const stage = root.querySelector("[data-stage]"), say = root.querySelector("[data-say]");
  const buttons = [...root.querySelectorAll("[data-scene]")], toggle = root.querySelector("[data-toggle]");
  const still = matchMedia("(prefers-reduced-motion: reduce)").matches;
  let scene, cells, frame, timer, playing = !still, visible = false;

  const apply = (i) => {
    const [text, set] = SCENES[scene].frames[i];
    for (const [k, [state, label]] of Object.entries(set)) {
      cells[k].dataset.state = state;
      cells[k].lastChild.textContent = label;
    }
    if (text) say.textContent = text;
  };

  const select = (name) => {
    clearTimeout(timer);
    scene = name; frame = 0; cells = {};
    stage.replaceChildren(...SCENES[name].cells.map(([k, label]) => {
      const row = document.createElement("div");
      row.className = "cell"; row.dataset.state = "idle";
      row.append(Object.assign(document.createElement("span"), { textContent: label }), Object.assign(document.createElement("span"), { className: "readout", textContent: "waiting" }));
      return (cells[k] = row);
    }));
    const f = SCENES[name].frames;
    buttons.forEach((b) => {
      const on = b.dataset.scene === name;
      b.setAttribute("aria-pressed", String(on));
      b.classList.toggle("is-active", on);
      if (on) b.style.setProperty("--len", `${f.length * STEP + HOLD}ms`);
    });
    if (still) { for (let i = 0; i < f.length; i++) apply(i); return; }
    apply(0); frame = 1; schedule();
  };

  const schedule = () => {
    clearTimeout(timer);
    if (!playing || !visible) return;
    const last = frame >= SCENES[scene].frames.length;
    timer = setTimeout(() => {
      if (last) { const names = Object.keys(SCENES); select(names[(names.indexOf(scene) + 1) % names.length]); return; }
      apply(frame++); schedule();
    }, last ? HOLD : STEP);
  };

  const sync = () => {
    root.classList.toggle("is-paused", !playing || !visible);
    toggle.textContent = playing ? "pause" : "play";
    toggle.setAttribute("aria-pressed", String(!playing));
    schedule();
  };

  buttons.forEach((b) => b.addEventListener("click", () => { select(b.dataset.scene); sync(); }));
  toggle.addEventListener("click", () => { playing = !playing; sync(); });
  new IntersectionObserver(([e]) => { visible = e.isIntersecting; sync(); }, { threshold: 0.3 }).observe(root);
  toggle.hidden = still;
  select("crash"); sync();
}
