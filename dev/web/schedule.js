// The schedule page. The server reads, checks and writes the files; this page draws what the
// server says and sends back whole edits, so the diagram and the Markdown cannot drift apart.
(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const W = 168, H = 46;
  const STATUS = { done: tx`Done`, failed: tx`Failed`, hold: tx`Waits for the day before`, queued: tx`In the queue`, next: tx`Not started`, running: tx`Running`, paused: tx`Paused`, skipped: tx`Skipped`, off: tx`Rest day`, unknown: tx`The calendar does not have this year yet` };
  const CONDITIONS = { file: tx`A file is there`, schedule: tx`Another schedule has finished`, time: tx`A time has passed`, notify: tx`Another system has sent a signal` };
  const EXAMPLE = { file: "${env.raw_dir}/data_${param.biz_date}.csv", time: "22:30", notify: tx`core system` };
  const WAIT = { no: tx`Done when the other side accepts it`, callback: tx`Wait until the other side says it is done`, poll: tx`Ask the other side from time to time` };
  const CLASS = { machine: tx`Machine or network problem`, resource: tx`Not enough memory`, data: tx`Problem in the data`, config: tx`Problem in the settings`, command: tx`The command reported a failure`, unsure: tx`Needs someone to confirm`, late: tx`Waited too long`, stopped: tx`Stopped by hand`, unknown: tx`Not known` };
  const FROM = { manual: tx`given this time`, job: tx`this job`, schedule: tx`schedule`, pipeline: tx`pipeline default`, none: tx`no value yet` };
  const VARS = { biz_date: tx`Date`, prev_biz_date: tx`Business day before`, month_end: tx`Month end`, run_time: tx`Start time` };
  const HOLIDAY = { "": tx`Move to the business day before`, after: tx`Move to the next business day`, skip: tx`Do not run` };

  let all = null;       // the overview
  let D = null;         // one schedule, as the server sees it
  let cur = null, mode = "run", tab = "time", sel = null, item = null, spread = null, day = null, slot = null, month = null, runNo = null;
  let filter = "all", ed = null, undo = [], scale = 1, dragging = false, busy = false;
  let skew = 0;         // server clock minus ours

  // ---- talking to the server ----
  async function api(path, body) {
    const r = await fetch(path, body ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : {});
    const v = reply(await r.json().catch(() => ({ error: tx`The server gave a wrong reply` })));
    if (!r.ok) throw new Error(v.error || `HTTP ${r.status}`);
    return v;
  }
  function say(t) {
    $("toast").textContent = t;
    $("toast").classList.add("on");
    clearTimeout(say.t);
    say.t = setTimeout(() => $("toast").classList.remove("on"), 3600);
  }
  const strip = (v) => JSON.stringify({ ...v, now: 0 });

  // ---- datasets of the jobs ----
  let O = { items: [], links: [] };
  const objectName = (key) => O.items.find((x) => key === `${x.kind === "subflow" ? "pipeline" : x.kind}:${x.id}`)?.name || key.slice(key.indexOf(":") + 1);
  const flowOf = (j) => (j.pipeline ? `pipeline:pipelines/${j.pipeline}` : "");
  /** What a job writes and reads. A dataset "uses" the pipeline that writes it. */
  const writes = (j) => O.links.filter(([a, b]) => b === flowOf(j) && a.startsWith("dataset:")).map((l) => l[0]);
  const reads = (j) => O.links.filter(([a, b]) => a === flowOf(j) && b.startsWith("dataset:")).map((l) => l[1]);
  function tags(j) {
    const one = (arrow, name, text) => `<a href="/dataset#${encodeURIComponent(name)}" title="${esc(text)}">${arrow} ${window.ICONS.icon("dataset", 12)} ${esc(name)}</a>`, bare = (k) => k.slice(8);
    const from = reads(j).map(bare), to = writes(j).map(bare), T = window.TEXT.schedule;
    // There is room for one name; more are counted, and the panel names them.
    const some = (arrow, names, text) => (names.length === 1 && from.length + to.length === 1 ? one(arrow, names[0], text(names[0])) : names.length ? `<span title="${esc(names.map(text).join("\n"))}">${arrow} ${window.ICONS.icon("dataset", 12)} ${names.length}</span>` : "");
    return from.length + to.length ? `<span class="ds">${some("←", from, T.reads)}${some("→", to, T.writes)}</span>` : "";
  }
  function datasets() {
    const jobs = S().jobs, T = window.TEXT.schedule, all = [...new Set(jobs.flatMap((j) => [...writes(j), ...reads(j)]))].sort();
    if (!all.length) return "";
    const waits = (j, id, seen = new Set()) => j.after.some((a) => a === id || (!seen.has(a) && seen.add(a) && job(a) && waits(job(a), id, seen)));
    const who = (inside, keys) => [...inside.map((j) => esc(j.name)), ...keys.filter((k) => !jobs.some((j) => flowOf(j) === k)).map((k) => `<a href="/?file=${encodeURIComponent(k.slice(9))}">${esc(objectName(k))}</a> <small>${T.elsewhere}</small>`)].join(tx`, `) || `<small>${T.noOne}</small>`;
    return `<h3>${T.datasets}</h3>${all.map((k) => {
      const by = jobs.filter((j) => writes(j).includes(k)), to = jobs.filter((j) => reads(j).includes(k));
      const loose = to.flatMap((r) => by.filter((w) => w !== r && !waits(r, w.id)).map((w) => T.noOrder(r.name, w.name)));
      return `<div class="li dsl"><span><a href="/dataset#${encodeURIComponent(k.slice(8))}"><b>${esc(k.slice(8))}</b></a><br>${T.writtenBy} ${who(by, O.links.filter(([a, b]) => a === k && b.startsWith("pipeline:")).map((l) => l[1]))}<br>${T.readBy} ${who(to, O.links.filter(([a, b]) => b === k && a.startsWith("pipeline:")).map((l) => l[0]))}${loose.map((t) => `<br><span class="loose">${esc(t)}</span>`).join("")}</span></div>`;
    }).join("")}`;
  }
  async function connected() {
    try {
      const v = await api("/api/objects");
      if (JSON.stringify(v) === JSON.stringify(O)) return;
      O = v;
      if (cur && D?.schedule) draw();
    } catch { /* the list at the side tells it */ }
  }

  async function load(force) {
    const at = cur, q = new URLSearchParams({ id: cur || "" });
    if (day) q.set("date", day);
    if (slot != null) q.set("at", slot);
    if (month) q.set("month", month);
    if (runNo) q.set("run", runNo);
    let v;
    try {
      v = await api(cur ? `/api/schedule?${q}` : "/api/schedules");
      if (load.down) { load.down = false; say(tx`Connected again`); }
    } catch (e) {
      if (force || !load.down) say(e instanceof TypeError ? tx`ClearPipe cannot be reached. Trying again` : e.message);
      load.down = e instanceof TypeError;
      return;
    }
    if (at !== cur) return;
    skew = v.now - Date.now() || 0;
    const old = cur ? D : all;
    if (cur) { D = v; place(); } else all = v;
    const typing = $("side").contains(document.activeElement) && /^(INPUT|SELECT|TEXTAREA)$/.test(document.activeElement.tagName);
    if (force || (!dragging && !typing && (!old || strip(old) !== strip(v) || moving()))) draw();
    if (cur && D?.batch?.jobs.some((r) => r.status === "failed")) SENT.load().then((is) => is && at === cur && draw()).catch(() => {});
  }
  const now = () => Date.now() + skew;
  const moving = () => (cur ? D?.batch?.batch.status === "running" : all?.schedules.some((s) => s.status === "running"));

  // Send a command, then show the result.
  async function act(command, body, done) {
    if (busy) return false;
    busy = true;
    try {
      const v = await api(`/api/schedule/${command}`, { id: cur, ...body });
      if (done) say(typeof done === "function" ? done(v) : done);
      // The pipelines and the calendar named at the top.
      if (command === "save") window.refreshObjects?.();
      return true;
    } catch (e) {
      say(e.message);
      return false;
    } finally {
      busy = false;
      await load(true);
    }
  }

  // ---- edits ----
  const copy = (v) => JSON.parse(JSON.stringify(v));
  const S = () => D.schedule;
  const job = (id, s = S()) => s.jobs.find((j) => j.id === id);
  const pos = (id) => D.positions[id];
  const keep = () => { undo.push({ raw: D.raw, positions: copy(D.positions) }); if (undo.length > 50) undo.shift(); };
  const sendLayout = () => api("/api/schedule/layout", { id: cur, layout: { positions: D.positions } }).catch((e) => say(e.message));

  async function edit(change, done) {
    const s = copy(S());
    if (change(s) === false) return false;
    keep();
    const positions = D.positions;
    const ok = await act("save", { hash: D.hash, schedule: s }, done);
    if (!ok) { undo.pop(); return false; }
    D.positions = { ...positions, ...D.positions };
    return true;
  }
  async function back() {
    const u = undo.pop();
    if (!u) return;
    if (u.raw !== D.raw && !(await act("save", { hash: D.hash, section: "all", text: u.raw }, tx`Undone`))) return;
    D.positions = u.positions;
    await sendLayout();
    draw();
  }

  // Positions for jobs that have none, left to right by dependency.
  function arrange(s) {
    const col = {}, dep = (id) => (col[id] ??= Math.max(-1, ...job(id, s).after.map(dep)) + 1);
    s.jobs.forEach((j) => dep(j.id));
    for (const j of s.jobs) {
      const next = s.jobs.filter((q) => q.after.includes(j.id)).map((q) => col[q.id]);
      if (!j.after.length && next.length) col[j.id] = Math.min(...next) - 1;
    }
    const rows = {};
    s.jobs.forEach((j) => (rows[col[j.id]] ??= []).push(j));
    const max = Math.max(...Object.values(rows).map((r) => r.length)), out = {};
    for (const x in rows) rows[x].forEach((j, n) => { out[j.id] = [30 + x * 232, 30 + (n + (max - rows[x].length) / 2) * 80]; });
    return out;
  }
  function free(x, y) {
    while (S().jobs.some((j) => pos(j.id) && Math.abs(pos(j.id)[0] - x) < W + 16 && Math.abs(pos(j.id)[1] - y) < H + 16)) y += 20;
    return [x, y];
  }
  function place() {
    if (!D.schedule) return;
    if (S().jobs.every((j) => !pos(j.id))) { D.positions = arrange(S()); return; }
    for (const j of S().jobs) {
      if (pos(j.id)) continue;
      const up = pos(j.after[0]);
      D.positions[j.id] = up ? free(up[0] + 232, up[1]) : free(30, 30);
    }
  }
  const reach = (a, b) => a === b || S().jobs.some((j) => j.after.includes(a) && reach(j.id, b));
  function link(a, b) {
    if (a === b || job(b).after.includes(a)) return;
    if (reach(b, a)) return say(tx`These cannot be connected: the jobs would wait for each other`);
    edit((s) => { job(b, s).after.push(a); }, tx`${job(b).name} waits for ${job(a).name}`);
  }
  async function addJob(kind, from, at) {
    const isApi = kind === "api", base = isApi ? "call_" : kind === "compare" ? "compare_" : kind ? "script_" : "job_";
    let n = 1;
    while (job(base + n)) n++;
    const id = base + n;
    const j = { id, name: (isApi ? tx`New API call ` : kind === "compare" ? tx`Compare old and new ` : kind ? tx`New command ` : tx`New job `) + n, note: "", after: from ? [from] : [], after_any: false, any: false, conditions: [], params: [], retry: null, wait: "no", repeatable: false, command: [], secret: [] };
    if (isApi) j.call = "POST https://example.com/hook";
    else if (kind === "compare") j.compare = D.compares[0][0];
    else if (kind) j.command = ["script.sh"];
    else j.pipeline = D.pipes[0]?.file || "example.pipe.md";
    const p = from ? pos(from) : null;
    const spot = at || (p ? free(p[0] + 232, p[1]) : free(30, 30));
    addJob.t = Date.now();
    if (!(await edit((s) => { s.jobs.push(j); }, from ? tx`Added after “${job(from).name}”` : tx`Added. Drag the dots to connect it`))) return;
    D.positions[id] = spot;
    sel = id;
    if (tab !== "md") tab = "set";
    await sendLayout();
    draw();
  }

  // ---- values ----
  const calc = (t, named) => String(t).replace(/\$\{schedule\.(\w+)\}/g, (m, k) => (named ? VARS[k] : D.variables?.[k]) || m);
  // The same program serves the design page, so a job leads straight to its pipeline there.
  // One tab for each pipeline: a second click goes back to the tab that is already there.
  const openPipe = (j) => (pipeOf(j) ? `<br><a class="open" href="/?file=${encodeURIComponent("pipelines/" + j.pipeline)}">${tx`Open the pipeline`}</a>` : "");
  // The parameters that count: in a run, those of its own start; when editing, those of the schedule.
  const P = () => (mode === "run" ? D.params : null) || S().params;
  const pipeOf = (j) => D.pipes.find((p) => p.file === j.pipeline);
  const own = (j, k) => { const p = j.params.find((x) => x.name === k); return p?.list?.length ? p.list.join(tx`, `) : p?.value; };
  const ownList = (j) => j.params.find((p) => p.list?.length);
  // The list a job runs through: its own, or the schedule's when it uses that parameter.
  const each = (j) => D.lists?.[j.id];
  const shown = (p) => (p.list?.length ? p.list.join(tx`, `) : calc(p.value));
  const words = (t) => [...new Set(t.split(/[,\uff0c\u3001;\uff1b\n]/).map((x) => x.trim()).filter(Boolean))];
  function declared(j) {
    const names = j.compare ? ["biz_date"] : !j.pipeline ? ["biz_date", ...P().map((p) => p.name)] : (pipeOf(j)?.params || []).map((p) => p.name);
    return [...new Set([...names, ...j.params.map((p) => p.name)])];
  }
  function value(j, k, withOwn = true) {
    const o = withOwn ? own(j, k) : undefined, has = pipeOf(j)?.params.find((x) => x.name === k);
    // last_month_end_business and so on, as the day that they stand for.
    const day = (t) => (has?.date && D.day_words?.[t]) || calc(t);
    if (o !== undefined) return { v: day(o), from: "job" };
    const p = P().find((x) => x.name === k);
    if (p) return { v: p.list?.length ? shown(p) : day(p.value), from: "schedule" };
    if (k === "biz_date" || (k === "run_time" && D.slots?.length > 1)) return { v: D.variables?.[k] || "", from: "schedule" };
    if (has?.earlier) return { v: tx`from an earlier day`, from: "pipeline" };
    const d = has?.default;
    return d != null ? { v: day(d), from: "pipeline" } : { v: "", from: "none" };
  }
  // As the scheduler does it: a date is 20261222, or what the notation after the colon asks for.
  const writtenDay = (v, form) => {
    const [y, m, d] = v.split("-"), month = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(" ")[m - 1];
    const parts = { yyyy: y, yy: y.slice(2), MMM: month, MM: m, M: String(+m), dd: d, d: String(+d) };
    return form.replace(/'([^']*)'|yyyy|yy|MMM|MM|M|dd|d/g, (x, text) => text ?? parts[x]);
  };
  const fill = (t, j) => t.replace(/\$\{param\.(\w+)(?::([^{}]*))?\}/g, (m, k, form) => {
    const v = value(j, k).v;
    return /^\d{4}-\d\d-\d\d$/.test(v) ? writtenDay(v, form ?? "yyyyMMdd") : v && form === undefined ? v : m;
  });
  const nameOf = (id) => D.schedules.find((s) => s.id === id)?.name || id;
  const ctext = (k, j) => (k.kind === "file" ? fill(k.value, j).split("/").pop() : k.kind === "schedule" ? nameOf(k.value) : k.kind === "time" ? tx`after ${k.value}` : tx`signal ${k.value}`);
  const problems = (id) => (D.issues || []).filter((i) => (i.job || null) === id);
  // A job of the chosen run; a job added since then has none.
  const row = (id) => D.batch?.jobs.find((r) => r.job_id === id);
  // Every value of a list waits for the same conditions, so the first one speaks for all.
  const conds = (id) => { const one = row(id)?.items?.[0] || id; return (D.batch?.conditions || []).filter((c) => c.job_id === one); };
  // Every machine with what it has to spare, when there are several.
  function machines() {
    const state = { silent: tx`No answer`, lost: tx`Lost`, leaving: tx`Leaves when done`, reserved: tx`for its own jobs`, starting: tx`Starting`, schedules: tx`Schedules only` }, gb = (mb) => (mb / 1024).toFixed(mb < 10240 ? 1 : 0);
    const one = (m) => `<span class="machine s-${["silent", "lost"].includes(m.state) ? "failed" : m.jobs ? "running" : ""}">${tx`<b>${esc(m.name || "Master")}</b>${state[m.state] ? tx`(${state[m.state]})` : ""} ${m.jobs} jobs${m.queries ? tx` + ${m.queries} queries` : ""} · ${Math.max(0, m.load.cores - m.load.busy).toFixed(0)}/${m.load.cores} cores free · RAM ${gb(m.load.spare_mb)}/${gb(m.load.total_mb)} GB`}</span>`;
    return all.machines?.length ? `<div id="machines">${all.machines.map(one).join("")}</div>` : "";
  }
  const many = (n) => (n >= 1e4 ? n.toLocaleString(LANGUAGE.locale, { notation: "compact" }) : n);

  const p2 = (n) => String(n).padStart(2, "0");
  function mins(ms) {
    if (ms > 0 && ms < 500) return "<0:01";
    const t = Math.max(0, Math.round(ms / 1000)), h = Math.floor(t / 3600), m = Math.floor(t / 60) % 60;
    return h ? `${h}:${p2(m)}:${p2(t % 60)}` : `${m}:${p2(t % 60)}`;
  }
  // Clock times are in the schedule's own time zone, whatever zone the reader is in.
  const local = (ms) => new Date(ms).toLocaleString("sv-SE", { timeZone: D.timezone });
  const clock = (ms) => local(ms).slice(11);
  const stamp = (ms) => (local(ms).slice(0, 10) === local(now()).slice(0, 10) ? "" : `${local(ms).slice(5, 10)} `) + clock(ms);
  const away = () => D.timezone !== Intl.DateTimeFormat().resolvedOptions().timeZone;
  const took = (r) => (r?.started_at ? (r.ended_at ?? now()) - r.started_at : null);

  // ---- branches ----
  // Jobs with the same list form branches, one per value.
  const key = (j) => { const p = each(j); return p ? `${p.name}=${[...p.list].sort().join("|")}` : ""; };
  const values = (j) => {
    const r = row(j.id);
    return !each(j) || (r && !r.items) ? [] : r ? r.items.map((x) => x.slice(j.id.length + 1)) : each(j).list;
  };
  const paired = (a, b) => !!key(a) && key(a) === key(b);
  // What `id`, one value of a job or the whole of it, waits for.
  function upstream(j, id) {
    const v = id.slice(j.id.length + 1);
    return j.after.filter((a) => job(a)).map((a) => (v && paired(job(a), j) ? `${a}:${v}` : a));
  }
  const grouped = () => S().jobs.some((j) => values(j).length > 1);
  const isSpread = () => mode === "run" && grouped() && (spread ?? S().jobs.every((j) => values(j).length <= 6));
  // The nodes of the diagram: every branch gets its own lane when they are spread out.
  function nodes() {
    let all = S().jobs.map((j) => ({ id: j.id, j, x: pos(j.id)[0], y: pos(j.id)[1] }));
    const bands = [];
    if (!isSpread()) return { all, bands };
    for (const k of new Set(S().jobs.filter((j) => values(j).length > 1).map(key))) {
      const mine = all.filter((n) => key(n.j) === k), list = values(mine[0].j);
      const top = Math.min(...mine.map((n) => n.y)), low = Math.max(...mine.map((n) => n.y)) + H, step = low - top + 40;
      const left = Math.min(...mine.map((n) => n.x)), right = Math.max(...mine.map((n) => n.x)) + W, more = (list.length - 1) * step;
      for (const n of all) if (!mine.includes(n)) n.y += n.y >= low ? more + 14 : n.y > top - H ? more / 2 + 14 : 0;
      for (const b of bands) if (b.y >= low) b.y += more;
      const rest = all.filter((n) => !mine.includes(n)), lanes = list.flatMap((v, i) => mine.map((n) => ({ ...n, id: `${n.j.id}:${v}`, v, y: n.y + i * step + 14 })));
      all = [...rest.filter((n) => n.x < left), ...lanes, ...rest.filter((n) => n.x >= left)];
      list.forEach((v, i) => bands.push({ v, x: left - 12, y: top + i * step - 8, w: right - left + 24, h: low - top + 32 }));
    }
    return { all, bands };
  }

  // The condition alone, without the job that a branch began with.
  // Only the condition itself, of “Skipped along with x. The condition does not hold: a = 1 (a=2)”.
  const NOT_MET = "The condition does not hold: {0}";
  const brief = (r) => (r.message || "").split((window.MESSAGES?.[NOT_MET] ?? NOT_MET).replace("{0}", "")).pop().replace(/\s*[(\uff08][^(\uff08]*[)\uff09]$/, "");
  const over = (r) => ["done", "skipped"].includes(r?.status);
  const kind = (j) => (j.call ? "API" : j.compare ? tx`Compare` : j.command.length ? tx`Command` : j.backup ? tx`Backup` : "");
  function why(j, id = j.id) {
    const r = row(id), usual = D.usual?.jobs[j.id];
    if (!r) return D.batch ? tx`This run does not have this job` : usual ? tx`usually ${mins(usual)}` : j.conditions.length ? tx`Waits: ${j.conditions.map((c) => ctext(c, j)).join(j.any ? tx` or ` : tx`, `)}` : tx`Not started`;
    if (r.items && r.status !== "wait" && r.done < r.items.length) return tx`${r.done}/${r.items.length} done${r.failed ? tx`, ${r.failed} failed` : ""}${r.status === "run" ? ` ${mins(took(r))}` : ""}`;
    if (r.status === "run" && r.stop) return tx`Stopping`;
    if (r.status === "run" && r.progress && ["computing", "changing"].includes(r.phase)) return tx`${r.progress.step}/${r.progress.steps} steps, ${many(r.progress.rows)} rows ${mins(took(r))}`;
    if (r.status === "skipped") return tx`Skipped: ${brief(r)}`;
    if (r.status === "done") return tx`Took ${mins(took(r))}`;
    if (r.status === "run") return `${["callback", "poll", "polling"].includes(r.phase) ? tx`Waits for the other side` : r.phase === "command" ? tx`The command has run for` : r.phase === "publishing" || r.phase === "appending" ? tx`Publishing` : tx`Has run for`} ${mins(took(r))}`;
    if (r.status === "retry") return r.retry_at > now() ? tx`Tries again in ${mins(r.retry_at - now())}` : tx`Waits to try again`;
    if (r.status === "failed") return CLASS[r.class] || tx`Failed`;
    const up = upstream(j, id).flatMap((a) => row(a)?.items || [a]).filter((a) => !["done", "skipped"].includes(row(a)?.status));
    if (j.backup && !D.batch.batch.late_at) return tx`Runs only after the deadline`;
    if (up.length && !(j.after_any && upstream(j, id).some((a) => row(a)?.status === "done"))) return tx`Waits: ${[...new Set(up.map((a) => (up.length > 3 ? job(a.split(":")[0])?.name : D.batch.names[a]) || a))].join(j.after_any ? tx` or ` : tx`, `)}`;
    const open = conds(j.id).filter((c) => !c.met_at);
    if (r.released || !open.length || (j.any && open.length < conds(j.id).length)) return tx`Ready, waits for a free place`;
    return tx`Waits: ${open.map((c) => c.detail || ctext(c, j)).map((t) => t.replace(/^\S+ \S*\//, "")).join(j.any ? tx` or ` : tx`, `)}`;
  }

  // ---- drawing ----
  function focusKeeper() {
    const a = document.activeElement;
    if (!a || a === document.body) return () => {};
    const q = a.id ? `#${a.id}` : Object.entries(a.dataset).map(([k, v]) => `[data-${k}="${CSS.escape(v)}"]`).join("");
    return () => { if (q && !document.contains(a)) document.querySelector(q)?.focus({ preventScroll: true }); };
  }
  function draw() {
    const back = focusKeeper(), one = !!cur;
    $("home").hidden = one;
    $("one").hidden = !one;
    $("days").hidden = mode === "edit";
    if (one && D) drawOne();
    else if (!one && all) drawHome();
    const env = (one ? D : all)?.env;
    $("env").innerHTML = env ? `<span class="idt">${esc(env)}</span>` : "";
    back();
  }
  const path = (a, b, g = 7) => {
    const x = a[0] + W, y = a[1] + H / 2, X = b[0], Y = b[1] + H / 2, k = Math.max(28, (X - x) / 2);
    return `M${x} ${y}C${x + k} ${y} ${X - k} ${Y} ${X - g} ${Y}`;
  };
  function mini(s) {
    if (!s.jobs.length) return "<svg aria-hidden=\"true\"></svg>";
    const P = s.jobs.every((j) => s.positions[j.id]) ? s.positions : arrange(s);
    const xs = s.jobs.map((j) => P[j.id][0]), ys = s.jobs.map((j) => P[j.id][1]);
    const x = Math.min(...xs), y = Math.min(...ys), w = Math.max(...xs) + W - x, h = Math.max(...ys) + H - y;
    return `<svg viewBox="${x - 24 - Math.max(0, 560 - w) / 2} ${y - 24 - Math.max(0, 130 - h) / 2} ${Math.max(w, 560) + 48} ${Math.max(h, 130) + 48}" aria-hidden="true">`
      + s.jobs.flatMap((j) => j.after.map((a) => `<path class="ml" d="${path(P[a], P[j.id], 0)}"/>`)).join("")
      + s.jobs.map((j) => `<rect class="m ${j.status}" x="${P[j.id][0]}" y="${P[j.id][1]}" width="${W}" height="${H}" rx="${j.api ? 23 : 7}"/>`).join("") + "</svg>";
  }
  function drawHome() {
    const G = [["all", tx`All`, null], ["bad", tx`To be handled`, ["failed", "paused"]], ["run", tx`Running`, ["running"]], ["next", tx`Not started`, ["next", "hold", "queued"]], ["done", tx`Done`, ["done", "skipped", "off"]]];
    const bad = (s) => s.error || s.issues?.length;
    const pick = (g) => all.schedules.filter((s) => !g[2] || (g[0] === "bad" ? bad(s) || g[2].includes(s.status) : !s.error && g[2].includes(s.status)));
    $("sum").innerHTML = `<div class="seg" style="flex-wrap:wrap">${G.map((g) => `<button data-filt="${g[0]}" class="${filter === g[0] ? "on" : ""}">${g[1]} ${pick(g).length}</button>`).join("")}</div><button data-a="new">${tx`New schedule`}</button><span style="color:var(--dim)">${tx`Click a picture to enlarge it. A bar with round ends is an outside API or a command.`}</span>${machines()}`;
    $("tiles").innerHTML = pick(G.find((g) => g[0] === filter)).map((s) => {
      const t = s.error ? tx`The file has errors` : s.waiting ? tx`Waits: ${s.waiting.replace(/^\S+ \S*\//, "")}` : s.issues.length && s.status === "next" ? tx`${s.issues.length} settings are missing` : STATUS[s.status];
      const cls = s.error || (s.issues.length && s.status === "next") ? "failed" : s.waiting ? "wait" : s.status;
      const foot = s.error ? "" : s.status === "running" ? tx`Has run for ${mins(now() - s.started_at)}` : s.status === "done" && s.ended_at ? tx`Took ${mins(s.ended_at - s.started_at)}` : s.usual ? tx`usually ${mins(s.usual)}` : tx`Never run`;
      return `<button class="tile" data-open="${esc(s.id)}"><span class="h"><b>${esc(s.name)}${s.region ? ` <span class="idt">${esc(s.region)}</span>` : ""}</b><span class="s-${cls}">${esc((s.date || "").slice(5))}${s.label ? ` ${esc(s.label)}` : ""} ${esc(t)}</span></span>`
        + (s.error ? `<span class="warnbox bad" style="overflow:hidden;white-space:pre-wrap;margin:0">${esc(s.error)}</span><span></span>` : `${mini(s)}<span class="d">${s.days.map((d) => `<i class="${d}"></i>`).join("")}</span>`)
        + `<span class="f"><span>${s.error ? "" : tx`${esc(s.calendar_name)}, ${s.enabled ? tx`Automatic` : tx`Not automatic`}, ${esc(s.starts.length > 1 ? tx`${s.starts.length} start times` : s.starts[0])}`}</span><span style="white-space:nowrap">${foot}</span></span></button>`;
    }).join("") || `<p style="color:var(--dim)">${all.schedules.length ? tx`No schedules of this kind now.` : tx`No schedules yet. Press “New schedule” to begin.`}</p>`;
  }

  function drawOne() {
    if (!D.schedule) {
      // A file that cannot be read can still be repaired here as text.
      $("facts").innerHTML = $("strip").innerHTML = $("bar").innerHTML = $("world").innerHTML = $("tabs").innerHTML = "";
      if (!ed) ed = { key: "all", label: tx`Whole file`, draft: D.raw, err: D.error, fresh: true };
      if (ed.fresh) { ed.fresh = false; $("side").innerHTML = editor(); }
      return;
    }
    if (!day) day = D.date || null;
    slot ??= D.slot ?? null;
    if (sel && !job(sel)) sel = null;
    // What went wrong comes first; once, so that another job can be chosen after it.
    const b = D.batch?.batch, wrong = mode === "run" && b?.status === "failed" && D.batch.jobs.find((r) => r.status === "failed" && !r.items);
    if (wrong && drawOne.told !== `${cur} ${b.id}`) {
      drawOne.told = `${cur} ${b.id}`;
      const [id, part] = wrong.job_id.split(":");
      if (job(id)) { sel = id; item = part ? wrong.job_id : null; tab = "time"; }
    }
    drawDays();
    drawBar();
    canvas();
    side();
  }
  function drawDays() {
    if (D.calendar_error) { $("facts").innerHTML = `<b style="color:#fda4af">${esc(D.calendar_error)}</b>`; $("strip").innerHTML = ""; return; }
    const f = D.facts, m = D.month.slice(0, 7).split("-");
    $("facts").innerHTML = `<span id="month"><button class="mini" data-a="prevm" aria-label="${tx`Month before`}">‹</button>${tx`<b>${m[0]}-${+m[1]}</b>`}<button class="mini" data-a="nextm" aria-label="${tx`Next month`}">›</button></span><span>${tx`Calendar: <b>${esc(D.calendar_name)}</b>`}</span><span>${tx`Current: <b>${f.current || tx`none`}</b>`}</span>${D.by_hand ? "" : `<span>${tx`All done up to: <b>${f.through || tx`none`}</b>`}</span><span>${tx`Next to run: <b>${f.next || tx`none`}</b>`}</span>`}${away() ? `<span>${tx`Times in <b>${esc(D.timezone)}</b>`}</span>` : ""}<span>${S().previous === "required" ? tx`Waits for the day before to finish` : tx`Days do not wait for each other`}</span>${D.by_hand ? `<span>${tx`Only starts by hand`}</span>` : `<button class="mini" data-a="auto">${D.enabled ? tx`Automatic start: on (from ${D.enabled})` : tx`Automatic start: off`}</button>`}`;
    const left = $("strip").scrollLeft;
    $("strip").style.setProperty("--n", D.days.length);
    $("strip").innerHTML = D.days.map((x) => {
      const n = +x.date.slice(8), label = `${x.date} ${STATUS[x.status]}${x.count > 1 ? tx`, ${x.count} runs` : ""}${x.took != null ? tx`, took ${mins(x.took)}` : ""}`;
      return `<button class="${x.status} ${x.date === day ? "sel" : ""}" data-day="${x.date}" ${x.status === "off" ? "disabled" : ""} title="${label}" aria-label="${label}"><small>${LANGUAGE.weekday(x.date)}</small>${n}<span>${x.count > 1 ? `<i>${x.count}</i>` : ""}</span><small class="t">${x.took != null && x.status === "done" ? mins(x.took) : ""}</small></button>`;
    }).join("");
    $("strip").scrollLeft = left;
    // Another day may be off the edge of the strip.
    const at = `${D.month} ${day}`;
    if (at !== $("strip").dataset.at) $("strip").querySelector(".sel")?.scrollIntoView({ inline: "nearest", block: "nearest" });
    $("strip").dataset.at = at;
  }
  const going = () => D.batch?.jobs.some((r) => r.status === "run" && !r.stop);
  function drawBar() {
    if (mode === "edit") {
      $("bar").innerHTML = `<button class="main" data-a="add">${sel ? tx`Add a pipeline after it` : tx`Add pipeline`}</button><button data-a="addapi">${sel ? tx`Add an API call after it` : tx`Add API call`}</button><button data-a="addcmd">${sel ? tx`Add a command after it` : tx`Add command`}</button>${D.compares.length ? `<button data-a="addcmp">${sel ? tx`Add a comparison after it` : tx`Add comparison`}</button>` : ""}<button data-a="tidy">${tx`Auto layout`}</button><button data-a="undo" ${undo.length ? "" : "disabled"}>${tx`Undo`}</button><button class="quiet" data-a="top">${tx`Schedule settings`}</button><span class="sp"></span><span class="cp-edit" style="color:var(--dim);font-size:13px">${tx`Changes go to the file at once. You can undo them`}</span>`;
      return;
    }
    const b = D.batch?.batch, st = b?.status, block = D.blocked_by && !["running", "done", "paused"].includes(st) ? D.blocked_by : null;
    const latest = !D.runs?.length || !b || D.runs[D.runs.length - 1].run_no === b.run_no;
    const unit = D.slots?.length > 1 ? tx`this run` : tx`this day`;
    let o = "";
    if (!latest) o = `<span class="idt">${tx`Old log, only to look at`}</span>`;
    else if (st === "running") o = `<button data-a="pause">${tx`Pause`}</button>`;
    else if (st === "queued") o = `<button data-a="pause">${tx`Leave the queue`}</button>`;
    else if (st === "paused") o = `<button class="main" data-a="resume">${tx`Continue`}</button>${going() ? `<button data-a="halt">${tx`Stop the running jobs`}</button>` : ""}`;
    else if (st === "failed") o = `<button class="main" data-a="resume">${tx`Resume`}</button><button data-a="redo">${tx`Start over`}</button><button class="quiet" data-a="skip">${tx`Skip ${unit}`}</button>`;
    else if (st === "done") o = `<button data-a="redo">${tx`Run ${unit} again`}</button>`;
    else if (block) o = `<button class="main" data-a="fillfrom">${tx`Backfill from ${block}`}</button><button class="quiet" data-a="skip">${tx`Skip ${unit}`}</button>`;
    else o = `<button class="main" data-a="start" ${D.issues.length || !day ? "disabled" : ""}>${tx`Start`}</button><button class="quiet" data-a="startwith">${tx`Start with parameters`}</button>${st === "skipped" ? "" : `<button class="quiet" data-a="skip">${tx`Skip ${unit}`}</button>`}`;
    o += `<button data-a="fill">${tx`Backfill`}</button>`;
    const times = b?.started_at ? `${stamp(b.started_at)}${b.ended_at ? ` ${tx`to ${stamp(b.ended_at)}, took`} ` : tx`, so far `}<b>${mins((b.ended_at ?? now()) - b.started_at)}</b>` : D.start_at ? tx`Starts ${stamp(D.start_at)}` : "";
    // Which run of the date, when it has several or is one of several kinds.
    const one = D.slots?.length > 1 || S().whens.length ? `<div class="seg" style="flex-wrap:wrap" aria-label="${tx`Runs of this day`}">${D.slots.map((x) => `<button data-slot="${esc(x.key)}" class="${x.key === D.slot ? "on" : ""}" title="${STATUS[x.status]}">${esc(x.label || x.key)} <span class="s-${x.status}">${STATUS[x.status]}</span></button>`).join("")}</div>` : "";
    const end = b ? b.deadline_at ?? null : D.deadline_at;
    const late = !end ? "" : b?.late_at ? `<span class="s-failed">${tx`Deadline ${stamp(end)} has passed`}</span>` : b?.warned_at && st !== "done" ? `<span class="s-paused">${tx`Deadline ${stamp(end)}, may be late`}</span>` : `<span>${tx`Deadline ${stamp(end)}`}</span>`;
    const runs = D.runs?.length > 1 ? `<select id="run" aria-label="${tx`Which run`}">${D.runs.map((r) => `<option value="${r.run_no}" ${r.run_no === b.run_no ? "selected" : ""}>${tx`Run ${r.run_no}`}</option>`).join("")}</select>` : "";
    $("bar").innerHTML = `${one}${o}<b>${day || ""} ${STATUS[latest ? D.date_status : st] || ""}</b>${runs}${late}${P().map((p) => `<span class="idt" title="${tx`Parameter ${esc(p.name)}`}">${esc(p.name)}: ${esc(shown(p))}</span>`).join("")}${mode === "run" && grouped() ? `<button class="quiet" data-a="spread" aria-pressed="${isSpread()}">${isSpread() ? tx`Fold the branches` : tx`Show the branches`}</button>` : ""}<span>${times}<span style="color:var(--dim)">${D.usual?.batch ? tx`, usually ${mins(D.usual.batch)}` : ""}</span></span>`;
  }
  function canvas() {
    if (!cur || !D?.schedule) return;
    const run = mode === "run", { all, bands } = nodes();
    let w = 0, h = 0;
    for (const n of all) { w = Math.max(w, n.x + W + 30); h = Math.max(h, n.y + H + 40); }
    const wire = (p, q) => {
      // A wire that would run behind other jobs goes below them.
      const mid = (p.y + q.y + H) / 2, hides = all.filter((n) => n !== p && n !== q && n.x > p.x + W && n.x + W < q.x && mid > n.y - 4 && mid < n.y + H + 4);
      const low = hides.length ? Math.max(...hides.map((n) => n.y)) + H + 16 : 0, x = p.x + W, y = p.y + H / 2, X = q.x - (run ? 6 : 11), Y = q.y + H / 2;
      const d = low ? `M${x} ${y}C${x + 30} ${y} ${x + 6} ${low} ${x + 44} ${low}L${X - 44} ${low}C${X - 6} ${low} ${X - 30} ${Y} ${X} ${Y}` : path([p.x, p.y], [q.x, q.y], run ? 6 : 11), k = run ? ([row(p.id), row(q.id)].some((r) => r?.status === "skipped") ? "no" : row(p.id)?.status === "done" ? "ok" : "") : sel === p.id || sel === q.id ? "lit" : "";
      return `${run ? "" : `<path class="hit" d="${d}" data-cut="${p.id}|${q.id}"><title>${tx`Click to delete this connection`}</title></path>`}<path class="e ${k}" d="${d}" ${q.j.after_any ? 'stroke-dasharray="6 5"' : ""} marker-end="url(#ar)"/>`;
    };
    const wires = all.flatMap((q) => upstream(q.j, q.id).flatMap((a) => all.filter((p) => p.id === a || (p.v && p.j.id === a)).map((p) => wire(p, q)))).join("");
    const lanes = bands.map((b) => `<div class="lane" style="left:${b.x}px;top:${b.y}px;width:${b.w}px;height:${b.h}px"><b>${esc(b.v)}</b></div>`).join("");
    const boxes = all.map(({ id, j, x, y, v }) => {
      const r = run ? row(id) : null, bad = problems(j.id), usual = D.usual?.jobs[id] ?? D.usual?.jobs[j.id];
      const t = bad.length && !r ? bad[0].text : run ? why(j, id) : j.conditions.length ? tx`Waits: ${j.conditions.map((c) => ctext(c, j)).join(j.any ? tx` or ` : tx` and `)}` : j.run_if ? tx`If ${j.run_if}` : j.after_any ? tx`Starts when the first of ${j.after.length} is done` : usual ? tx`usually ${mins(usual)}` : j.pipeline || j.call || j.command.join(" ");
      const part = r?.status !== "run" ? 0 : r.items ? (r.done / r.items.length) * 100 : usual ? Math.min(97, (took(r) / usual) * 100) : r.progress ? ((r.progress.step - 1) / r.progress.steps) * 100 : 0;
      const on = sel === j.id && (!v || !item || item === id), n = values(j).length;
      return `<div class="job ${r ? r.status : run ? "wait" : ""} ${on ? "sel" : ""}" style="left:${x}px;top:${y}px" data-job="${esc(j.id)}" ${v ? `data-at="${esc(id)}"` : ""} tabindex="0" role="button" title="${esc(tx`${j.name}${v ? ` ${v}` : ""}: ${t}`)}"><b>${kind(j) ? `<i>${kind(j)}</i>` : ""}${esc(j.name)}${!v && n ? ` <i title="${tx`Once for each item`}">×${n}</i>` : ""}</b><em class="${bad.length && !r ? "x" : !run && j.conditions.length ? "c" : ""}">${esc(t)}</em>${v ? "" : tags(j)}${part ? `<u style="width:${part}%"></u>` : ""}${run ? "" : `<span class="port l"></span><span class="port r" data-port="${esc(j.id)}"></span>${sel === j.id ? `<button class="addn" data-a="add">${tx`Add next`}</button>` : ""}`}</div>`;
    }).join("");
    const v = $("view");
    scale = Math.max(0.8, Math.min(1, (v.clientWidth - 4) / w));
    $("world").style.cssText = `width:${w * scale}px;height:${h * scale}px`;
    $("world").innerHTML = `<div style="transform:scale(${scale});transform-origin:0 0;width:${w}px;height:${h}px;position:relative"><svg width="${w}" height="${h}"><defs><marker id="ar" viewBox="0 0 10 10" refX="6" refY="5" markerWidth="5" markerHeight="5" orient="auto"><path d="M0 0L10 5L0 10z" fill="#8fa3c4"/></marker></defs>${wires}<path class="wire" id="wire"/></svg>${lanes}${boxes}</div>`;
  }

  // ---- Markdown ----
  function blocks(text) {
    const out = [];
    let fence = null;
    for (const line of text.split("\n")) {
      const m = line.match(/^(~~~~|```)(.*)/), last = out[out.length - 1];
      if (fence) { if (line.startsWith(fence.mark)) fence = null; else fence.text.push(line); continue; }
      if (m) { out.push((fence = { k: "fence", mark: m[1], text: [] })); continue; }
      const x = line.trim(), h = x.match(/^(#{1,4}) (.*)/);
      if (!x) { out.push({ k: "gap" }); continue; }
      if (h) out.push({ k: `h${h[1].length}`, text: h[2] });
      else if (/^\|.*\|$/.test(x)) { if (last?.k === "table") last.rows.push(x); else out.push({ k: "table", rows: [x] }); }
      else if (x.startsWith("> ")) out.push({ k: "quote", text: x.slice(2) });
      else if (x.startsWith("- ")) { if (last?.k === "li") last.items.push(x.slice(2)); else out.push({ k: "li", items: [x.slice(2)] }); }
      else out.push({ k: "p", text: x });
    }
    return out;
  }
  const inline = (t) => esc(t).replace(/`([^`]+)`/g, "<code>$1</code>").replace(/\*\*([^*]+)\*\*/g, "<b>$1</b>");
  const toml = (t) => t.split(/("[^"\n]*"|#[^\n]*|^[ \t]*[\w]+(?=\s*=)|(?<=[{,] )\w+(?= =))/m).map((x, i) => (i % 2 ? `<span class="${x[0] === '"' ? "v" : x[0] === "#" ? "c" : "k"}">${esc(x)}</span>` : esc(x))).join("");
  const TAG = { h1: ["h2 class=\"t1\"", "h2"], h2: ["h3 class=\"t2\"", "h3"], h3: ["h4", "h4"], h4: ["h4", "h4"], quote: ["blockquote", "blockquote"], p: ["p", "p"] };
  function render(text) {
    return blocks(text).map((b) => {
      if (b.k === "gap") return "";
      if (b.k === "fence") return `<pre>${toml(b.text.join("\n"))}</pre>`;
      if (b.k === "li") return `<ul>${b.items.map((x) => `<li>${inline(x)}</li>`).join("")}</ul>`;
      if (b.k === "table") return `<div class="tb"><table>${b.rows.filter((x) => !/^\|[\s\-:|]+\|$/.test(x)).map((x, i) => `<tr>${x.slice(1, -1).split(/(?<!\\)\|/).map((y) => `<${i ? "td" : "th"}>${inline(y.trim().replace(/\\\|/g, "|"))}</${i ? "td" : "th"}>`).join("")}</tr>`).join("")}</table></div>`;
      return `<${TAG[b.k][0]}>${inline(b.text)}</${TAG[b.k][1]}>`;
    }).join("");
  }
  const editor = () => `<div class="sec ed"><div class="hd">${tx`<b>Editing: ${esc(ed.label)}</b>`}<span style="display:flex;gap:6px"><button class="mini" data-a="edno">${tx`Cancel`}</button><button class="mini" style="background:#0369a1;color:#fff" data-a="edok">${tx`Save`}</button></span></div>${ed.err ? `<div class="err" role="alert" style="white-space:pre-wrap">${esc(ed.err)}</div>` : ""}<textarea id="mdta" aria-label="Markdown" spellcheck="false" rows="${Math.min(34, ed.draft.split("\n").length + 3)}">${esc(ed.draft)}</textarea></div>`;
  function markdown() {
    const head = `<div class="sub"><span>schedules/${esc(cur)}.sched.md</span>${ed?.key === "all" ? "" : `<button class="mini" data-ed="all">${tx`Edit all`}</button>`}</div>`;
    if (ed?.key === "all") return head + editor();
    return `${head}<div class="doc">${D.sections.map((x) => {
      if (ed?.key === x.key) return editor();
      if (x.auto) return render(x.text);
      const id = x.key === "head" ? `schedule: ${cur}` : x.key === "extra" ? tx`Other notes` : x.key.startsWith("when:") ? `when: ${x.key.slice(5)}` : `job: ${x.key}`;
      return `<div class="sec ${(sel || "head") === x.key ? "on" : ""}" data-sel="${job(x.key) ? esc(x.key) : ""}" data-dbl="${esc(x.key)}"><div class="hd"><span class="idt">${esc(id)}</span><button class="mini" data-ed="${esc(x.key)}">${tx`Edit`}</button></div>${render(x.text)}</div>`;
    }).join("")}</div>`;
  }
  function startEdit(key) {
    const x = D.sections.find((s) => s.key === key);
    ed = { key, label: key === "all" ? tx`Whole file` : ours(x.label), draft: key === "all" ? D.raw : x.text, hash: D.hash, fresh: true };
    if (job(key)) sel = key;
    draw();
    $("mdta")?.focus({ preventScroll: true });
    $("mdta")?.closest(".sec").scrollIntoView({ block: "nearest" });
  }
  async function saveEdit() {
    if (!ed || busy) return;
    busy = true;
    const was = { raw: D.raw, positions: copy(D.positions || {}) };
    try {
      // The hash from when editing began, so that a change made elsewhere since is not lost.
      await api("/api/schedule/save", { id: cur, hash: ed.hash || D.hash, section: ed.key, text: ed.draft });
      if (D.schedule) undo.push(was);
      ed = null;
      say(tx`Saved, and the picture is up to date`);
      window.refreshObjects?.();
    } catch (e) {
      ed.err = e.message;
      ed.fresh = true;
    } finally {
      busy = false;
    }
    if (ed) { draw(); $("mdta").focus({ preventScroll: true }); } else { await load(true); reveal(); }
  }
  const reveal = () => { if (tab === "md" && sel) $("side").querySelector(".sec.on")?.scrollIntoView({ block: "nearest" }); };

  // ---- side panel ----
  const opts = (o, v) => Object.entries(o).map(([k, t]) => `<option value="${esc(k)}" ${k === v ? "selected" : ""}>${esc(t)}</option>`).join("");
  const line = (k, v, cls = "") => `<div class="li ${cls}"><span>${esc(k)}</span><b class="m2" style="padding-right:8px">${esc(v)}</b></div>`;
  function warn(list) {
    return list.length ? `<div class="warnbox bad">${list.map((i) => `<p>${esc(i.text)}</p>`).join("")}</div>` : "";
  }
  function side() {
    const run = mode === "run", tabs = run ? [["time", tx`Time`], ["log", tx`Log`], ["md", "Markdown"]] : [["set", tx`Settings`], ["md", "Markdown"]];
    if (!tabs.some((x) => x[0] === tab)) tab = tabs[0][0];
    $("tabs").innerHTML = tabs.map((x) => `<button data-tab="${x[0]}" class="${tab === x[0] ? "on" : ""}">${x[1]}</button>`).join("");
    const j = sel && job(sel);
    if (tab === "md") {
      if (ed && !ed.fresh && $("mdta")) return;
      if (ed) ed.fresh = false;
      $("side").innerHTML = markdown();
    } else if (tab === "log") {
      const e = D.batch?.events || [];
      $("side").innerHTML = `<ul id="log">${e.map((l) => `<li><time title="${esc(local(l.at))}">${clock(l.at)}</time><span style="overflow-wrap:anywhere">${esc(l.text)}</span></li>`).join("") || `<li><time></time><span>${tx`Not started yet.`}</span></li>`}</ul>`;
    } else if (tab === "time") $("side").innerHTML = (j ? runDetail(j) + `<h3>${tx`All jobs`}</h3>${timeline()}` : `${timeline()}<p style="margin-top:12px">${tx`Click a job to see when it started, how long it took and what it waits for.`}</p>${datasets()}${upcoming()}`);
    else $("side").innerHTML = j ? jobForm(j) : scheduleForm();
  }
  // The dates as the holiday table moves them, to check before they come.
  const upcoming = () => (D.upcoming?.length ? `<h3>${tx`Next starts`}</h3>` + D.upcoming.map((r) => line(tx`${r.date} (${LANGUAGE.weekday(r.date)})${r.slot.when ? ` ${r.label.replace(/ [\d:]+$/, "")}` : ""}`, `${clock(r.at).slice(0, 5)}${r.moved_from ? tx`, moved from ${r.moved_from.slice(5)}` : ""}`)).join("") : "");
  function timeline() {
    const b = D.batch?.batch, t0 = b?.started_at, bad = D.batch ? [] : D.issues.map((i) => ({ text: `${i.job ? tx`${job(i.job)?.name || i.job}: ` : ""}${i.text}` }));
    const span = Math.max(1000, t0 ? (b.ended_at ?? now()) - t0 : 0);
    return warn(bad) + (t0 ? `<div class="ax" style="margin-top:8px"><span>${clock(t0).slice(0, 5)}</span><span>${clock(t0 + span).slice(0, 5)}</span></div>` : "") + nodes().all.map(({ id, j: q, v }) => {
      const r = row(id), k = took(r);
      const bar = k != null && t0 ? `<i class="${r.status}" style="left:${Math.min(99, ((r.started_at - t0) / span) * 100)}%;width:${Math.min(100, (k / span) * 100)}%"></i>` : "";
      return `<button class="gt ${sel === q.id && (!v || !item || item === id) ? "on" : ""}" data-sel="${esc(q.id)}" ${v ? `data-at="${esc(id)}"` : ""} title="${esc(q.name)}"><span>${v ? `<i class="tag">${esc(v)}</i>` : ""}${esc(q.name)}</span><div>${bar}</div><span>${k == null ? "" : mins(k)}</span></button>`;
    }).join("");
  }
  function runDetail(j) {
    const all = row(j.id)?.items || [];
    if (!all.includes(item)) item = null;
    const id = item || j.id, r = row(id), b = D.batch?.batch, still = b && ["running", "paused"].includes(b.status);
    const latest = b && D.runs[D.runs.length - 1].run_no === b.run_no;
    let o = `<h3>${esc(item ? D.batch.names[item] : j.name)}</h3><p>${j.call ? `${esc(j.call)}<br>${WAIT[j.wait]}` : j.compare ? `<a class="open" href="/compare?id=${encodeURIComponent(j.compare)}">${esc(compareName(j))}</a>` : j.command.length ? `scripts/${esc(j.command.join(" "))}` : `${esc(j.pipeline)}${openPipe(j)}`}</p>${warn(problems(j.id))}`;
    if (all.length) {
      o += `<h3>${tx`List (${all.length} items${j.one_by_one ? tx`, one by one` : ""})`}</h3>` + all.map((x) => { const q = row(x); return `<button class="gt ${item === x ? "on" : ""}" data-item="${esc(x)}"><span>${esc(x.slice(j.id.length + 1))}</span><div style="background:none;height:auto;text-align:start" class="s-${q.status}">${esc(why(j, x).replace(/ [\d:]+$/, ""))}</div><span>${took(q) == null ? "" : mins(took(q))}</span></button>`; }).join("");
    }
    if (j.run_if) o += line(tx`Condition`, j.run_if);
    if (r?.message) o += `<div class="warnbox ${r.status === "failed" ? "bad" : ""}"><p>${esc(r.message)}</p></div>`;
    if (r?.status === "failed" && j.pipeline) o += SENT.html(j.pipeline);
    o += line(tx`State`, why(j, id));
    if (r?.progress && r.status === "run") o += line(tx`Step at work`, r.progress.stage) + line(tx`Done by this step`, tx`${r.progress.rows.toLocaleString(LANGUAGE.locale)} rows`);
    if (r) {
      o += line(tx`Start`, r.started_at ? stamp(r.started_at) : tx`Not started`) + line(r.status === "skipped" ? tx`Skipped` : tx`Done`, r.ended_at && over(r) ? stamp(r.ended_at) : tx`Not done`) + line(tx`Attempts`, r.attempt) + (r.worker ? line(tx`Machine`, r.worker) : "");
      if (r.rows != null) o += line(tx`Rows written`, r.rows.toLocaleString(LANGUAGE.locale));
      if (r.usage?.peak_mb) o += line(tx`Most RAM used`, r.usage.peak_mb < 1024 ? `${r.usage.peak_mb} MB` : `${(r.usage.peak_mb / 1024).toFixed(1)} GB`);
    }
    if (D.usual?.jobs[j.id]) o += line(tx`Usual time`, mins(D.usual.jobs[j.id]));
    if (r?.status === "done" && j.pipeline && b) o += outputs(b.id, id);
    if (r?.nodes?.length) o += nodeTimes(r.nodes, D.batch.usual_nodes?.[id] || {});
    const c = conds(j.id);
    if (c.length) {
      o += `<h3>${tx`Conditions (${j.any ? tx`any one` : tx`All`})`}</h3>` + c.map((k) => line(k.detail || ctext(k, j), k.met_at ? tx`${stamp(k.met_at)} met` : tx`Not met`, k.met_at ? "met" : "")).join("");
      if (r.released) o += `<p>${tx`Released by hand: ${esc(r.released)}`}</p>`;
      else if (still && latest && r.status === "wait" && c.some((k) => !k.met_at)) o += `<div class="row"><button data-a="release">${tx`Release, wait no more`}</button></div>`;
    }
    if (j.pipeline && b && ["done", "failed"].includes(r?.status) && document.body.matches(":not(.no-look)")) o += `<p><a class="open" href="/checks">${window.TEXT.shell.checks}</a></p>`;
    o += `<h3>${tx`Parameters`}</h3>` + (r?.params.length ? r.params.map((p) => line(tx`${p.name} (${FROM[p.from]})`, p.value)) : declared(j).map((k) => { const v = value(j, k); return line(tx`${k} (${FROM[v.from]})`, v.v || tx`none`); })).join("");
    if (latest && r && still && (["run", "retry"].includes(r.status)) && !r.stop) o += `<div class="row"><button data-a="stopjob">${tx`Stop ${all.length && !item ? tx`All items` : tx`this job`}`}</button></div>`;
    if (latest && r && ["done", "failed"].includes(b.status)) o += `<div class="row"><button data-a="from">${tx`Run again from this job`}</button>${r.status === "failed" ? `<button data-a="accept">${tx`Checked, count as done`}</button>` : ""}</div>`;
    return o;
  }
  // The files that a job wrote, asked for once.
  const wrote = new Map();
  function outputs(batch, id) {
    const at = `${batch} ${id}`, files = wrote.get(at);
    if (!files) {
      wrote.set(at, []);
      if (!document.body.classList.contains("no-look")) api(`/api/schedule/outputs?${new URLSearchParams({ batch, job: id })}`).then((v) => { wrote.set(at, v.files); if (v.files.length) draw(); }, () => {});
      return "";
    }
    return files.length ? `<h3>${tx`Files written`}</h3>${files.map((f) => `<div class="li"><span style="overflow-wrap:anywhere">${esc(f.path.startsWith("/") ? f.path.split("/").slice(-2).join("/") : f.path)}<br><small style="color:var(--dim)">${tx`${f.rows.toLocaleString(LANGUAGE.locale)} rows`}</small></span>${f.here ? `<a class="open" style="margin:0;padding-inline-end:8px" href="/api/output/download?path=${encodeURIComponent(f.path)}" download>${tx`Download`}</a>` : ""}</div>`).join("")}` : "";
  }
  // The slowest node first. One that worked together with another has no time of its own.
  function nodeTimes(nodes, usual) {
    const sec = (ms) => (ms < 60000 ? tx`${(ms / 1000).toFixed(ms < 9950 ? 1 : 0)} s` : mins(ms));
    const most = Math.max(1, ...nodes.map((n) => n.ms));
    const rows = [...nodes].sort((a, b) => b.ms - a.ms).map((n) => {
      const u = usual[n.node], slow = u != null && n.ms > 5000 && n.ms > u * 1.5;
      const own = !n.within || n.ms >= 100;
      const count = n.rows == null ? "" : n.rows.toLocaleString(LANGUAGE.locale) + (n.rejected ? `<br><small>${tx`${n.rejected.toLocaleString(LANGUAGE.locale)} more rows did not pass`}</small>` : "");
      return `<tr><td>${esc(n.node)}${n.within ? `<br><small>${tx`At the same time as ${esc(n.within)}`}</small>` : ""}<i style="width:${own ? (n.ms / most) * 100 : 0}%"></i></td><td>${count}</td><td>${u == null || !own ? "" : sec(u)}</td><td class="${slow ? "s-failed" : ""}">${own ? sec(n.ms) : ""}</td></tr>`;
    });
    return `<h3>${tx`Time of each step`}</h3><table class="nodes"><thead><tr><th>${tx`Step`}</th><th>${tx`Rows`}</th><th>${tx`Usual`}</th><th>${tx`This time`}</th></tr></thead><tbody>${rows.join("")}</tbody></table>`;
  }
  const input = (id, label, v, extra = "") => `<label>${label}<input id="${id}" value="${esc(v ?? "")}" ${extra}></label>`;
  const note = (v) => `<label>${tx`Description (goes into the Markdown)`}<textarea id="note" rows="2" style="margin-top:4px;color:var(--ink);font-size:14px">${esc(v)}</textarea></label>`;
  // Shown only when there is something to choose.
  function serverChoice(k, i) {
    const known = D.file_servers || [];
    if (!known.length && !k.connection) return "";
    const names = Object.fromEntries([["", tx`This machine or a network disk`], ...known.map((n) => [n, tx`Connection ${n}`])]);
    if (k.connection && !names[k.connection]) names[k.connection] = tx`${k.connection} (not found)`;
    return `<select data-cs="${i}" aria-label="${tx`Where the file is`}">${opts(names, k.connection || "")}</select>`;
  }
  function conditionForm(j) {
    const others = Object.fromEntries(D.schedules.filter((x) => x.id !== cur).map((x) => [x.id, x.name]));
    return `<h3>${tx`What it waits for before it starts`}</h3>${j.conditions.map((k, i) => `<div class="li"><span>${CONDITIONS[k.kind]}${k.kind === "schedule" ? `<select data-cv="${i}" aria-label="${tx`schedule`}">${others[k.value] ? "" : `<option value="${esc(k.value)}" selected>${tx`${esc(k.value)} (not found)`}</option>`}${opts(others, k.value)}</select>` : `<input data-cv="${i}" aria-label="${CONDITIONS[k.kind]}" value="${esc(k.value)}" ${k.kind === "time" ? "type=\"time\"" : ""}>`}${k.kind === "file" ? serverChoice(k, i) : ""}</span><button class="quiet" data-delc="${i}">${tx`Delete`}</button></div>`).join("") || `<p>${tx`No conditions. It starts when the jobs before it are done.`}</p>`}
      ${j.conditions.length > 1 ? `<label>${tx`Several conditions`}<select id="any"><option value="">${tx`All of them hold`}</option><option value="1" ${j.any ? "selected" : ""}>${tx`Any one of them holds`}</option></select></label>` : ""}
      <label>${tx`Add a condition`}<div class="add"><select id="newc">${opts(CONDITIONS)}</select><button data-a="addc" style="margin-top:4px">${tx`Add`}</button></div></label>
      ${j.conditions.length ? input("wait_limit", tx`Wait at most (e.g. 30m, 2h; 12 hours when empty)`, j.wait_limit) : ""}`;
  }
  function eachForm(j) {
    const p = ownList(j), from = !p && each(j), names = Object.fromEntries(declared(j).filter((k) => k !== "biz_date").map((k) => [k, k]));
    if (!Object.keys(names).length) return "";
    const order = () => `<label>${tx`Order`}<select id="one_by_one">${opts({ "": tx`May run at the same time`, 1: tx`One by one, stop when one fails` }, j.one_by_one ? "1" : "")}</select></label>`;
    if (from) return `<h3>${tx`Branches`}</h3><p style="font-size:13px">${tx`${esc(from.name)} of the schedule is a list (${esc(from.list.join(tx`, `))}) and this job uses it, so each item is a branch. To run it only once, give ${esc(from.name)} a value above.`}</p>${order()}`;
    return `<h3>${tx`Once for each item`}</h3><p style="font-size:13px">${tx`For example once for each region. Each item is tried again and resumed on its own. If several jobs need the same list, it is easier to put it in the parameters of the schedule.`}</p>
      <label>${tx`Which parameter has a list`}<select id="each">${opts({ "": tx`No, run once`, ...names }, p?.name || "")}</select></label>
      ${p ? `<label>${tx`List (separated by commas)`}<input id="eachlist" value="${esc(p.list.join(", "))}"></label>${order()}` : ""}`;
  }
  const compareName = (j) => D.compares.find((c) => c[0] === j.compare)?.[1] || j.compare;
  function jobForm(j) {
    const call = (j.call || "").split(" "), files = Object.fromEntries(D.pipes.map((p) => [p.file, p.file]));
    const type = j.call
      ? `<div class="two" style="grid-template-columns:96px 1fr"><label>${tx`Method`}<select id="method">${opts({ POST: "POST", GET: "GET", PUT: "PUT" }, call[0])}</select></label>${input("url", tx`Address`, call.slice(1).join(" "))}</div><label>${tx`When is it done`}<select id="wait">${opts(WAIT, j.wait)}</select></label>${j.wait === "poll" ? input("poll", tx`Address that tells the progress (the status_url in the reply when empty)`, j.poll) : ""}${input("secret", tx`Name of the secret (only the name; the value is in an environment variable)`, j.secret.join(", "))}<label class="ck"><input type="checkbox" id="repeatable" ${j.repeatable ? "checked" : ""}>${tx`The other side knows the request number, so it is safe to send again`}</label>`
      : j.compare ? `<label>${tx`Comparison`}<select id="compare">${opts(Object.fromEntries([...(D.compares.some((c) => c[0] === j.compare) ? [] : [[j.compare, tx`${j.compare} (not found, or has errors)`]]), ...D.compares]), j.compare)}</select></label><a class="open" href="/compare?id=${encodeURIComponent(j.compare)}">${tx`Open the comparison`}</a>`
      : j.command.length ? `<label>${tx`Command (a file in the scripts folder)`}<input id="script" value="${esc(j.command[0])}"></label>
      <label>${tx`Arguments (one on each line; \${param.biz_date} can be used)`}<textarea id="args" rows="3" style="margin-top:4px;color:var(--ink);font-size:14px">${esc(j.command.slice(1).join("\n"))}</textarea></label>
      ${input("secret", tx`Secrets (separated by commas; only names of environment variables)`, j.secret.join(", "))}<label class="ck"><input type="checkbox" id="repeatable" ${j.repeatable ? "checked" : ""}>${tx`It may run twice without harm, so try again by itself after a failure`}</label>`
      : `<label>${tx`Pipeline file`}<select id="pipeline">${files[j.pipeline] ? "" : `<option value="${esc(j.pipeline)}" selected>${tx`${esc(j.pipeline)} (not found, or has errors)`}</option>`}${opts(files, j.pipeline)}</select></label>${openPipe(j)}`;
    return `<h2>${esc(j.name)}</h2><p>${j.call ? tx`Calls another system so that it works along with this schedule.` : j.compare ? tx`Compares old and new for the business date. Differences that nobody has explained are told, but the jobs after it go on.` : j.command.length ? tx`Runs a command file of the project. It has succeeded when the exit code is 0.` : tx`Runs a pipeline.`}</p>${warn(problems(j.id))}${input("name", tx`Name`, j.name)}${note(j.note)}${type}
      <h3>${tx`Comes after`}</h3>${j.after.map((a) => `<div class="li"><span>${esc(job(a).name)}</span><button class="quiet" data-cut="${esc(a)}|${esc(j.id)}">${tx`Delete`}</button></div>`).join("") || `<p>${tx`It comes after no other job.`}</p>`}
      ${j.after.length > 1 ? `<label>${tx`When it can start`}<select id="after_any"><option value="">${tx`When all of them are done`}</option><option value="1" ${j.after_any ? "selected" : ""}>${tx`When the first of them is done`}</option></select></label>` : ""}
      <label>${tx`Add a job it comes after`}<select id="up"><option value="">${tx`Choose a job`}</option>${S().jobs.filter((q) => q !== j && !j.after.includes(q.id)).map((q) => `<option value="${esc(q.id)}">${esc(q.name)}</option>`).join("")}</select></label>
      <h3>${tx`Whether this branch runs`}</h3>${input("run_if", tx`Condition. When it does not hold, this job and those that only follow it are skipped (always runs when empty)`, j.run_if, `placeholder="param.region = 'HK'"`)}
      <p style="font-size:13px">${tx`You can use ${S().whens.length ? tx`<code>when</code>, ` : ""}<code>param.name</code>, <code>schedule.biz_date</code>${j.after.length && !j.after_any ? tx`, <code>${esc(j.after[0])}.rows</code>, <code>${esc(j.after[0])}.status</code>` : ""}.`}</p>
      ${hasDeadline() || j.backup || j.late_ok ? `<h3>${tx`Deadline`}</h3><label>${tx`this job`}<select id="role">${opts({ "": tx`Must finish before the deadline`, late_ok: tx`May be late`, backup: tx`Backup: runs only when the deadline has passed` }, j.backup ? "backup" : j.late_ok ? "late_ok" : "")}</select></label>` : ""}
      <h3>${tx`Parameters`}</h3><p style="font-size:13px">${tx`${j.call ? tx`Also sent to the other side.` : j.command.length ? tx`Given to the command as environment variables PARAM_name.` : ""}When empty, the value of the schedule is used, and then the pipeline default.`}</p>
      ${declared(j).filter((k) => k !== ownList(j)?.name).map((k) => { const v = value(j, k), i = value(j, k, false); return `<div class="li ${v.from === "none" ? "bad" : ""}"><span style="display:grid;grid-template-columns:1fr 1fr;gap:2px 8px;align-items:center;padding-inline-end:7px"><b style="font-family:var(--mono);font-size:13px;text-align:start">${esc(k)}</b><input data-jp="${esc(k)}" aria-label="${tx`From ${esc(k)}`}" value="${esc(own(j, k) ?? "")}" placeholder="${esc(i.v || tx`to be filled in`)}"><small style="grid-column:1/3;color:${v.from === "none" ? "#fda4af" : v.from === "job" ? "#fcd34d" : "var(--dim)"}">${v.from === "none" ? tx`This value is missing, so it cannot start` : tx`From the ${FROM[v.from]}`}</small></span></div>`; }).join("")}
      ${eachForm(j)}
      ${conditionForm(j)}
      <h3>${tx`When it fails`}</h3><label>${tx`Try again after machine or network problems, at most${retrySelect("retry", j.retry, D.above.job.retry)}`}</label>
      <p>${j.command.length ? tx`Exit code 75 means “try again later” and is tried again by itself. Any other code stops and waits for someone, unless it may run twice (above).` : j.call ? tx`A retry carries the same request number. When it is not known whether the other side got the request, and it does not know request numbers, the job stops and waits for someone to confirm.` : tx`Problems in the data or settings are not tried again; they wait for someone. When memory runs out it tries once more with twice the memory.`}</p>
      ${input("timeout", j.call ? tx`Wait for the other side at most (e.g. 30m; ${D.above.job.timeout.value || tx`12 hours`} when empty)` : tx`Run at most (e.g. 2h; ${D.above.job.timeout.value ? ` ${D.above.job.timeout.value}` : tx`no limit`} when empty)`, j.timeout)}
      ${j.pipeline ? `<h3>${tx`Size`}</h3><div class="two">${input("memory_mb", tx`RAM (MB)`, j.memory_mb, 'type="number" min="1"')}${input("cores", tx`CPU cores`, j.cores, 'type="number" min="1"')}</div><p style="font-size:13px">${tx`Usually left empty. The size of a Worker that Kubernetes opens then comes from the last runs.`}</p>` : ""}
      <button data-a="del" style="margin-top:16px">${tx`Delete this job`}</button>`;
  }
  const hasDeadline = () => !!S().deadline || S().whens.some((w) => w.deadline);
  const startFields = (w, n) => {
    const f = (k, label, v, hint) => `<label>${label}<input data-w="${n}" data-f="${k}" value="${esc(v ?? "")}" placeholder="${esc(hint)}"></label>`;
    return `<div class="two">${f("start", tx`Time (may be several)`, w.start.join(", "), "22:00")}${f("days", tx`Days (every business day when empty)`, w.days, "month_end - 1")}</div>
      <div class="two"><label>${tx`On a holiday`}<select data-w="${n}" data-f="holiday" ${w.days ? "" : "disabled"}>${opts(HOLIDAY, w.holiday === "before" ? "" : w.holiday)}</select></label>${f("deadline", tx`Deadline (optional)`, w.deadline, tx`06:30 or 2h`)}</div>`;
  };
  function startForm(s) {
    const list = s.whens.map((w, n) => `<div class="li" style="display:block"><div class="two"><label>${tx`Id`}<input data-w="${n}" data-f="id" value="${esc(w.id)}"></label><label>${tx`Name`}<input data-w="${n}" data-f="name" value="${esc(w.name)}"></label></div>${startFields(w, n)}
      <label>${tx`Parameters only for this start`}<input data-w="${n}" data-f="params" value="${esc(w.params.map((p) => `${p.name}=${p.list?.length ? p.list.join("|") : p.value}`).join(", "))}" placeholder="report=monthly"></label><button class="quiet" data-delw="${n}">${tx`Delete`}</button></div>`).join("");
    return `<h3>${tx`When it starts`}</h3>${s.whens.length ? list : startFields(s, "")}
      <p style="font-size:13px">${tx`Days can be <code>20</code>, <code>mon, fri</code>, <code>month_end - 1</code> (business days) or <code>month_end - 1d</code> (calendar days). Times can be <code>10:00, 14:00</code> or <code>09:00-17:00/30m</code>; <code>manual</code> starts only by hand.`}</p>
      <button data-a="addw">${s.whens.length ? tx`Add a start` : tx`Use several starts, each with its own parameters`}</button>${upcoming()}`;
  }
  const retrySelect = (id, now, usual) => `<select id="${id}"><option value="">${tx`${usual.value} times (${esc(usual.from)})`}</option>${[...new Set([0, 1, 2, 3, 5, 10, now ?? 0])].sort((a, b) => a - b).map((n) => `<option value="${n}" ${n === now ? "selected" : ""}>${tx`${n} times`}</option>`).join("")}</select>`;
  function scheduleForm() {
    const s = S(), cals = Object.fromEntries(D.calendars.map((c) => [c.id, c.name]));
    const using = (k) => s.jobs.filter((j) => declared(j).includes(k) && own(j, k) === undefined).length;
    return `<h2>${esc(s.name)}</h2><p>${tx`Click a job in the picture to change its settings.`}</p>${warn(problems(null))}${input("name", tx`Name`, s.name)}${note(s.note)}
      <div><label>${tx`Calendar`}<select id="calendar"><option value="">${tx`${esc(cals[D.above.calendar.value] || D.above.calendar.value)} (${esc(D.above.calendar.from)})`}</option>${!s.calendar || cals[s.calendar] ? "" : `<option value="${esc(s.calendar)}" selected>${tx`${esc(s.calendar)} (not found)`}</option>`}${opts(cals, s.calendar)}</select></label></div>
      <p style="font-size:13px"><a href="/calendar#${encodeURIComponent(s.calendar || D.above.calendar.value)}">${tx`See the days of the calendar`}</a></p>
      ${startForm(s)}
      ${datasets()}
      <h3>${tx`Parameters`}</h3><p style="font-size:13px">${tx`A pipeline with a parameter of the same name takes the value here instead of its default. A job can have its own value. When the value is a list, the jobs that use it split into branches, and jobs that do not use it run once after all branches have finished.`}</p>
      <div class="li"><span><b>biz_date</b> <span class="idt">${tx`variable`}</span>${tx`<br>Given by itself, no need to write it. In a backfill it is the day you choose`}</span></div>
      ${D.slots?.length > 1 ? `<div class="li"><span><b>run_time</b> <span class="idt">${tx`variable`}</span>${tx`<br>The start time of this run, e.g. 1030. Use it in the path of an output to keep the runs apart`}</span></div>` : ""}
      ${s.params.map((p, n) => `<div class="li"><span style="display:grid;grid-template-columns:1fr 1fr;gap:7px"><input data-pk="${n}" aria-label="${tx`Name of the parameter`}" value="${esc(p.name)}"><input data-pv="${n}" aria-label="${tx`From ${esc(p.name)}`}" value="${esc(p.list?.length ? p.list.join(", ") : p.value)}"><small style="grid-column:1/3;color:var(--dim)">${tx`${p.list?.length ? tx`A list separated by commas, one branch for each item` : p.value.includes("${") ? tx`A variable, e.g. ${esc(calc(p.value))}` : tx`A fixed value`}, ${using(p.name) ? tx`${using(p.name)} jobs use it` : tx`No job uses it`}`}</small><label class="ck" style="grid-column:1/3;margin:0"><input type="checkbox" data-pl="${n}" ${p.list?.length ? "checked" : ""}>${tx`One branch for each item, at the same time`}</label></span><button class="quiet" data-delp="${n}">${tx`Delete`}</button></div>`).join("")}
      <div style="display:flex;gap:7px">${s.params.some((p) => p.name === "region") ? "" : `<button data-a="addr">${tx`Add regions`}</button>`}<button data-a="addp">${tx`Add a parameter`}</button></div>
      <p style="font-size:13px">${tx`The value can be fixed or a variable, such as <code>\${schedule.prev_biz_date}</code> or <code>\${schedule.month_end}</code>.`}</p>
      <label>${tx`The business day before`}<select id="previous">${opts({ required: tx`Waits for the day before to finish`, independent: tx`Days do not wait for each other` }, s.previous)}</select></label>
      ${input("first_date", tx`From which day (no limit when empty)`, s.first_date, "type=\"date\"")}
      <label>${tx`When the schedule it waits for has a rest day`}<select id="when_off">${opts({ ask: tx`Stop and wait for someone`, latest: tx`Use its result of the last business day` }, s.when_off)}</select></label>
      <h3>${tx`Whom to tell when it fails`}</h3>${warn(D.warnings)}${s.alert && !s.alert.length ? "" : input("alert", tx`Email addresses or channel names, separated by commas (${D.above.alert.value.length ? ` ${D.above.alert.value.join(", ")}` : tx`tell nobody`} when empty, ${D.above.alert.from})`, (s.alert || []).join(", "), "placeholder=\"ops@example.com, ops_chat\"")}
      ${D.above.alert.value.length || (s.alert && !s.alert.length) ? `<label class="ck"><input type="checkbox" id="alert_none" ${s.alert && !s.alert.length ? "checked" : ""}>${tx`This schedule tells nobody`}</label>` : ""}
      <p style="font-size:13px">${tx`A channel is a webhook of Teams, Slack and the like. Its address is in an environment variable of the same name, not in the file.`}</p>
      ${D.above.alert_now.length ? `<button data-a="testalert">${tx`Send a test message`}</button>` : ""}
      <h3>${tx`Defaults for the jobs`}</h3><label>${tx`Try again after machine or network problems, at most${retrySelect("s_retry", s.retry, D.above.retry)}`}</label>
      ${input("s_timeout", tx`Run at most (e.g. 2h; ${D.above.timeout.value ? ` ${D.above.timeout.value}` : tx`no limit`} when empty)`, s.timeout)}`;
  }

  // ---- questions ----
  function ask(title, text, fields, yes) {
    const d = $("ask");
    d.innerHTML = `<form method="dialog"><h2>${esc(title)}</h2>${text ? `<p>${esc(text)}</p>` : ""}${fields.map((f) => (f.type === "checkbox" ? `<label class="ck"><input type="checkbox" name="${f.name}">${esc(f.label)}</label>` : `<label>${esc(f.label)}<input name="${esc(f.name)}" type="${f.type || "text"}" value="${esc(f.value ?? "")}" placeholder="${esc(f.hint ?? "")}" ${f.need ? "required" : ""} ${f.pattern ? `pattern="${f.pattern}"` : ""}></label>`)).join("")}<div class="row"><button value="" formnovalidate>${tx`Cancel`}</button><button class="main" value="ok">${esc(yes)}</button></div></form>`;
    d.returnValue = "";
    d.showModal();
    return new Promise((done) => {
      d.onclose = () => {
        if (d.returnValue !== "ok") return done(null);
        const f = d.querySelector("form");
        done(Object.fromEntries(fields.map((x) => [x.name, x.type === "checkbox" ? f.elements[x.name].checked : f.elements[x.name].value.trim()])));
      };
    });
  }
  const manualFields = () => [...new Set([...P().map((p) => p.name), ...S().jobs.filter((j) => j.pipeline).flatMap((j) => declared(j))])].filter((k) => !["biz_date", "run_time"].includes(k)).map((k) => ({ name: `p.${k}`, label: k, hint: S().jobs.some((j) => each(j)?.name === k) ? tx`The whole list when empty` : tx`The usual value when empty` }));
  const manualOf = (v) => Object.entries(v).filter(([k, x]) => k.startsWith("p.") && x).map(([k, x]) => ({ name: k.slice(2), value: x }));
  async function fillDates(from) {
    const kinds = S().whens.length > 1 || D.slots?.length > 1;
    const v = await ask(tx`Backfill`, tx`Follows the days and the calendar of the schedule, from the oldest day. Days that are done are not run again.`, [
      { name: "from", label: tx`From`, type: "date", value: from || day, need: true },
      { name: "to", label: tx`To`, type: "date", value: day > D.today ? D.today : day, need: true },
      ...(kinds ? [{ name: "at", label: tx`Only this start (all when empty, e.g. ${S().whens[0]?.id || D.slots[0].key})` }] : []),
      { name: "redo", label: tx`Also run days that are done`, type: "checkbox" },
    ], tx`Start backfill`);
    if (v) act("backfill", { from: v.from, to: v.to, at: v.at, redo: v.redo }, (r) => {
      if (!r.runs.length) return tx`There is nothing to backfill in these days`;
      // To where the work is now.
      day = r.runs[0].date; month = `${day.slice(0, 7)}-01`; slot = runNo = null;
      return tx`${r.runs.length} runs are planned`;
    });
  }

  // ---- moving between schedules ----
  // Build shows how a schedule is set up, Monitor how it runs. The address says which.
  const asked = () => (new URLSearchParams(location.search).get("m") === "build" ? "edit" : "run");
  function setMode(m) {
    mode = m;
    history.replaceState(null, "", `/schedule${m === "edit" ? "?m=build" : ""}${location.hash}`);
  }
  window.unsaved = () => !!ed && !!D && ed.draft !== (ed.key === "all" ? D.raw : D.sections?.find((s) => s.key === ed.key)?.text);
  function zoom(id, el) {
    const go = async () => {
      ed = null; undo = []; sel = item = spread = null; day = slot = month = runNo = null; D = null;
      cur = id; mode = asked(); tab = "time";
      history.replaceState(null, "", id ? `#${id}` : location.pathname + location.search);
      await load(true);
    };
    if (!document.startViewTransition || matchMedia("(prefers-reduced-motion: reduce)").matches) return go();
    const old = cur, clear = () => { $("view").style.viewTransitionName = ""; document.querySelectorAll(".tile").forEach((t) => { t.style.viewTransitionName = ""; }); };
    (el || $("view")).style.viewTransitionName = "zoom";
    document.startViewTransition(async () => {
      clear();
      await go();
      const n = id ? $("view") : document.querySelector(`[data-open="${CSS.escape(old)}"]`);
      if (n) n.style.viewTransitionName = "zoom";
    }).finished.finally(clear);
  }
  const shift = (n) => { const d = new Date(`${D.month}T12:00`); d.setMonth(d.getMonth() + n); return `${d.getFullYear()}-${p2(d.getMonth() + 1)}-01`; };

  /** Another month, and its newest day with a run, so that the buttons are about what is shown. */
  async function toMonth(n) {
    month = shift(n);
    await load(false);
    const days = D.days.filter((x) => !["off", "unknown"].includes(x.status)).map((x) => x.date);
    const next = days.filter((x) => x <= D.today).pop() || days[0];
    if (next) { day = next; slot = runNo = null; }
    await load(true);
  }

  // ---- events ----
  // One value of a list, or the whole job.
  const target = () => (item ? { id: item, name: D.batch.names[item] } : job(sel));
  const COMMANDS = {
    home: () => zoom(null),
    new: async () => {
      const v = await ask(tx`New schedule`, tx`Makes a file in the schedules folder.`, [{ name: "id", label: tx`Name (letters, digits and _)`, need: true, pattern: "[A-Za-z][A-Za-z0-9_]*" }, { name: "name", label: tx`Title (optional)` }], tx`Create`);
      if (v && (await act("create", v, tx`Created`))) { setMode("edit"); zoom(v.id); window.refreshObjects?.(); }
    },
    prevm: () => toMonth(-1),
    nextm: () => toMonth(1),
    auto: () => act("enable", { on: !D.enabled }, (r) => (r.from ? tx`Next is ${r.from}. From then on it starts by itself` : tx`Automatic start is off. You can still start it by hand`)),
    start: () => act("start", { date: day, at: D.slot, redo: D.date_status === "skipped" }),
    startwith: async () => { const v = await ask(tx`Start ${day}`, tx`Only for this run. It is kept in the log.`, manualFields(), tx`Start`); if (v) act("start", { date: day, at: D.slot, params: manualOf(v), redo: D.date_status === "skipped" }); },
    redo: async () => { const v = await ask(tx`Start ${day} over`, tx`Every job runs again and replaces its result. The log of the last run is kept.`, manualFields(), tx`Run again`); if (v) act("start", { date: day, at: D.slot, params: manualOf(v), redo: true }); },
    pause: async () => {
      const batch = D.batch.batch.id;
      if (!going()) return act("pause", { batch });
      const v = await ask(tx`Pause`, tx`No new jobs will start. You can continue later.`, [{ name: "now", label: tx`Also stop the running jobs now. Results that are not complete are not published`, type: "checkbox" }], tx`Pause`);
      if (v) act(v.now ? "stop" : "pause", { batch });
    },
    halt: () => act("stop", { batch: D.batch.batch.id }),
    stopjob: async () => { if (await ask(tx`Stop “${target().name}”`, tx`A result that is not complete is not published. You can resume later. Other jobs go on.`, [], tx`Stop`)) act("stop", { batch: D.batch.batch.id, job: target().id }); },
    testalert: () => act("test_alert", {}, (r) => tx`Sent to ${r.sent.join(tx`, `)}`),
    resume: () => act("resume", { batch: D.batch.batch.id }),
    from: async () => { const n = target().name; if (await ask(tx`Run again from “${n}”`, tx`This job and those after it run again. Nothing else changes. ${item ? tx`Other branches do not run again.` : ""}`, [], tx`Run again`)) act("resume", { batch: D.batch.batch.id, job: target().id }); },
    skip: async () => { const v = await ask(tx`Skip ${day}`, tx`This day will not run. Later days can go on.`, [{ name: "reason", label: tx`Reason`, need: true }], tx`Skipped`); if (v) act("skip", { date: day, at: D.slot, ...v }); },
    release: async () => { const v = await ask(tx`Release “${target().name}”`, tx`Waits no more and starts at once.`, [{ name: "reason", label: tx`Reason`, need: true }], tx`Release`); if (v) act("release", { batch: D.batch.batch.id, job: target().id, ...v }); },
    accept: async () => { const v = await ask(tx`Count “${target().name}” as done`, tx`This job will not run again and the jobs after it go on. First make sure that the result is really there.`, [{ name: "reason", label: tx`What did you check`, need: true }], tx`Count as done`); if (v) act("accept", { batch: D.batch.batch.id, job: target().id, ...v }); },
    fill: () => fillDates(D.blocked_by),
    fillfrom: () => fillDates(D.blocked_by),
    add: () => addJob("", sel),
    addapi: () => addJob("api", sel),
    addcmd: () => addJob("command", sel),
    addcmp: () => addJob("compare", sel),
    addw: () => edit((s) => {
      let n = Math.max(2, s.whens.length + 1);
      while (s.whens.some((w) => w.id === `start_${n}`)) n++;
      // The start that the schedule had becomes the first of its kinds.
      if (!s.whens.length) {
        s.whens.push({ id: "daily", name: tx`Usual`, note: "", days: s.days, holiday: s.holiday, start: s.start, deadline: null, params: [] });
        [s.start, s.days, s.holiday] = [[], "", ""];
      }
      s.whens.push({ id: `start_${n}`, name: "", note: "", days: "month_end", holiday: "", start: ["22:00"], deadline: null, params: [] });
    }, tx`Added. Change the days and the time`),
    del: async () => {
      if (S().jobs.length < 2) return say(tx`A schedule needs at least one job`);
      const id = sel;
      sel = null;
      await edit((s) => { s.jobs = s.jobs.filter((j) => j.id !== id); s.jobs.forEach((j) => { j.after = j.after.filter((a) => a !== id); }); }, tx`Deleted. You can undo it`);
    },
    addc: () => {
      const kind = $("newc").value, other = D.schedules.find((x) => x.id !== cur);
      if (kind === "schedule" && !other) return say(tx`No other schedules`);
      edit((s) => { job(sel, s).conditions.push({ kind, value: kind === "schedule" ? other.id : EXAMPLE[kind].replace(/\$\{env\.raw_dir\}\//, job(sel).pipeline ? "$&" : "") }); });
    },
    addr: () => edit((s) => { s.params.push({ name: "region", value: "HK" }); }),
    addp: () => edit((s) => { let n = 1; while (s.params.some((p) => p.name === `param_${n}`)) n++; s.params.push({ name: `param_${n}`, value: "" }); }),
    tidy: async () => { keep(); D.positions = arrange(S()); await sendLayout(); draw(); },
    undo: back,
    spread: () => { spread = !isSpread(); draw(); },
    top: () => { sel = null; tab = "set"; draw(); },
    edok: saveEdit,
    edno: () => { ed = null; draw(); reveal(); },
  };
  document.addEventListener("click", (e) => {
    if (e.target.closest("[data-settle]")) return void SENT.click(e, draw, say);
    const t = e.target.closest("[data-open],[data-slot],[data-delw],[data-filt],[data-mode],[data-day],[data-tab],[data-a],[data-cut],[data-delc],[data-delp],[data-ed],[data-item],[data-sel]");
    if (!t || t.disabled) return;
    const d = t.dataset;
    if (d.ed) return startEdit(d.ed);
    if (d.a) return COMMANDS[d.a]();
    if (d.item) { item = item === d.item ? null : d.item; return draw(); }
    if (d.open) return zoom(d.open, t);
    if (d.filt) { filter = d.filt; return draw(); }
    if (d.slot != null) { slot = d.slot; runNo = null; return load(true); }
    if (d.delw) return edit((s) => {
      const [w] = s.whens.splice(+d.delw, 1);
      if (!s.whens.length) [s.start, s.days, s.holiday, s.deadline] = [w.start, w.days, w.holiday, w.deadline || s.deadline];
    }, tx`Deleted. You can undo it`);
    if (d.day) { day = d.day; slot = runNo = null; setMode("run"); return load(true); }
    if (d.tab) { tab = d.tab; draw(); return reveal(); }
    if (d.cut) { const [a, b] = d.cut.split("|"); return edit((s) => { job(b, s).after = job(b, s).after.filter((x) => x !== a); }, tx`The connection is deleted. You can undo it`); }
    if (d.delp) return edit((s) => { s.params.splice(+d.delp, 1); });
    if (d.delc) return edit((s) => { const j = job(sel, s); j.conditions.splice(+d.delc, 1); if (!j.conditions.length) j.any = false; });
    if ("sel" in d) { if ((sel === (d.sel || null) && item === (d.at || null)) || getSelection().toString()) return; sel = d.sel || null; item = d.at || null; draw(); }
  });
  document.addEventListener("change", (e) => {
    const { id, value: raw, checked } = e.target, v = raw?.trim(), { cv, cs, pk, pv, jp, pl, w, f } = e.target.dataset;
    if (e.target.closest("dialog") || id === "mdta" || id === "newc") return;
    if (id === "run") { runNo = +raw; return load(true); }
    if (id === "up") return v ? link(v, sel) : undefined;
    const clean = (t) => t.replace(/[\r\n]/g, " ");
    edit((s) => {
      const j = sel && job(sel, s);
      if (f) {
        const x = w === "" ? s : s.whens[+w];
        if (f === "start") x.start = words(v);
        else if (f === "params") {
          x.params = words(v).map((t) => { const [name, ...rest] = t.split("="), val = rest.join("=").trim(), list = val.split("|").map((y) => y.trim()).filter(Boolean); return { name: name.trim(), value: list.length > 1 ? "" : val, list: list.length > 1 ? list : [] }; });
        } else x[f] = v || (f === "deadline" ? null : "");
        if (f === "days" && !v) x.holiday = "";
        return;
      }
      if (id === "script" || id === "args") { j.command = [$("script").value.trim(), ...$("args").value.split("\n").map((t) => t.trim()).filter(Boolean)]; return; }
      if (id === "secret") { j.secret = words(v); return; }
      if (id === "role") { j.backup = v === "backup"; j.late_ok = v === "late_ok"; return; }
      if (pk != null) { s.params[+pk].name = v; return; }
      if (pl != null) { const p = s.params[+pl], l = p.list || []; [p.value, p.list] = checked ? ["", p.value ? words(p.value) : ["HK", "JP"]] : [l[0] || "", []]; return; }
      if (pv != null && s.params[+pv].list?.length) { const l = words(v); if (!l.length) { say(tx`The list cannot be empty`); return false; } s.params[+pv].list = l; return; }
      if (pv != null) { s.params[+pv].value = clean(v); return; }
      if (jp != null) { j.params = j.params.filter((p) => p.name !== jp); if (v) j.params.push({ name: jp, value: clean(v) }); return; }
      if (cs != null) { const k = j.conditions[+cs]; if (v) { k.connection = v; k.value = k.value.replace(/^\$\{env\.raw_dir\}\//, ""); } else delete k.connection; return; }
      if (cv != null) { if (!v) { say(tx`The condition cannot be empty`); return false; } j.conditions[+cv].value = v; return; }
      if (id === "method" || id === "url") { j.call = `${$("method").value} ${$("url").value.trim()}`; return; }
      if (id === "any") { j.any = !!v; return; }
      if (id === "after_any") { j.after_any = !!v; return; }
      if (id === "memory_mb" || id === "cores") { j[id] = +v || null; return; }
      if (id === "retry") { j.retry = v === "" ? null : +v; return; }
      if (id === "s_retry") { s.retry = v === "" ? null : +v; return; }
      if (id === "s_timeout") { s.timeout = v || null; return; }
      if (id === "each") {
        const was = ownList(j)?.list || [value(j, v).v || "HK"];
        j.params = j.params.filter((p) => p.name !== v && !p.list?.length);
        if (v) j.params.push({ name: v, value: "", list: was }); else j.one_by_one = false;
        return;
      }
      if (id === "eachlist") { const list = words(v); if (!list.length) { say(tx`The list cannot be empty`); return false; } ownList(j).list = list; return; }
      if (id === "one_by_one") { j.one_by_one = !!v; return; }
      if (id === "alert_none") { s.alert = checked ? [] : null; return; }
      if (id === "alert") { s.alert = words(v).length ? words(v) : null; return; }
      if (id === "repeatable") { j.repeatable = checked; return; }
      if (id === "wait") { j.wait = v; if (v !== "poll") j.poll = null; return; }
      if (["poll", "timeout", "wait_limit", "run_if"].includes(id)) { j[id] = v || null; return; }
      if (id === "first_date") { s.first_date = v || null; return; }
      if (id === "name" && !v) { say(tx`The name cannot be empty`); return false; }
      (j || s)[id] = id === "name" ? clean(v) : v;
    }).then((ok) => { if (!ok) draw(); });
  });
  document.addEventListener("dblclick", (e) => { const t = e.target.closest("[data-dbl]"); if (t && !e.target.closest("button")) startEdit(t.dataset.dbl); });
  document.addEventListener("input", (e) => { if (e.target.id === "mdta" && ed) ed.draft = e.target.value; });
  document.addEventListener("keydown", (e) => {
    if (e.target.id !== "mdta") return;
    if ((e.metaKey || e.ctrlKey) && e.key === "s") { e.preventDefault(); saveEdit(); } else if (e.key === "Escape" && !e.isComposing) COMMANDS.edno();
  });
  document.addEventListener("pointerdown", () => { dragging = true; }, true);
  for (const n of ["pointerup", "pointercancel"]) addEventListener(n, () => setTimeout(() => { dragging = false; }), true);

  $("view").addEventListener("pointerdown", (e) => {
    const port = e.target.closest("[data-port]"), box = e.target.closest("[data-job]");
    if (!box || e.button || e.target.closest(".addn,.ds a")) return;
    const id = box.dataset.job, x0 = e.clientX, y0 = e.clientY, [ox, oy] = pos(id), area = $("world").getBoundingClientRect();
    const at = (q) => [(q.clientX - area.left) / scale, (q.clientY - area.top) / scale];
    let moved = false;
    const move = (q) => {
      if (mode === "run" || (!moved && Math.hypot(q.clientX - x0, q.clientY - y0) < 5)) return;
      if (port) { moved = true; const z = at(q); $("wire").setAttribute("d", path(pos(id), [z[0], z[1] - H / 2], 0)); return; }
      if (!moved) keep();
      moved = true;
      D.positions[id] = [Math.round(Math.max(20, ox + (q.clientX - x0) / scale)), Math.round(Math.max(14, oy + (q.clientY - y0) / scale))];
      canvas();
    };
    const up = (q) => {
      removeEventListener("pointermove", move); removeEventListener("pointerup", up); removeEventListener("pointercancel", up);
      if (port && moved) {
        const z = at(q), p = pos(id), to = S().jobs.find((b) => z[0] > pos(b.id)[0] - 20 && z[0] < pos(b.id)[0] + W + 10 && z[1] > pos(b.id)[1] - 12 && z[1] < pos(b.id)[1] + H + 12);
        $("wire")?.setAttribute("d", "");
        if (to) link(id, to.id);
        else if (z[0] > p[0] + W + 30 || Math.abs(z[1] - p[1] - H / 2) > 60) addJob("", id, [Math.round(Math.max(20, z[0])), Math.round(Math.max(14, z[1] - H / 2))]);
        return;
      }
      if (moved) { sendLayout(); } else { sel = id; item = box.dataset.at || null; if (tab === "log") tab = "time"; if (mode === "edit" && tab !== "md") tab = "set"; }
      draw();
      reveal();
    };
    addEventListener("pointermove", move); addEventListener("pointerup", up); addEventListener("pointercancel", up);
  });
  $("view").addEventListener("click", (e) => { if (mode === "edit" && sel && !e.target.closest("[data-job],[data-cut]") && Date.now() - (addJob.t || 0) > 600) { sel = null; draw(); } });
  $("view").addEventListener("keydown", (e) => { const k = e.target.closest?.("[data-job]"); if (k && (e.key === "Enter" || e.key === " ") && e.target === k) { e.preventDefault(); sel = k.dataset.job; item = k.dataset.at || null; if (tab !== "md") tab = mode === "edit" ? "set" : "time"; draw(); reveal(); } });
  addEventListener("resize", canvas);
  addEventListener("hashchange", () => { const id = location.hash.slice(1) || null; if (id !== cur) zoom(id); });

  // Look often while something runs, seldom otherwise, never while the tab is hidden.
  (async function watch() {
    let n = 0;
    cur = location.hash.slice(1) || null;
    mode = asked();
    // The overview links to a run of a day.
    const q = new URLSearchParams(location.search);
    day = q.get("date");
    slot = q.get("at");
    connected();
    addEventListener("focus", connected);
    await load(true);
    if (q.get("new")) document.querySelector("[data-a=new]")?.click();
    for (;;) {
      await new Promise((r) => setTimeout(r, 1000));
      n++;
      if (!document.hidden && !busy && (moving() || n % 3 === 0)) await load(false);
    }
  })();
})();
