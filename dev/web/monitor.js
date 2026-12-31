// The overview of Monitor: how the runs of a month went, day by day, and the services.
(() => {
  "use strict";

  const body = document.getElementById("body");
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.monitor, { icon } = window.ICONS;
  // What needs a person first.
  const GROUPS = [
    ["bad", ["failed", "missed"], T.failed], ["warn", ["paused"], T.paused], ["run", ["running"], T.running],
    ["warn", ["queued", "hold"], T.waiting], ["ok", ["done"], T.done], ["", ["next"], T.planned], ["", ["skipped"], T.skipped],
  ];
  let M = null, services = null, month = "", day = "", problem = "";

  const zoneOf = (id) => M.schedules.find((s) => s.id === id)?.timezone || M.timezone;
  const time = (ms, zone) => new Intl.DateTimeFormat("en-GB", { hour: "2-digit", minute: "2-digit", timeZone: zone }).format(ms);
  const date = (d, o) => new Intl.DateTimeFormat(LANGUAGE.locale, { timeZone: "UTC", ...o }).format(new Date(`${d}T00:00Z`));
  function long(ms) {
    const s = Math.max(0, Math.round(ms / 1000)), m = Math.floor(s / 60);
    return s < 60 ? `${s} s` : m < 60 ? `${m} min ${s % 60} s` : `${Math.floor(m / 60)} h ${m % 60} min`;
  }
  const move = (d, by) => {
    const x = new Date(`${d.slice(0, 7)}-01T00:00Z`);
    x.setUTCMonth(x.getUTCMonth() + by);
    return x.toISOString().slice(0, 10);
  };

  function calendar() {
    const first = new Date(`${M.month}T00:00Z`), before = first.getUTCDay(), days = new Date(Date.UTC(first.getUTCFullYear(), first.getUTCMonth() + 1, 0)).getUTCDate();
    let cells = "<span></span>".repeat(before);
    for (let n = 1; n <= days; n++) {
      const d = `${M.month.slice(0, 8)}${String(n).padStart(2, "0")}`, runs = M.runs.filter((r) => r.date === d);
      const marks = GROUPS.map(([tone, of, name]) => [tone, runs.filter((r) => of.includes(r.status)).length, name]).filter((x) => x[1]);
      const label = `${date(d, { day: "numeric", month: "long" })}: ${marks.map((x) => `${x[1]} ${x[2]}`).join(", ") || T.nothing}`;
      cells += `<button type="button" class="day${d === day ? " on" : ""}${d === M.today ? " now" : ""}" data-day="${d}" title="${esc(label)}" aria-label="${esc(label)}" aria-pressed="${d === day}"><b>${n}</b>${marks.slice(0, 3).map((x) => `<i class="${x[0]}">${x[1]} ${x[2]}</i>`).join("")}</button>`;
    }
    return `<section class="cal"><div class="row"><h2>${date(M.month, { month: "long", year: "numeric" })}</h2><button type="button" data-go="today">${T.today}</button><button type="button" data-go="-1" aria-label="${T.previous}">‹</button><button type="button" data-go="1" aria-label="${T.next}">›</button></div>
      <div class="mon">${T.weekdays.map((x) => `<span>${x}</span>`).join("")}${cells}</div></section>`;
  }

  function run(r) {
    const s = M.schedules.find((x) => x.id === r.schedule), zone = zoneOf(r.schedule), [tone, , name] = GROUPS.find((g) => g[1].includes(r.status)) || ["", [], T.off];
    const took = r.started_at ? (r.ended_at ?? now()) - r.started_at : null;
    const slow = took != null && r.usual && took > 60000 && took > r.usual * 1.5;
    const facts = [r.started_at ? `${time(r.started_at, zone)}${r.ended_at ? ` – ${time(r.ended_at, zone)}` : ""}` : T.at(time(r.at, zone)),
      took != null && `<span class="${slow ? "slow" : ""}">${long(took)}${slow ? ` (${T.slow})` : ""}</span>`, r.usual && T.usual(long(r.usual)), r.late && `<span class="slow">${T.late}</span>`].filter(Boolean);
    const jobs = r.jobs.map((j) => `<div class="${j.status === "failed" ? "why" : "dim"}"><b>${esc(j.job)}</b>${j.message ? ` ${esc(j.message.split("\n")[0])}` : ` ${j.status === "failed" ? T.failed : T.running}`}</div>`).join("");
    const q = new URLSearchParams({ date: r.date, ...(r.slot ? { at: r.slot } : {}) });
    return `<a class="rn" href="/schedule?${q}#${encodeURIComponent(r.schedule)}"><span class="row"><b>${esc(r.schedule)}</b><span class="dim">${esc([s?.name, r.slot && r.label].filter(Boolean).join(", "))}</span><em class="st ${tone}">${r.status === "missed" ? T.missed : name}</em></span><span class="facts">${facts.join(" · ")}</span>${jobs}</a>`;
  }
  let skew = 0;
  const now = () => Date.now() + skew;

  function today() {
    const all = M.runs.filter((r) => r.date === day).sort((a, b) => a.at - b.at), due = all.filter((r) => r.status !== "off"), off = all.filter((r) => r.status === "off");
    const broken = M.schedules.filter((s) => s.error);
    // A day that nobody is looking at must not hide that something waits for a person.
    const open = [...M.open, ...M.runs.filter((r) => r.status === "missed")].filter((r) => r.date !== day).sort((a, b) => (a.date < b.date ? 1 : -1));
    const waits = open.slice(0, 5).map((r) => `<a class="rn" href="/schedule?${new URLSearchParams({ date: r.date, ...(r.slot ? { at: r.slot } : {}) })}#${encodeURIComponent(r.schedule)}"><span class="row"><b>${esc(r.schedule)}</b><span class="dim">${date(r.date, { day: "numeric", month: "long", year: "numeric" })}</span><em class="st ${r.status === "paused" ? "warn" : "bad"}">${r.status === "missed" ? T.missed : r.status === "paused" ? T.paused : T.failed}</em></span></a>`).join("");
    return `<section>${waits ? `<h2>${T.attention}</h2>${waits}${open.length > 5 ? `<p class="dim">${T.more(open.length - 5)}</p>` : ""}` : ""}<h2>${date(day, { weekday: "long", day: "numeric", month: "long" })}</h2>
      ${broken.map((s) => `<a class="rn" href="/schedule?m=build#${encodeURIComponent(s.id)}"><span class="row"><b>${esc(s.id)}</b><em class="st bad">${T.wrongFile}</em></span><div class="why">${esc(s.error.split("\n")[0])}</div></a>`).join("")}
      ${due.map(run).join("") || (M.schedules.length ? `<p class="dim">${T.nothing}</p>` : `<p class="dim">${T.noSchedules}</p>`)}
      ${off.length ? `<p class="dim off">${T.notAutomatic} ${off.map((r) => `<a href="/schedule?date=${r.date}#${encodeURIComponent(r.schedule)}">${esc(r.schedule)}</a>`).filter((x, n, a) => a.indexOf(x) === n).join(", ")}</p>` : ""}
      <p><a href="/schedule">${T.allSchedules}</a></p></section>`;
  }

  function serviceTable() {
    if (!services?.services.length) return "";
    const tone = (s) => (s === "ready" ? "ok" : ["failed", "lost", "stuck"].includes(s) ? "bad" : s === "off" ? "" : "warn");
    const count = (s) => (s.from === "file" ? T.files(s.loaded, s.not_loaded) : s.from === "kafka" ? T.messages(s.calls, s.behind) : T.calls(s.calls, s.failed));
    return `<section><h2>${T.services}</h2><div class="wide"><table><tr><th>${T.service}</th><th>${T.state}</th><th>${T.lately}</th></tr>${services.services.map((s) =>
      `<tr><td><a href="/service#${encodeURIComponent(s.id)}">${esc(s.id)}</a> <span class="dim">${esc(s.name)}</span></td><td><em class="st ${tone(s.state)}">${esc(T.states[s.state] || s.state)}</em></td><td>${esc(count(s))}</td></tr>`).join("")}</table></div></section>`;
  }

  function draw() {
    if (!M) return void (body.innerHTML = `<div class="err" role="alert">${esc(problem)}</div>`);
    const focus = document.activeElement?.dataset, key = focus && ["day", "go"].find((k) => focus[k]);
    body.innerHTML = `${problem ? `<div class="err" role="alert">${esc(problem)}</div>` : ""}${SENT.html()}<div class="cols">${calendar()}${today()}</div>${serviceTable()}`;
    if (key) body.querySelector(`[data-${key}="${focus[key]}"]`)?.focus({ preventScroll: true });
  }

  async function get(path) {
    const r = await fetch(path), v = reply(await r.json());
    if (!r.ok) throw new Error(v.error);
    return v;
  }
  let last = "", turn = 0;
  async function load() {
    const mine = ++turn;
    try {
      const [m, s] = await Promise.all([get(`/api/schedules/month${month ? `?month=${month}` : ""}`), get("/api/services"), SENT.load().catch(() => {})]);
      if (mine !== turn) return;
      [M, services, problem] = [m, s, ""];
      skew = M.now - Date.now();
      if (!day || day.slice(0, 7) !== M.month.slice(0, 7)) day = (M.today || "").startsWith(M.month.slice(0, 7)) ? M.today : M.month;
    } catch (e) {
      if (mine !== turn) return;
      problem = e instanceof TypeError ? window.TEXT.offline : e.message;
    }
    const is = JSON.stringify([{ ...M, now: 0 }, services, SENT.html(), problem, day]);
    if (is !== last || M?.runs.some((r) => r.status === "running")) draw();
    last = is;
  }
  const say = (t) => { const p = document.createElement("div"); p.id = "toast"; p.className = "on"; p.setAttribute("role", "status"); p.textContent = t; document.body.append(p); setTimeout(() => p.remove(), 3600); };
  body.addEventListener("click", (e) => {
    if (e.target.closest("[data-settle]")) return void SENT.click(e, draw, say);
    const t = e.target.closest("[data-day],[data-go]");
    if (!t) return;
    if (t.dataset.day) { day = t.dataset.day; return draw(); }
    if (t.dataset.go === "today") { month = ""; day = ""; } else month = move(M.month, +t.dataset.go);
    load();
  });
  load();
  setInterval(() => { if (!document.hidden) load(); }, 3000);
})();
