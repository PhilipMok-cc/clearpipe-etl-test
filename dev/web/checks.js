// The checks of the pipelines, day by day, with the figures of both sides.
(() => {
  "use strict";

  const body = document.getElementById("body");
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.checks, C = window.TEXT.monitor;
  // Groups to show without a click.
  const FEW = 8;
  let D = null, month = "", problem = "", turn = 0;

  const date = (d, o) => new Intl.DateTimeFormat(LANGUAGE.locale, { timeZone: "UTC", ...o }).format(new Date(`${d}T00:00Z`));
  const time = (at) => new Intl.DateTimeFormat("en-GB", { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit", timeZone: D.timezone || undefined }).format(new Date(at));
  /** Exactly the digits that were compared, only easier to read. */
  const amount = (n) => esc(n).replace(/^(-?)(\d+)/, (_, sign, whole) => sign + whole.replace(/\B(?=(\d{3})+$)/g, ","));

  function calendar() {
    const first = new Date(`${month}-01T00:00Z`), days = new Date(Date.UTC(first.getUTCFullYear(), first.getUTCMonth() + 1, 0)).getUTCDate();
    let cells = "<span></span>".repeat(first.getUTCDay());
    for (let n = 1; n <= days; n++) {
      const d = `${month}-${String(n).padStart(2, "0")}`, x = D.days[d];
      const marks = x ? [x.unmet && ["bad", T.unmet(x.unmet), `✗ ${x.unmet}`], x.passed && ["ok", T.passed(x.passed), `✓ ${x.passed}`]].filter(Boolean) : [];
      const label = `${date(d, { day: "numeric", month: "long" })}: ${marks.map((m) => m[1]).join(", ") || T.none}`;
      cells += `<button type="button" class="day${d === D.date ? " on" : ""}${d === D.today ? " now" : ""}" data-day="${d}" title="${esc(label)}" aria-label="${esc(label)}" aria-pressed="${d === D.date}"><b>${n}</b>${marks.map((m) => `<i class="${m[0]}">${m[2]}</i>`).join("")}</button>`;
    }
    return `<section class="cal"><div class="row"><h2>${date(`${month}-01`, { month: "long", year: "numeric" })}</h2><button type="button" data-go="latest">${T.latest}</button><button type="button" data-go="-1" aria-label="${C.previous}">‹</button><button type="button" data-go="1" aria-label="${C.next}">›</button></div>
      <div class="mon">${C.weekdays.map((x) => `<span>${x}</span>`).join("")}${cells}</div><p class="dim">${T.byDate}</p></section>`;
  }

  function check(c) {
    const state = c.passed ? `<em class="st ok">${T.agrees}</em>` : `<em class="st ${c.warns ? "warn" : "bad"}">${c.warns ? T.warned : T.stopped}</em>`;
    const grouped = c.compared.some((g) => g.group), hidden = c.groups - c.compared.length;
    const rows = c.compared.map((g) => `<tr${g.passed ? "" : ' class="off"'}>${grouped ? `<td>${esc(g.group)}</td>` : ""}<td class="n">${amount(g.left)}</td><td class="n">${amount(g.right)}</td><td class="n">${amount(g.difference)}</td><td>${g.passed ? "" : T.differs}</td></tr>`).join("");
    const about = c.personal ? `<p class="dim">${T.personal(c.groups, c.unmet)}</p>`
      : `<div class="wide"><table><tr>${grouped ? `<th>${T.group}</th>` : ""}<th class="n">${T.left}</th><th class="n">${T.right}</th><th class="n">${T.difference}</th><th></th></tr>${rows}</table></div>${hidden > 0 ? `<p class="dim">${T.moreGroups(hidden, c.unmet)}</p>` : ""}`;
    return `<details${!c.passed || c.groups <= FEW ? " open" : ""}><summary><b>${esc(c.id)}</b> ${state}</summary><p><code>${esc(c.assertion)}</code>${c.tolerance ? ` <span class="dim">${T.tolerance(esc(c.tolerance))}</span>` : ""}</p>${about}</details>`;
  }

  function run(r) {
    const file = D.files[r.pipeline], name = file ? `<a href="/?file=${encodeURIComponent(file)}">${esc(r.pipeline)}</a>` : esc(r.pipeline);
    const params = r.params.filter(([k]) => k !== "biz_date").map(([k, v]) => `${k} = ${v}`).join(", ");
    return `<section class="checked"><div class="row"><h3>${name}</h3><span class="dim">${esc([T.ran(time(r.finished_at)), params].filter(Boolean).join(" · "))}</span>${r.published ? "" : `<em class="st bad">${T.unpublished}</em>`}</div>${[...r.checks].sort((a, b) => a.passed - b.passed).map(check).join("")}</section>`;
  }

  function results() {
    const all = D.runs.flatMap((r) => r.checks), bad = all.filter((c) => !c.passed).length;
    const sum = all.length ? `<p>${bad ? `<em class="st bad">${T.unmet(bad)}</em> ` : ""}${bad < all.length ? `<em class="st ok">${T.passed(all.length - bad)}</em>` : ""}</p>` : `<p class="dim">${T.none}</p>`;
    return `<section><h2>${date(D.date, { weekday: "long", day: "numeric", month: "long", year: "numeric" })}</h2>${sum}
      ${D.without.length ? `<p class="dim">${T.without} ${D.without.map((id) => `<a href="/?file=${encodeURIComponent(D.files[id])}">${esc(id)}</a>`).join(", ")}</p>` : ""}
      ${D.runs.map(run).join("")}${D.more ? `<p class="dim">${T.moreRuns(D.more)}</p>` : ""}</section>`;
  }

  function draw() {
    const wrong = problem ? `<div class="err" role="alert">${esc(problem)}</div>` : "";
    if (!D) return void (body.innerHTML = wrong);
    const focus = document.activeElement?.dataset, key = focus && ["day", "go"].find((k) => focus[k]);
    body.innerHTML = `${wrong}<div class="cols">${calendar()}${results()}</div>`;
    if (key) body.querySelector(`[data-${key}="${focus[key]}"]`)?.focus({ preventScroll: true });
  }

  async function load(day) {
    const mine = ++turn;
    try {
      const r = await fetch(`/api/checks${day ? `?date=${encodeURIComponent(day)}` : ""}`), v = reply(await r.json());
      if (mine !== turn) return;
      if (!r.ok) throw new Error(v.error);
      [D, problem, month] = [v, "", v.date.slice(0, 7)];
      history.replaceState(null, "", `/checks?date=${v.date}`);
    } catch (e) {
      if (mine !== turn) return;
      problem = e instanceof TypeError ? window.TEXT.offline : e.message;
    }
    draw();
  }

  body.addEventListener("click", (e) => {
    const t = e.target.closest("[data-day],[data-go]");
    if (!t) return;
    if (t.dataset.day) return load(t.dataset.day);
    if (t.dataset.go === "latest") return load("");
    const x = new Date(`${month}-01T00:00Z`);
    x.setUTCMonth(x.getUTCMonth() + +t.dataset.go);
    month = x.toISOString().slice(0, 7);
    draw();
  });
  load(new URLSearchParams(location.search).get("date") || "");
})();
