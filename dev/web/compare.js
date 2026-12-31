// Old against new: every comparison, one day of one of them, its rows, its settings and the report.
(() => {
  "use strict";

  const body = document.getElementById("body"), message = window.message;
  /** English says "1 row"; the other languages have one form. */
  const single = (s) => (LANGUAGE.locale.startsWith("en") ? s.replace(/(^|[^\d.,])1 rows( differ| have)?\b/g, (_, before, verb) => `${before}1 row${{ " differ": " differs", " have": " has" }[verb] || ""}`) : s);
  const tx = (...a) => single(window.tx(...a));
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const n = (x) => Number(x).toLocaleString(LANGUAGE.locale);
  /** Exactly the digits that were added up, only easier to read. */
  const amount = (x) => esc(x).replace(/^(-?)(\d+)/, (_, sign, whole) => sign + whole.replace(/\B(?=(\d{3})+$)/g, ","));
  const date = (d, o = { day: "numeric", month: "long", year: "numeric" }) => new Intl.DateTimeFormat(LANGUAGE.locale, { timeZone: "UTC", ...o }).format(new Date(`${d}T00:00Z`));
  const short = (d) => `${+d.slice(5, 7)}/${+d.slice(8)}`;
  const when = (at) => new Intl.DateTimeFormat(LANGUAGE.locale, { dateStyle: "medium", timeStyle: "short" }).format(new Date(at));
  const link = (o) => `/compare?${new URLSearchParams(Object.entries(o).filter(([, v]) => v !== "" && v != null))}`;

  let D = null, problem = "", turn = 0, at = {}, picked = 0, live = null, allColumns = false, F = null;

  async function api(url, send) {
    let r;
    try {
      r = await fetch(url, send ? { method: "POST", body: JSON.stringify(send) } : undefined);
    } catch {
      throw new Error(window.TEXT.offline);
    }
    const v = reply(await r.json());
    if (!r.ok) throw new Error(v.error);
    return v;
  }

  // ---- words ----
  const kindText = (k) => (k.column ? `${k.column}: ` : "") + message(k.text);
  const sharedText = (k) => (k.only ? `${k.only[0]} = ${k.only[1]}` : k.shared ? `${k.shared.column} = ${k.shared.value}` : "");
  const both = (a, b) => (a === b ? n(a) : `<span class="off">${n(a)} → ${n(b)}</span>`);
  const MARK = { ok: "✓", differs: "✗", error: "!", none: "·" };
  const stateText = (d) => (d.state === "ok" ? (d.explained ? tx`passed, ${n(d.explained)} rows explained` : tx`no difference`) : d.state === "differs" ? (d.unexplained ? tx`${n(d.unexplained)} rows not explained` : tx`columns or totals differ`) : d.state === "error" ? tx`could not be compared` : tx`not compared`);
  const inRow = (x) => (x === 1 ? tx`1 day` : x ? tx`${x} days` : tx`none yet`);
  function rowsText(f) {
    if (f.error) return `<span class="off">${tx`Could not be compared`}</span>`;
    if (f.unexplained) return `<span class="off">${tx`${n(f.unexplained)} rows not explained`}</span>${f.explained ? `<small>${tx`${n(f.explained)} rows explained`}</small>` : ""}`;
    if (!f.passed) return `<span class="off">${tx`The columns are not the same`}</span>`;
    return f.explained ? tx`${n(f.explained)} rows explained` : tx`No difference`;
  }
  const sumText = (f) => (!f.totals ? "–" : f.wrong_totals ? `<span class="${f.unexplained ? "off" : ""}">${tx`${f.wrong_totals} of ${f.totals} differ`}</span>` : tx`${f.totals} are the same`);

  // ---- every comparison ----
  function overview() {
    const fine = D.all.filter((c) => c.last?.passed).length, some = D.all.filter((c) => c.last);
    const head = `<div class="row top"><p class="dim">${tx`Compares what the old and the new system wrote for the same day, row by row and column by column.`}</p><span class="sp"></span><a class="btn cp-new" href="${link({ view: "new" })}">${tx`New comparison`}</a></div>`;
    if (!D.all.length) return `${head}<p>${tx`Nothing is compared yet.`}</p>`;
    const rows = D.all.map((c) => {
      if (c.problem) return `<tr><td><b>${esc(c.id)}</b><small class="off">${esc(c.problem)}</small></td><td colspan="5"></td></tr>`;
      const f = c.last;
      const name = `<a href="${link({ id: c.id })}"><b>${esc(c.title || c.id)}</b></a><small>${esc(c.old)} → ${esc(c.new)}</small>${c.schedule && !c.schedule.on ? `<small class="warned">${tx`The schedule is not turned on`}</small>` : ""}`;
      if (!f) return `<tr><td>${name}</td><td colspan="4" class="dim">${tx`Not compared yet`}</td><td></td></tr>`;
      return `<tr><td>${name}</td><td class="n">${f.error ? "–" : both(f.old_rows, f.new_rows)}</td><td>${f.error ? "–" : sumText(f)}</td><td>${rowsText(f)}</td><td>${inRow(c.in_a_row)}</td>
        <td><span class="marks">${c.days.map((d) => `<a class="${d.state}" href="${link({ id: c.id, day: d.day })}" title="${esc(`${date(d.day)}: ${stateText(d)}`)}" aria-label="${esc(`${date(d.day)}: ${stateText(d)}`)}">${MARK[d.state]}</a>`).join("")}</span><small>${tx`until ${short(f.day)}`}</small></td></tr>`;
    }).join("");
    return `${head}${some.length ? `<p class="sum">${fine === some.length ? tx`All ${some.length} comparisons passed the last time.` : tx`Of ${some.length} comparisons, ${fine} passed the last time and ${some.length - fine} did not.`}${some.length < D.all.length ? ` ${tx`${D.all.length - some.length} not compared yet.`}` : ""}</p>` : ""}
      <div class="wide"><table class="list"><tr><th>${tx`Comparison`}</th><th class="n">${tx`Rows (count)`}</th><th>${tx`Totals (sum)`}</th><th>${tx`Row by row`}</th><th>${tx`Passed in a row`}</th><th>${tx`Last days`}</th></tr>${rows}</table></div>`;
  }

  // ---- one comparison ----
  function chart() {
    const days = D.days.slice(-31), most = Math.max(1, ...days.map((d) => d.unexplained || 0));
    if (!days.length) return "";
    return `<h3>${tx`Rows not explained, day by day`}</h3><div class="bars" role="list">${days.map((d) => {
      const x = d.unexplained || 0, high = x ? Math.max(4, Math.round((Math.log1p(x) / Math.log1p(most)) * 72)) : 0, label = `${date(d.day)}: ${stateText(d)}${d.changed ? `. ${tx`The design was changed before it`}` : ""}`;
      return `<a role="listitem" class="${d.state}${d.day === D.day ? " on" : ""}" href="${link({ id: D.id, day: d.day })}" title="${esc(label)}" aria-label="${esc(label)}"><i>${d.state === "ok" ? "✓" : d.state === "none" ? "" : d.state === "error" ? "!" : x ? n(x) : "✗"}</i><u style="height:${high}px"></u><b>${short(d.day)}</b><em>${d.changed ? tx`changed` : ""}</em></a>`;
    }).join("")}</div>${most > 20 ? `<p class="dim">${tx`The heights are not in proportion, so that small numbers can be seen too.`}</p>` : ""}`;
  }

  function checks(f, v) {
    const one = (ok, title, text) => `<div class="card ${ok ? "ok" : "bad"}"><b>${ok ? "✓" : "✗"} ${title}</b><span>${text}</span></div>`;
    const wrong = f.totals.filter((t) => t.old !== t.new).length, rows = v.passed ? (v.explained_rows ? tx`${n(v.explained_rows)} rows differ, all explained` : tx`No difference in ${n(f.old_rows)} rows and ${f.compared} columns`) : v.unexplained_rows ? tx`${n(v.unexplained_rows)} rows not explained${v.explained_rows ? tx`, ${n(v.explained_rows)} explained` : ""}` : tx`The columns are not the same`;
    return `<div class="cards">${one(f.old_rows === f.new_rows, tx`Rows (count)`, f.old_rows === f.new_rows ? tx`${n(f.old_rows)} on both sides` : tx`old ${n(f.old_rows)}, new ${n(f.new_rows)}`)}${one(!wrong, tx`Totals (sum)`, !f.totals.length ? tx`No column with amounts` : wrong ? tx`${wrong} of ${f.totals.length} differ` : tx`${f.totals.length} are the same`)}${one(v.passed, tx`Row by row`, rows)}</div>`;
  }

  const samples = (k) => (k.examples.length ? `<div class="wide"><table><tr><th>${tx`Key column`}</th><th>${tx`Old`}</th><th>${tx`New`}</th></tr>${k.examples.map(([key, a, b]) => `<tr><td><code>${esc(key)}</code></td><td><code>${value(a, k.kind === "only_new")}</code></td><td><code>${value(b, k.kind === "only_old")}</code></td></tr>`).join("")}</table></div>` : "");
  /** A value with spaces that can be seen at its ends. */
  function value(x, missing = false) {
    if (x == null) return `<span class="dim">${missing ? tx`no row` : tx`empty`}</span>`;
    return esc(x).replace(/^ +| +$/g, (s) => `<mark>${"␣".repeat(s.length)}</mark>`);
  }

  function detail(k, i) {
    const f = D.result.found, x = k.explained, near = sharedText(k), given = { id: D.id, day: f.day, run: f.run, view: "rows", kind: i };
    const change = k.amounts.map(([c, a]) => `${esc(c)} ${amount(a)}`).join(", ");
    const why = x ? `<div class="said"><b>${tx`Explained`}</b><p>${esc(x.reason)}</p><p class="dim">${esc([x.by, when(x.at), tx`from ${date(x.from)}`, x.only ? tx`only rows with ${x.only.join(" = ")}` : ""].filter(Boolean).join(" · "))}</p><button type="button" class="act" data-do="unexplain">${tx`Take back the explanation`}</button></div>`
      : k.kind === "different" ? `<p class="dim">${tx`These values have nothing in common, so they cannot be explained together: it would hide new mistakes. Look at the rows.`}</p>`
      : `<form class="act why" data-form="explain"><b>${tx`Nothing to change in the program? Write down the reason`}</b><textarea name="reason" rows="2" aria-label="${tx`Reason`}" placeholder="${tx`Such as: the old system cut the names after 30 characters`}"></textarea>${k.shared && !k.only ? `<label class="tick"><input type="checkbox" name="only" checked> ${tx`Only for rows with ${esc(near)}`}</label>` : ""}<button>${tx`Mark as explained`}</button><p class="dim">${tx`It counts for this kind of difference from this day on. The rows are still counted and shown every day.`}</p></form>`;
    return `<h3>${esc(kindText(k))}</h3><p>${tx`${n(k.rows)} rows`}${change ? `<br>${tx`Changes the totals: ${change}`}` : ""}<br>${near ? tx`All of them have ${esc(near)}. This is a hint, not proof.` : tx`Nothing was found that these rows have in common.`}</p>${samples(k)}
      ${f.rows_there ? `<p><a class="btn" href="${link(given)}">${tx`See the rows`}</a></p>` : f.kept_rows ? `<p class="dim">${tx`The rows of this day are no longer kept.`}</p>` : ""}${why}`;
  }

  function kinds() {
    const f = D.result.found, all = f.differences;
    if (!all.length) return "";
    // What is still to be done comes first.
    const order = all.map((k, i) => [k, i]).sort((a, b) => !!a[0].explained - !!b[0].explained || b[0].rows - a[0].rows);
    if (!all[picked]) picked = order[0][1];
    return `<div class="kinds"><div><h3>${tx`Kinds of difference`}</h3>${order.map(([k, i]) => `<button type="button" data-kind="${i}" aria-pressed="${i === picked}" class="${i === picked ? "on" : ""}"><span>${esc(kindText(k))}${k.only ? `<small>${esc(sharedText(k))}</small>` : ""}${k.explained ? `<small class="good">${tx`explained`}</small>` : ""}</span><b>${n(k.rows)}</b></button>`).join("")}${f.others ? `<p class="dim">${tx`${n(f.others)} more differing values are in kinds that are not listed.`}</p>` : ""}</div><section>${detail(all[picked], picked)}</section></div>`;
  }

  function totals(f) {
    const off = f.totals.filter((t) => t.old !== t.new);
    if (!off.length) return "";
    const from = (c) => f.differences.flatMap((k) => k.amounts.filter((a) => a[0] === c).map((a) => `${esc(kindText(k))} <b>${amount(a[1])}</b>`)).join("<br>");
    return `<h3>${tx`Totals that differ`}</h3><div class="wide"><table class="list"><tr><th>${tx`Column`}</th><th class="n">${tx`Old`}</th><th class="n">${tx`New`}</th><th class="n">${tx`Difference`}</th><th>${tx`Comes from`}</th></tr>${off.map((t) => `<tr><td>${esc(t.column)}</td><td class="n">${amount(t.old)}</td><td class="n">${amount(t.new)}</td><td class="n">${amount(t.difference)}</td><td>${from(t.column)}</td></tr>`).join("")}</table></div>`;
  }

  const lost = (f) => [[f.missing, (c) => tx`Only the old side has these columns: ${c}`], [f.extra, (c) => tx`Only the new side has these columns: ${c}`]].filter(([l]) => l.length).map(([l, say]) => `<p class="off">${say(esc(l.join(", ")))}</p>`).join("");

  function one() {
    const r = D.result, f = r?.found, s = D.schedule;
    const running = live ? `<p class="now" role="status">${tx`Comparing ${date(live.day)}: ${n(live.rows || 0)} rows read`} <button type="button" class="act" data-do="stop">${tx`Stop`}</button></p>` : "";
    const start = `<form class="row act start" data-form="run"><label>${tx`Business date`} <input type="date" name="day" value="${esc(D.day || D.today)}" required></label><button ${live ? "disabled" : ""}>${f ? tx`Compare again` : tx`Compare`}</button></form>`;
    const about = [D.key.length ? tx`Key: ${esc(D.key.join(", "))}` : tx`No key: whole rows are compared`, D.skip.length ? tx`Not compared: ${esc(D.skip.join(", "))}` : "", s ? `<a href="/schedule#${encodeURIComponent(s.id)}">${s.on ? tx`Compared by the schedule ${esc(s.name)}` : tx`The schedule ${esc(s.name)} is not turned on`}</a>` : tx`Compared by hand only`].filter(Boolean).join(" · ");
    const head = `<p class="back"><a href="/compare">‹ ${tx`Old and new`}</a></p><div class="row"><h2>${esc(D.title || D.id)}</h2>${r ? (r.verdict.passed ? `<em class="st ok">${tx`Passed`}</em>` : `<em class="st bad">${f.error ? tx`Could not be compared` : tx`Did not pass`}</em>`) : ""}<span class="sp"></span>${f && !f.error ? `<a class="btn" href="${link({ id: D.id, day: D.day, run: at.run, view: "report" })}">${tx`Report`}</a>` : ""}<a class="btn cp-new" href="${link({ id: D.id, view: "new" })}">${tx`Settings`}</a></div>
      <p class="dim"><code>${esc(D.old)}</code> → <code>${esc(D.new)}</code><br>${about}</p><p class="sum">${tx`Passed in a row: ${inRow(D.in_a_row)}`}</p>${running}${start}${chart()}`;
    if (!r) return `${head}<p class="dim">${D.day ? tx`There is no result for ${date(D.day)}.` : tx`Not compared yet`}</p>`;
    const runs = D.runs.length > 1 ? `<label class="runs">${tx`Result`} <select data-run>${[...D.runs].reverse().map((x, i) => `<option value="${i ? esc(x) : ""}"${x === f.run ? " selected" : ""}>${esc(clock(x))}${i ? "" : ` (${tx`latest`})`}</option>`).join("")}</select></label>` : "";
    const day = `<div class="row day-head"><h2>${date(f.day, { weekday: "long", day: "numeric", month: "long", year: "numeric" })}</h2><span class="dim">${tx`compared ${when(f.finished_at)}`}</span>${runs}</div>`;
    if (f.error) return `${head}${day}<div class="err">${esc(f.error)}</div>`;
    return `${head}${day}${checks(f, r.verdict)}${lost(f)}${f.duplicate_keys ? `<p class="warned">${tx`${n(f.duplicate_keys)} keys are there more than once. Rows that are the same were put together first.`}</p>` : ""}${f.warnings.map((w) => `<p class="warned">${esc(message(w))}</p>`).join("")}${kinds()}${totals(f)}`;
  }
  /** 20261229T153036662 is in UTC. */
  const clock = (x) => { const m = /^(\d{4})(\d\d)(\d\d)T(\d\d)(\d\d)(\d\d)/.exec(x); return m ? when(`${m[1]}-${m[2]}-${m[3]}T${m[4]}:${m[5]}:${m[6]}Z`) : x; };

  // ---- the rows ----
  let R = null;
  function rows() {
    const back = link({ id: at.id, day: at.day }), { page, kinds: all } = R, from = +at.from || 0;
    const pick = `<select data-pick aria-label="${tx`Kind of difference`}"><option value="">${tx`Every difference`}</option>${all.map((k, i) => `<option value="${i}"${String(i) === at.kind ? " selected" : ""}>${esc(kindText(k))} (${n(k.rows)})</option>`).join("")}</select>`;
    const head = `<p class="back"><a href="${back}">‹ ${esc(at.id)}, ${date(at.day)}</a></p><h2>${tx`Rows that differ`}</h2><form class="row find" data-form="find">${pick}<input type="search" name="find" value="${esc(at.find || "")}" placeholder="${tx`Part of the key`}" aria-label="${tx`Part of the key`}"><button>${tx`Find`}</button><label class="tick"><input type="checkbox" data-all${allColumns ? " checked" : ""}> ${tx`Also columns that are the same`}</label><span class="sp"></span><button type="button" data-do="excel">${tx`These kinds as Excel`}</button></form>
      <p class="dim">${tx`${n(page.of)} rows`}${R.kept < R.all ? ` · ${tx`Only the first ${n(R.kept)} of ${n(R.all)} differing rows were kept.`}` : ""}</p>`;
    const cards = page.rows.map((r) => {
      const side = !r.new ? tx`Only the old side has this row` : !r.old ? tx`Only the new side has this row` : "", differ = new Set(r.differ);
      const order = page.columns.map((_, i) => i).filter((i) => side || differ.has(i) || allColumns).sort((a, b) => differ.has(b) - differ.has(a) || a - b);
      const skipped = new Set(R.skip.map((c) => c.toLowerCase()));
      const lines = order.map((i) => `<tr class="${differ.has(i) ? "off" : ""}"><td>${esc(page.columns[i])}${skipped.has(page.columns[i].toLowerCase()) ? ` <small>${tx`not compared`}</small>` : ""}</td>${r.old ? `<td><code>${value(r.old[i])}</code></td>` : ""}${r.new ? `<td><code>${value(r.new[i])}</code></td>` : ""}</tr>`).join("");
      return `<section class="one-row"><h3><code>${esc(r.key)}</code>${side ? ` <em class="st warn">${side}</em>` : ""}</h3><p class="dim">${side ? "" : esc(r.kinds.map((i) => kindText(all[i])).join(" · "))}</p><div class="wide"><table class="list"><tr><th>${tx`Column`}</th>${r.old ? `<th>${tx`Old`}</th>` : ""}${r.new ? `<th>${tx`New`}</th>` : ""}</tr>${lines}</table></div></section>`;
    }).join("");
    const go = (to, text) => `<a class="btn" href="${link({ ...at, from: to || "" })}">${text}</a>`;
    return `${head}${cards || `<p>${tx`No row fits.`}</p>`}<p class="row">${from ? go(Math.max(0, from - 50), `‹ ${tx`Previous`}`) : ""}${from + page.rows.length < page.of ? go(from + 50, `${tx`Next`} ›`) : ""}</p>`;
  }

  async function excel(button, kind) {
    button.disabled = true;
    try {
      const f = D?.result?.found || { differences: R.kinds, day: at.day, run: at.run };
      const words = { values: tx`Different values`, kinds: tx`Kinds of difference`, only_old: tx`Only old`, only_new: tx`Only new`, key: tx`Key column`, column: tx`Column`, old: tx`Old`, new: tx`New`, kind: tx`Kind of difference`, rows: tx`Rows`, reason: tx`Explained`, shared: tx`All of them have`, names: f.differences.map((k) => message(k.text)) };
      const r = await fetch("/api/compare/excel", { method: "POST", body: JSON.stringify({ id: at.id, day: f.day, run: f.run, kind, words }) });
      if (!r.ok) throw new Error(reply(await r.json()).error);
      save(await r.blob(), `${at.id}_${f.day}.xlsx`);
    } catch (e) { fail(e); } finally { button.disabled = false; }
  }
  function save(blob, name) {
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = name;
    document.body.append(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(a.href), 60000);
  }

  // ---- the report, for people who do not open ClearPipe ----
  const PAPER = `.paper{max-width:820px;margin:0 auto;padding:44px 52px;background:#fff;color:#1b2433;font:14px/1.6 -apple-system,BlinkMacSystemFont,"Segoe UI","PingFang TC","Microsoft JhengHei","Hiragino Sans",sans-serif}
.paper h1{font-size:23px;margin:0 0 4px;display:block;color:inherit}.paper h2{font-size:16px;margin:28px 0 8px;color:inherit}.paper p{margin:0 0 8px;max-width:none}.paper .soft{color:#5a677c;font-size:13px}
.paper .end{font-size:16px;padding:12px 16px;border-radius:8px;margin:18px 0}.paper .end.ok{background:#e3f5ec;color:#0c5a3c}.paper .end.bad{background:#fdeaea;color:#8c1d28}
.paper table{border-collapse:collapse;width:100%;font-size:13px;margin:0 0 8px}.paper :is(th,td){text-align:start;vertical-align:top;border-bottom:1px solid #d9dfe8;padding:6px 14px 6px 0;color:inherit;overflow-wrap:anywhere;white-space:normal}.paper th{color:#5a677c;font-weight:600}.paper .n{text-align:end;font-variant-numeric:tabular-nums}.paper tr{break-inside:avoid}.paper mark{background:#fbe3a7;color:inherit}.paper code{font:12.5px ui-monospace,Menlo,Consolas,monospace}
@media print{.paper{padding:0;max-width:none}}`;
  function paper() {
    const { found: f, verdict: v } = D.result, wrong = f.totals.filter((t) => t.old !== t.new);
    // Days after the one of the report do not belong to it.
    const days = D.days.filter((d) => d.day <= f.day), first = days.find((d) => d.state !== "none" && d.state !== "error");
    const open = f.differences.filter((k) => !k.explained), said = f.differences.filter((k) => k.explained);
    const table = (heads, lines) => `<table><tr>${heads.map(([h, c]) => `<th class="${c || ""}">${h}</th>`).join("")}</tr>${lines.join("")}</table>`;
    const examples = (k) => k.examples.slice(0, 2).map(([key, a, b]) => `<code>${esc(key)}</code>${k.column ? `: <code>${value(a)}</code> → <code>${value(b)}</code>` : ""}`).join("<br>");
    const name = (k) => `${esc(kindText(k))}${sharedText(k) ? `<br><span class="soft">${k.only ? tx`only rows with ${esc(sharedText(k))}` : tx`All of them have ${esc(sharedText(k))}`}</span>` : ""}`;
    const end = v.passed ? (v.explained_rows ? tx`Passed. ${n(v.explained_rows)} rows differ, and all of them are explained.` : tx`Passed. There is no difference in ${n(f.old_rows)} rows and ${f.compared} columns.`) : v.unexplained_rows ? tx`Did not pass. ${n(v.unexplained_rows)} rows have differences that are not explained.` : tx`Did not pass. The columns are not the same.`;
    return `<article class="paper"><h1>${esc(D.title || D.id)}</h1><p class="soft">${tx`Old and new system compared for ${date(f.day)}`} · ${tx`compared ${when(f.finished_at)}`} · ${esc(D.env)}</p>
      <p class="end ${v.passed ? "ok" : "bad"}">${end}</p>${first && first.day !== f.day ? `<p>${tx`Rows not explained: ${n(first.unexplained)} on ${date(first.day)}, ${n(v.unexplained_rows)} now.`} ${f.day === D.days.at(-1).day ? tx`Passed in a row: ${inRow(D.in_a_row)}` : ""}</p>` : ""}
      <h2>${tx`Result`}</h2>${table([[""], [tx`Old`, "n"], [tx`New`, "n"]], [`<tr><td>${tx`Rows (count)`}</td><td class="n">${n(f.old_rows)}</td><td class="n">${n(f.new_rows)}</td></tr>`, `<tr><td>${tx`Rows without any difference`}</td><td class="n" colspan="2">${n(f.same_rows)}</td></tr>`, `<tr><td>${tx`Columns compared`}</td><td class="n" colspan="2">${n(f.compared)}</td></tr>`, `<tr><td>${tx`Totals that are the same`}</td><td class="n" colspan="2">${tx`${f.totals.length - wrong.length} of ${f.totals.length}`}</td></tr>`])}${lost(f)}
      ${open.length ? `<h2>${tx`Differences that are not explained`}</h2>${table([[tx`Kind of difference`], [tx`Rows`, "n"], [tx`Examples (key: old → new)`]], open.map((k) => `<tr><td>${name(k)}</td><td class="n">${n(k.rows)}</td><td>${examples(k)}</td></tr>`))}` : ""}
      ${said.length ? `<h2>${tx`Differences that are explained`}</h2>${table([[tx`Kind of difference`], [tx`Rows`, "n"], [tx`Reason`]], said.map((k) => `<tr><td>${name(k)}</td><td class="n">${n(k.rows)}</td><td>${esc(k.explained.reason)}<br><span class="soft">${esc([k.explained.by, when(k.explained.at)].filter(Boolean).join(", "))}</span></td></tr>`))}` : ""}
      ${wrong.length ? `<h2>${tx`Totals that differ`}</h2>${table([[tx`Column`], [tx`Old`, "n"], [tx`New`, "n"], [tx`Difference`, "n"]], wrong.map((t) => `<tr><td>${esc(t.column)}</td><td class="n">${amount(t.old)}</td><td class="n">${amount(t.new)}</td><td class="n">${amount(t.difference)}</td></tr>`))}` : ""}
      <h2>${tx`Day by day`}</h2>${table([[tx`Business date`], [tx`Result`], [tx`Not explained`, "n"], [tx`Explained`, "n"], [""]], days.slice(-31).map((d) => `<tr><td>${date(d.day)}</td><td>${MARK[d.state]} ${stateText(d)}</td><td class="n">${d.unexplained == null || d.state === "error" ? "–" : n(d.unexplained)}</td><td class="n">${d.explained == null || d.state === "error" ? "–" : n(d.explained)}</td><td>${d.changed ? tx`The design was changed before it` : ""}</td></tr>`))}
      <h2>${tx`How it was compared`}</h2><p>${tx`Old`}: <code>${esc(f.old_from)}</code><br>${tx`New`}: <code>${esc(f.new_from)}</code><br>${f.key.length ? tx`Key: ${esc(f.key.join(", "))}` : tx`No key: whole rows are compared`}${f.skip.length ? `<br>${tx`Not compared: ${esc(f.skip.join(", "))}`}` : ""}${f.personal.length ? `<br>${tx`Covered, because they are personal data: ${esc(f.personal.join(", "))}`}` : ""}</p><p class="soft">${tx`Every row and every column was compared. Only another way of writing the same value counts as the same, such as 10.0 and 10.00.`}</p></article>`;
  }
  const report = () => `<div class="tools"><p class="back"><a href="${link({ id: at.id, day: at.day })}">‹ ${esc(D.title || D.id)}</a></p><div class="row"><button type="button" class="main" data-do="print">${tx`Print or save as PDF`}</button><button type="button" data-do="html">${tx`Save as a web page`}</button>${D.result.found.rows_there ? `<button type="button" data-do="book">${tx`Differing rows as Excel`}</button>` : ""}</div></div><style>${PAPER}</style>${paper()}`;

  // ---- the settings ----
  const EMPTY = { how: "file", uri: "", connection: "", format_file: "", sheet: "", table: "", sql: "", dataset: "", more: "" };
  const takeSide = (s = {}) => ({ ...EMPTY, ...s, how: s.dataset ? "dataset" : s.uri || !(s.table || s.sql) ? "file" : "db" });
  function openForm(d) {
    F = d ? { id: d.id, title: d.title, was: d.text, old: takeSide(d.old_side), new: takeSide(d.new_side), key: [...d.key], skip: [...d.skip], personal: [...d.personal], day: d.day || d.today, schedule: d.schedule, at: "08:00" }
      : { id: "", title: "", old: takeSide(), new: takeSide(), key: [], skip: [], personal: [], day: "", at: "08:00" };
    Object.assign(F, { found: null, find: "", err: "", busy: "", dirty: false });
  }
  const items = (kind) => (window.projectItems?.() || []).filter((x) => x.kind === kind);
  function sideForm(which, title) {
    const s = F[which], field = (k, label, hint = "", more = "") => `<label>${label}<input data-side="${which}.${k}" value="${esc(s[k])}" autocomplete="off" spellcheck="false" ${more}>${hint ? `<small>${hint}</small>` : ""}</label>`;
    const list = (k, label, kind, none, hint = "") => `<label>${label}<select data-side="${which}.${k}">${none === null ? "" : `<option value="">${none}</option>`}${[...new Set([...items(kind).map((x) => x.id), s[k]].filter(Boolean))].map((x) => `<option${x === s[k] ? " selected" : ""}>${esc(x)}</option>`).join("")}</select>${hint ? `<small>${hint}</small>` : ""}</label>`;
    const how = `<label>${tx`Where the data is`}<select data-side="${which}.how">${[["file", tx`File`], ["db", tx`Table of a database`], ["dataset", tx`Dataset`]].map(([v, t]) => `<option value="${v}"${v === s.how ? " selected" : ""}>${t}</option>`).join("")}</select></label>`;
    const own = s.how === "file" ? field("uri", tx`File`, tx`Write the business date as ${"<code>${param.biz_date}</code>"}, so that every day has its own file`, `placeholder="data/${which}/loans_\${param.biz_date}.csv"`) + list("connection", tx`Connection`, "connection", tx`none, a file on this computer`) + list("format_file", tx`Format`, "format", tx`none, the file has a header`)
      : s.how === "db" ? list("connection", tx`Connection`, "connection", tx`Choose one`) + field("table", tx`Table`) + `<label>${tx`or a SELECT`}<textarea data-side="${which}.sql" rows="3" spellcheck="false">${esc(s.sql)}</textarea><small>${tx`Needed when the table keeps more than one day`}</small></label>`
      : list("dataset", tx`Dataset`, "dataset", tx`Choose one`, tx`The part of the business date is read`);
    return `<fieldset><legend>${title}</legend>${how}${own}<details${s.more ? " open" : ""}><summary>${tx`Other settings`}</summary><textarea data-side="${which}.more" rows="3" spellcheck="false" aria-label="${tx`Other settings`}">${esc(s.more)}</textarea><small>${tx`As in a node that reads a file or a database`}</small></details></fieldset>`;
  }
  const has = (list, c) => list.some((x) => x.toLowerCase() === c.toLowerCase());
  function columns() {
    const g = F.found, all = g ? [...g.columns, ...g.only_old, ...g.only_new] : [];
    for (const c of [...F.key, ...F.skip, ...F.personal]) if (!has(all, c)) all.push(c);
    if (!all.length) return `<p class="dim">${tx`Look at both sides first. The columns with the same name belong together.`}</p>`;
    const line = (c) => {
      const role = has(F.key, c) ? "key" : has(F.skip, c) ? "skip" : "", gone = g && (has(g.only_old, c) ? tx`only the old side has it` : has(g.only_new, c) ? tx`only the new side has it` : "");
      return `<tr data-name="${esc(c.toLowerCase())}"${F.find && !c.toLowerCase().includes(F.find.toLowerCase()) ? " hidden" : ""}><td><code>${esc(c)}</code>${gone && role !== "skip" ? `<small class="off">${gone}</small>` : ""}</td><td><select data-role="${esc(c)}" aria-label="${esc(c)}">${[["", tx`Compared`], ["key", tx`Key column`], ["skip", tx`Not compared`]].map(([v, t]) => `<option value="${v}"${v === role ? " selected" : ""}>${t}</option>`).join("")}</select></td><td><label class="tick"><input type="checkbox" data-personal="${esc(c)}"${has(F.personal, c) ? " checked" : ""}> ${tx`Personal data`}</label></td></tr>`;
    };
    const rank = (c) => (has(F.key, c) ? 0 : g && (has(g.only_old, c) || has(g.only_new, c)) ? 1 : has(F.skip, c) ? 2 : 3);
    const found = g ? `<p>${g.key.length ? (g.whole ? tx`${esc(g.key.join(", "))} is there only once on both sides, and fits ${n(g.matched)} of ${n(g.old_rows)} old rows.` : tx`${esc(g.key.join(", "))} is there only once in the first ${n(g.old_rows)} rows, and fits ${n(g.matched)} of them.`) : tx`No column or pair of columns is there only once. Choose the key yourself, or compare whole rows without one.`}</p>` : `<p class="dim">${tx`Look at both sides to see every column.`}</p>`;
    return `${found}${all.length > 12 ? `<input type="search" data-find value="${esc(F.find)}" placeholder="${tx`Find a column`}" aria-label="${tx`Find a column`}">` : ""}<div class="roles"><table>${[...all].sort((a, b) => rank(a) - rank(b)).map(line).join("")}</table></div>`;
  }
  function form() {
    const back = F.was ? link({ id: F.id }) : "/compare";
    return `<p class="back"><a href="${back}">‹ ${F.was ? esc(F.title || F.id) : tx`Old and new`}</a></p><h2>${F.was ? tx`Settings of the comparison` : tx`New comparison`}</h2><form class="setup" data-form="save" novalidate>
      <div class="sides">${sideForm("old", tx`Old`)}${sideForm("new", tx`New`)}</div>
      <div class="row"><label>${tx`Business date to look at`} <input type="date" data-f="day" value="${esc(F.day)}"></label><button type="button" data-do="look" ${F.busy ? "disabled" : ""}>${F.busy === "look" ? tx`Reading…` : tx`Look at both sides`}</button></div>
      <h3>${tx`Columns`}</h3><div data-columns>${columns()}</div>
      <h3>${tx`Name`}</h3><div class="row names"><label>${tx`Name`}<input data-f="id" value="${esc(F.id)}" ${F.was ? "disabled" : ""} spellcheck="false" autocomplete="off"><small>${tx`Letters, digits and _`}</small></label><label>${tx`What it is about`}<input data-f="title" value="${esc(F.title)}" autocomplete="off"></label></div>
      <div class="err" role="alert">${esc(F.err)}</div>
      <div class="cp-acts">${F.was ? `<button type="submit" class="main">${tx`Save`}</button>` : ""}<button type="button" data-do="once" class="${F.was ? "" : "main"}">${F.was ? tx`Save and compare` : tx`Compare once`}</button>${F.schedule ? "" : `<button type="button" data-do="daily">${tx`Save and compare every day`}</button><label class="time">${tx`at`} <input type="time" data-f="at" value="${esc(F.at)}"></label>`}<span class="sp"></span>${F.was ? `<button type="button" data-do="delete">${tx`Delete`}</button>` : ""}</div>
      <p class="dim">${F.schedule ? "" : tx`Every day needs a schedule. It is made for you and waits for both sides; you turn it on yourself.`}</p></form>`;
  }
  function sent() {
    const side = (s) => {
      const use = { file: ["uri", "connection", "format_file", "sheet"], db: ["connection", "table", "sql"], dataset: ["dataset"] }[s.how];
      return { ...Object.fromEntries(use.map((k) => [k, s[k]])), more: s.more };
    };
    return { id: F.id, title: F.title, key: F.key, skip: F.skip, personal: F.personal, old: side(F.old), new: side(F.new), was: F.was };
  }
  async function look() {
    F.busy = "look"; F.err = "";
    draw();
    try {
      F.found = await api("/api/compare/suggest", { ...sent(), day: F.day });
      if (!F.key.length) F.key = [...F.found.key];
    } catch (e) { F.err = e.message; }
    F.busy = "";
    draw();
  }
  async function store(more) {
    F.err = "";
    try {
      const v = await api("/api/compare/save", { ...sent(), ...more });
      F.dirty = false;
      if (v.schedule) return void (location.href = `/schedule?m=build#${encodeURIComponent(v.schedule)}`);
      go(link({ id: v.id, day: more.day }));
    } catch (e) { F.err = e.message; draw(); body.querySelector(".setup .err")?.scrollIntoView({ block: "center" }); }
  }
  window.unsaved = () => at.view === "new" && !!F?.dirty;
  addEventListener("beforeunload", (e) => { if (window.unsaved()) e.preventDefault(); });

  // ---- going and drawing ----
  function draw() {
    const wrong = problem ? `<div class="err" role="alert">${esc(problem)}</div>` : "";
    const top = body.scrollTop, focus = document.activeElement?.dataset?.kind;
    let html = "";
    if (at.view === "new") html = F ? form() : "";
    else if (at.view === "rows") html = R ? rows() : "";
    else if (at.view === "report") html = D?.result ? report() : "";
    else if (at.id) html = D?.id ? one() : "";
    else html = D?.all ? overview() : "";
    body.innerHTML = wrong + html;
    body.classList.toggle("printing", at.view === "report");
    body.scrollTop = top;
    if (focus) body.querySelector(`[data-kind="${focus}"]`)?.focus({ preventScroll: true });
  }
  const fail = (e) => { problem = e.message; draw(); body.scrollTop = 0; };

  async function load(fresh = true) {
    const mine = ++turn;
    at = Object.fromEntries(new URLSearchParams(location.search));
    if (fresh) { problem = ""; picked = 0; live = null; }
    try {
      if (at.view === "rows") {
        const v = await api(`/api/compare/rows?${new URLSearchParams(at)}`);
        if (mine === turn) [R, D] = [v, null];
      } else if (at.view === "new" && !at.id) {
        openForm(null);
        const v = await api("/api/compares");
        if (mine === turn) F.day ||= v.today;
      } else {
        const v = await api(at.id ? `/api/compare?${new URLSearchParams(at)}` : "/api/compares");
        if (mine !== turn) return;
        D = v;
        if (at.view === "new") openForm(v);
        else if (at.view === "report" && !v.result) throw new Error(tx`There is no result yet.`);
        else if (v.running) follow(v.running);
      }
    } catch (e) {
      if (mine === turn) problem = e.message;
    }
    if (mine === turn) draw();
  }
  function go(to, instead = false) {
    history[instead ? "replaceState" : "pushState"](null, "", to);
    body.scrollTop = 0;
    [D, R, F] = [null, null, null];
    load();
  }
  /** Until the comparison of this page has ended. */
  function follow(day) {
    const mine = turn, id = D.id;
    live = { day, rows: 0 };
    const tick = async () => {
      if (mine !== turn) return;
      let v;
      try { v = await api(`/api/compare/running?id=${encodeURIComponent(id)}`); } catch { return void setTimeout(tick, 3000); }
      if (mine !== turn) return;
      if (v.running) {
        live = v;
        draw();
        return void setTimeout(tick, 1000);
      }
      live = null;
      history.replaceState(null, "", link({ id, day }));
      await load();
      if (v.error) fail(new Error(message(v.error)));
    };
    setTimeout(tick, 300);
  }
  async function act(what, send, then = () => load(false)) {
    try {
      problem = "";
      await api(`/api/compare/${what}`, { id: D?.id || F?.id, ...send });
      await then();
    } catch (e) { fail(e); }
  }

  body.addEventListener("click", async (e) => {
    const a = e.target.closest("a[href^='/compare']");
    if (a && !e.metaKey && !e.ctrlKey && !e.shiftKey) {
      e.preventDefault();
      if (window.unsaved() && !confirm(window.TEXT.shell.leave)) return;
      return go(a.getAttribute("href"));
    }
    const t = e.target.closest("[data-kind],[data-do]");
    if (!t) return;
    if (t.dataset.kind) { picked = +t.dataset.kind; return draw(); }
    const f = D?.result?.found;
    switch (t.dataset.do) {
      case "stop": return act("stop", {}, () => {});
      case "unexplain": { const { column, kind, only } = f.differences[picked].explained; return act("unexplain", { rule: { column, kind, only } }); }
      case "excel": return excel(t, at.kind ? +at.kind : null);
      case "book": return excel(t, null);
      case "print": return window.print();
      case "html": return save(new Blob([`<!DOCTYPE html><html lang="${document.documentElement.lang}"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>${esc(D.title || D.id)} ${f.day}</title><style>body{margin:0;background:#eef1f5}${PAPER}</style></head><body>${paper()}</body></html>`], { type: "text/html" }), `${D.id}_${f.day}.html`);
      case "look": return look();
      case "once": return store({ day: F.day });
      case "daily": return store({ daily: F.at || "08:00" });
      case "delete": if (confirm(tx`Delete the comparison ${F.title || F.id}? Its results stay in the folder state.`)) { F.dirty = false; act("delete", {}, () => go("/compare")); }
    }
  });
  body.addEventListener("submit", (e) => {
    e.preventDefault();
    const data = Object.fromEntries(new FormData(e.target));
    switch (e.target.dataset.form) {
      case "run": return act("run", { day: data.day }, () => { follow(data.day); draw(); });
      case "explain": { const f = D.result.found; return act("explain", { day: f.day, run: f.run, kind: picked, only_shared: !!data.only, reason: data.reason }); }
      case "find": return go(link({ ...at, find: data.find.trim(), from: "" }));
      case "save": return store({});
    }
  });
  const swap = (list, c, on) => { const i = list.findIndex((x) => x.toLowerCase() === c.toLowerCase()); if (on && i < 0) list.push(c); if (!on && i >= 0) list.splice(i, 1); };
  body.addEventListener("input", (e) => {
    const t = e.target, d = t.dataset;
    if (d.find !== undefined) {
      F.find = t.value;
      for (const r of body.querySelectorAll(".roles tr")) r.hidden = !r.dataset.name.includes(F.find.toLowerCase());
      return;
    }
    if (d.side) { const [w, k] = d.side.split("."); F[w][k] = t.value; F.dirty = true; }
    if (d.f) { F[d.f] = t.value; if (d.f !== "day") F.dirty = true; }
  });
  body.addEventListener("change", (e) => {
    const t = e.target, d = t.dataset;
    if (d.run !== undefined) return go(link({ id: at.id, day: D.day, run: t.value }));
    if (d.pick !== undefined) return go(link({ ...at, kind: t.value, from: "" }));
    if (d.all !== undefined) { allColumns = t.checked; return draw(); }
    if (d.role !== undefined) { swap(F.key, d.role, t.value === "key"); swap(F.skip, d.role, t.value === "skip"); F.dirty = true; }
    if (d.personal !== undefined) { swap(F.personal, d.personal, t.checked); F.dirty = true; }
    if (d.side?.endsWith(".how")) return draw();
    if (d.side?.endsWith(".uri") && F.day) {
      // The date of the day is meant as the day of each run.
      const [w] = d.side.split(".");
      F[w].uri = t.value = t.value.replaceAll(F.day.replaceAll("-", ""), "${param.biz_date}").replaceAll(F.day, "${param.biz_date:yyyy-MM-dd}");
    }
  });
  // The connections and datasets of the project may come after the page.
  addEventListener("popstate", () => load());
  load();
})();
