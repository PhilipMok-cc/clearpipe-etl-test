// All rows of a node, a dataset or an output file, and one SELECT over them. The rows stay on the
// machine where ClearPipe runs; the page only has those around the ones that are on the screen.
(() => {
  "use strict";
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const D = window.TEXT.allData;
  const count = (n) => Number(n).toLocaleString("en-US");
  const HEIGHT = 26, CHUNK = 200;
  // Browsers cannot scroll over more. With more rows, a move of the bar skips some, the wheel and keys do not.
  const MOST = 10_000_000;

  const word = (n) => (/^[a-z_][a-z0-9_]*$/.test(n) ? n : `"${n.replaceAll('"', '""')}"`);
  const table = (n) => n.split(".").map(word).join(".");

  async function api(path, body, more = {}) {
    let r;
    try {
      r = await fetch(`/api/data/${path}`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body), ...more });
    } catch {
      throw new Error(window.TEXT.offline);
    }
    const v = reply(await r.json().catch(() => ({ error: `HTTP ${r.status}` })));
    if (!r.ok) throw new Error(v.error);
    return v;
  }

  /** Put a SELECT and its rows into `d`.
   * `from`: what to look at, as the API wants it. `name`: its name in the SELECT. `tables`: others that can be named there.
   * `start`: the SELECT to begin with when it is not everything; an empty one waits for a person. */
  function panel(d, { from, name, env, tables = [], start }) {
    const inWindow = d.tagName === "DIALOG";
    d.innerHTML = `<form novalidate>
      ${inWindow ? `<div class="ad-head"><h2></h2><span class="ad-outs" role="group" aria-label="${esc(D.outputs)}"></span><button type="button" data-no>${esc(D.close)}</button></div>` : ""}
      <label class="ad-sql">${esc(D.sql)}<textarea rows="${inWindow ? 2 : 5}" spellcheck="false"></textarea></label>
      <div class="ad-acts"><button type="submit" class="main">${esc(D.run)}</button><button type="button" data-stop hidden>${esc(D.stop)}</button>${inWindow ? `<button type="button" data-again>${esc(D.again)}</button>` : `<button type="button" data-whole>${esc(D.open)}</button>`}
        <span class="ad-sum" role="status"></span><span class="ad-save" hidden><a data-save="csv" download>${esc(D.csv)}</a><a data-save="parquet" download>${esc(D.parquet)}</a></span></div>
      ${tables.length ? `<details class="ad-tables"><summary>${esc(D.tables)}</summary><div>${tables.map((t) => `<button type="button" data-table="${esc(t)}">${esc(t)}</button>`).join("")}</div></details>` : ""}
      <ul class="ov-notes ad-notes"></ul><div class="err" role="alert"></div>
      <div class="ad-grid" tabindex="0"><div class="ad-all"><table></table></div></div></form>`;
    const $ = (s) => d.querySelector(s);
    const sql = $("textarea"), grid = $(".ad-grid"), all = $(".ad-all"), rowsAt = $("table"), sum = $(".ad-sum"), err = $(".err");
    let id = null, result = 0, asked = 0, chunks = new Map(), waits = new Set(), columns = [], widths = [], total = 0, done = true, first = 0, placed = -1, timer = 0, moved = 0;
    const plain = () => `SELECT * FROM ${table(name)}`;
    const title = () => {
      if (inWindow) $("h2").textContent = D.title(name);
      sql.value = plain();
    };
    title();
    if (start !== undefined) sql.value = start;

    const seen = () => Math.max(1, Math.floor((grid.clientHeight - HEIGHT) / HEIGHT));
    const last = () => Math.max(0, total - seen());
    const scaled = () => (total + 2) * HEIGHT > MOST;

    const wide = (t) => {
      let w = 0;
      for (const x of (t ?? "").slice(0, 60)) w += x > "\u2e7f" ? 1.8 : 1;
      return w;
    };

    function forget() {
      chunks = new Map(); waits = new Set(); columns = []; widths = []; total = 0; first = 0;
      grid.scrollTop = grid.scrollLeft = placed = 0;
    }

    async function ask(again) {
      const my = ++asked, text = sql.value.trim().replace(/;$/, "").trim();
      clearTimeout(timer);
      result = 0;
      forget();
      done = false;
      moved = 0;
      err.textContent = "";
      $(".ad-notes").innerHTML = "";
      sum.textContent = D.starts;
      $("[data-stop]").hidden = false;
      $(".ad-save").hidden = true;
      draw();
      try {
        const a = await api("ask", { id, from, env, again, sql: !text || text === plain() ? null : text });
        // The window was closed before it had a number.
        if (!d.isConnected) return void api("close", { id: a.id }).catch(() => {});
        id = a.id;
        if (my !== asked) return;
        result = a.result;
        if (a.changed) d.dataset.changed = "1";
        else delete d.dataset.changed;
        fetchRows(0);
      } catch (e) {
        if (my === asked) fail(e);
      }
    }

    function fail(e) {
      done = true;
      sum.textContent = "";
      err.textContent = e.message;
      $("[data-stop]").hidden = true;
    }

    async function fetchRows(c) {
      if (waits.has(c) || !result) return;
      waits.add(c);
      const my = asked;
      try {
        const v = await api("rows", { id, result, from: c * CHUNK, count: CHUNK });
        if (my !== asked) return;
        waits.delete(c);
        take(c, v);
      } catch (e) {
        if (my === asked) fail(e);
      }
    }

    function take(c, v) {
      // An answer from before the other Worker began.
      if (v.on.moved < moved) return void fetchRows(c);
      if (v.on.moved > moved) {
        moved = v.on.moved;
        forget();
      }
      if (!columns.length) columns = v.columns;
      // Only wider, so that nothing moves back and forth.
      widths = columns.map(([n], i) => Math.max(widths[i] || 0, Math.min(360, 24 + 7.6 * Math.max(n.length, ...v.rows.map((r) => wide(r[i]))))));
      // Fewer rows than shown before: an older answer that came later.
      total = Math.max(total, v.total);
      done = v.done;
      if (v.rows.length === CHUNK || v.done) chunks.set(c, v.rows);
      else if (v.rows.length) chunks.set(c, Object.assign(v.rows, { part: true }));
      // Far away from here they only take memory.
      if (chunks.size > 60) for (const k of [...chunks.keys()].slice(0, 30)) if (k !== c) chunks.delete(k);
      if (v.shown && from.kind === "step" && v.shown !== name) {
        const typed = sql.value !== plain();
        from = { ...from, target: v.shown };
        name = v.shown;
        if (!typed) title();
      }
      if (inWindow) $(".ad-outs").innerHTML = v.outputs.map((o) => `<button type="button" data-out="${esc(o)}" aria-pressed="${o === name}">${esc(o.includes(".") ? o.slice(o.indexOf(".") + 1) : o)}</button>`).join("");
      const notes = [...(d.dataset.changed ? [D.changed] : []), ...(moved ? [D.moved] : []), ...v.notes];
      $(".ad-notes").innerHTML = notes.map((n) => `<li>${esc(n)}</li>`).join("");
      err.textContent = v.error || "";
      const at = v.read_at ? new Date(v.read_at * 1000).toLocaleTimeString("en-GB") : "";
      sum.textContent = v.done ? (v.stopped ? D.stopped(count(total)) : v.error ? (total ? D.sofar(count(total)) : "") : D.rows(count(total), at)) : v.waiting ? (v.on.held ? D.held(v.on.held) : v.waiting === 1 ? D.next : D.waiting(v.waiting)) : total ? D.reading(count(total)) : v.step ? D.computing(v.step, count(v.read)) : D.starts;
      sum.title = v.on.machine ? D.machine(v.on.machine) : "";
      $("[data-stop]").hidden = v.done;
      $(".ad-save").hidden = !v.done || v.stopped || !!v.error;
      for (const a of d.querySelectorAll("[data-save]")) a.href = `/api/data/download?${new URLSearchParams({ id, result, format: a.dataset.save })}`;
      draw();
      clearTimeout(timer);
      if (!v.done) timer = setTimeout(() => fetchRows(Math.floor(first / CHUNK)), total ? 700 : 300);
    }

    function draw() {
      all.style.height = `${Math.min(MOST, (total + 2) * HEIGHT)}px`;
      const from = Math.max(0, Math.min(first, last())), to = Math.min(total, from + seen() + 2);
      const numbers = 26 + 7.6 * count(total).length;
      all.style.width = `${widths.reduce((a, b) => a + b, numbers)}px`;
      const number = columns.map(([, t]) => /^(decimal|int|a floating)/i.test(t));
      let body = "";
      for (let i = from; i < to; i++) {
        const c = Math.floor(i / CHUNK), r = chunks.get(c)?.[i - c * CHUNK];
        if (!r && !waits.has(c)) fetchRows(c);
        body += `<tr><th scope="row">${count(i + 1)}</th>${columns.map((_, j) => {
          const v = r?.[j];
          if (!r) return "<td></td>";
          return v === null ? `<td class="null">${esc(D.empty)}</td>` : `<td${number[j] ? ' class="n"' : ""} title="${esc(v)}">${esc(v)}</td>`;
        }).join("")}</tr>`;
      }
      rowsAt.innerHTML = columns.length ? `<colgroup><col style="width:${numbers}px">${widths.map((w) => `<col style="width:${w}px">`).join("")}</colgroup>
        <thead><tr><th></th>${columns.map(([n, t], i) => `<th scope="col"${number[i] ? ' class="n"' : ""} title="${esc(n)} · ${esc(t)}">${esc(n)}</th>`).join("")}</tr></thead><tbody>${body}</tbody>` : "";
      rowsAt.style.top = `${scaled() ? grid.scrollTop : from * HEIGHT}px`;
    }

    /** Show the row `n` at the top. */
    function go(n) {
      first = Math.max(0, Math.min(n, last()));
      const room = all.offsetHeight - grid.clientHeight;
      grid.scrollTop = placed = scaled() ? Math.round((first / Math.max(1, last())) * room) : first * HEIGHT;
      placed = grid.scrollTop;
      draw();
    }
    let rest = 0;
    grid.addEventListener("scroll", () => {
      if (Math.abs(grid.scrollTop - placed) >= 1) {
        placed = grid.scrollTop;
        const room = all.offsetHeight - grid.clientHeight;
        first = scaled() ? Math.round((placed / Math.max(1, room)) * last()) : Math.min(last(), Math.floor(placed / HEIGHT));
      }
      draw();
    });
    grid.addEventListener("wheel", (e) => {
      if (!scaled() || Math.abs(e.deltaX) > Math.abs(e.deltaY)) return;
      e.preventDefault();
      rest += (e.deltaMode === 1 ? e.deltaY * HEIGHT : e.deltaY) / HEIGHT;
      const step = Math.trunc(rest);
      rest -= step;
      if (step) go(first + step);
    }, { passive: false });
    grid.addEventListener("keydown", (e) => {
      const to = { ArrowDown: first + 1, ArrowUp: first - 1, PageDown: first + seen(), PageUp: first - seen(), Home: 0, End: last() }[e.key];
      if (to === undefined) return;
      e.preventDefault();
      go(to);
    });
    const size = new ResizeObserver(draw);
    size.observe(grid);

    $("form").addEventListener("submit", (e) => {
      e.preventDefault();
      ask(false);
    });
    sql.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
        e.preventDefault();
        ask(false);
      }
    });
    d.addEventListener("click", (e) => {
      const b = e.target.closest("button");
      if (!b) return;
      if (b.dataset.no !== undefined) d.close();
      else if (b.dataset.whole !== undefined) {
        sql.value = plain();
        ask(false);
      }
      else if (b.dataset.stop !== undefined) api("stop", { id }).catch(fail);
      else if (b.dataset.again !== undefined) ask(true);
      else if (b.dataset.out) {
        from = { ...from, target: b.dataset.out };
        name = b.dataset.out;
        title();
        ask(false);
      } else if (b.dataset.table) {
        sql.setRangeText(table(b.dataset.table), sql.selectionStart, sql.selectionEnd, "end");
        sql.focus();
      }
    });
    // Also when the page is left: the rows are deleted then.
    const leave = () => id && api("close", { id }, { keepalive: true }).catch(() => {});
    addEventListener("pagehide", leave);
    if (sql.value.trim()) ask(false);
    /** Forget the rows. */
    return () => {
      asked++;
      clearTimeout(timer);
      size.disconnect();
      removeEventListener("pagehide", leave);
      d.remove();
      leave();
    };
  }

  function open(what) {
    const d = document.createElement("dialog");
    d.className = "cp-ask ad-window";
    document.body.append(d);
    d.showModal();
    const end = panel(d, what);
    d.querySelector(".ad-grid").focus();
    d.addEventListener("close", end);
  }

  window.allData = { open, panel };
})();
