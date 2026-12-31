// The tests of a pipeline: a list, and an editor for one of them.
(() => {
  "use strict";

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.tests;
  const button = (label, data, more = "btn-secondary") => `<button type="button" class="btn ${more} btn-sm" ${data}>${esc(label)}</button>`;

  /** `app` has: api(path, options), file(), params(), given(), env(), wide(on), changed(). */
  window.testPanel = (box, app) => {
    // `D` the tests of the file, `E` the one that is open, `ran` the last results by name.
    let D = null, E = null, ran = {}, told = "", say = "", busy = "";
    const ask = (more) => app.api("/api/pipeline/tests", { method: "POST", body: JSON.stringify({ file: app.file(), ...more }) });

    function list() {
      const lines = D.tests.map((t, i) => {
        const r = ran[t.id], look = !r ? "" : r.status === "PASS" ? "badge-ok" : r.status === "SKIP" ? "badge-warn" : "badge-err";
        const on = t.kind === "flow" ? T.flow : t.kind === "check" ? `<code>${esc(t.settings.assert)}</code>` : `<code>${esc(t.target)}</code>`;
        return `<tr><td>${r ? `<span class="badge ${look}">${esc(T[r.status] || r.status)}</span>` : T.not}</td><td>${esc(t.id)}</td><td>${on}</td><td class="test-why">${r?.status === "FAIL" ? esc(r.detail) : ""}</td>
          <td class="test-acts">${t.kind === "function" ? `<small>${T.inFile}</small>` : button(T.change, `data-open="${i}"`)}${button(T.remove, `data-remove="${i}"`)}</td></tr>`;
      }).join("");
      return `<div class="test-bar">${button(T.addStep, 'data-new="step"')}${button(T.addFlow, 'data-new="flow"')}${button(T.addCheck, 'data-new="check"')}${D.tests.length ? button(T.run, "data-run", "btn-primary") : ""}<b role="status">${esc(told)}</b></div>
        <p class="test-note">${T.what}</p>${error()}
        ${lines ? `<table class="data-table"><thead><tr><th>${T.status}</th><th>${T.name}</th><th>${T.on}</th><th>${T.detail}</th><th></th></tr></thead><tbody>${lines}</tbody></table>` : `<p>${T.none}</p>`}`;
    }
    const error = () => (say ? `<div class="test-err" role="alert">${esc(say)}</div>` : "");

    function grid(side, g, n) {
      const at = (x, y) => `data-cell="${side},${n},${y},${x}"`;
      return `<div class="test-grid"><div class="test-bar"><code>${esc(g.name)}</code>${side === "expect" ? `<button type="button" class="test-x" data-no-table="${n}" title="${esc(T.noTable(g.name))}" aria-label="${esc(T.noTable(g.name))}">×</button>` : ""}</div>
        ${g.headers.length ? `<div class="test-wide"><table class="data-table"><thead><tr>${g.headers.map((h, x) => `<th>${esc(h)} <button type="button" class="test-x" data-no-column="${side},${n},${x}" title="${esc(T.noColumn(h))}" aria-label="${esc(T.noColumn(h))}">×</button></th>`).join("")}<th></th></tr></thead>
        <tbody>${g.rows.map((r, y) => `<tr>${g.headers.map((h, x) => `<td><input ${at(x, y)} value="${esc(r[x])}" size="${Math.max(6, ...g.rows.map((q) => String(q[x] ?? "").length))}" aria-label="${esc(h)}" autocomplete="off" spellcheck="false"></td>`).join("")}<td><button type="button" class="test-x" data-no-line="${side},${n},${y}" title="${T.noLine}" aria-label="${T.noLine}">×</button></td></tr>`).join("")}</tbody></table></div>` : ""}
        <div class="test-bar">${g.headers.length ? button(T.row, `data-line="${side},${n}"`, "btn-ghost") : ""}<input data-column="${side},${n}" placeholder="${T.columnName}" aria-label="${T.columnName}" autocomplete="off" spellcheck="false">${button(T.column, `data-add-column="${side},${n}"`, "btn-ghost")}</div></div>`;
    }
    const field = (label, inner, hint = "") => `<label class="test-field"><span>${label}</span>${inner}${hint ? `<small>${esc(hint)}</small>` : ""}</label>`;
    const setting = (key, more = "") => `<input data-set="${key}" value="${esc(E.t.settings[key])}" autocomplete="off" spellcheck="false" ${more}>`;

    function editor() {
      const t = E.t, name = field(T.name, `<input data-id value="${esc(t.id)}" autocomplete="off" spellcheck="false">`);
      const end = `${error()}<div class="test-bar">${button(T.save, "data-save", "btn-primary")}${button(T.cancel, "data-cancel")}</div>`;
      if (t.kind === "check") {
        const [a, b] = [...D.sinks, "sink_a", "sink_b"], way = t.settings.on_fail || "";
        return `<div class="test-form">${name}${field(T.check, `<textarea data-set="assert" rows="2" spellcheck="false">${esc(t.settings.assert)}</textarea>`, T.checkHint(a, b))}
          <div class="test-row">${field(T.broken, `<select data-set="on_fail"><option value="">${T.stop}</option><option value="warn"${way === "warn" ? " selected" : ""}>${T.warn}</option></select>`)}${field(T.tolerance, setting("tolerance", 'placeholder="0.01"'))}</div>${end}</div>`;
      }
      const step = t.kind === "step" ? field(T.step, `<select data-target><option value="">${T.choose}</option>${D.steps.map((s) => `<option${s.id === t.target ? " selected" : ""}>${esc(s.id)}</option>`).join("")}</select>`) : "";
      if (busy) return `<div class="test-form"><div class="test-row">${step}${name}</div><p role="status">${esc(busy)}</p></div>`;
      if (t.kind === "step" && !t.target) return `<div class="test-form">${step}${end}</div>`;
      const own = t.settings.params || {}, params = app.params().filter((p) => p.name in own || t.kind === "flow" || p.param_type.startsWith("date"));
      const rest = (t.kind === "flow" ? [...D.sinks, ...D.steps.flatMap((s) => (s.outputs[0] === "out" ? [s.id] : s.outputs.map((o) => `${s.id}.${o}`)))] : D.steps.find((s) => s.id === t.target)?.outputs || []).filter((n) => !t.expect.some((g) => g.name === n));
      const out = [...new Set(t.inputs.flatMap((g) => g.left_out || []))];
      return `<div class="test-form"><div class="test-row">${step}${name}</div>
        ${params.length ? `<h4>${T.params}</h4><div class="test-row">${params.map((p) => field(esc(p.name), `<input data-param="${esc(p.name)}" value="${esc(own[p.name])}" placeholder="${esc(T.usual(p.default))}" autocomplete="off" spellcheck="false">`)).join("")}</div>` : ""}
        <h4>${T.given}</h4><p class="test-note">${T.givenWhat}</p>${E.note ? `<p class="test-note">${esc(E.note)}</p>` : ""}${t.inputs.map((g, n) => grid("inputs", g, n)).join("")}${out.length ? `<div class="test-bar"><small>${esc(T.leftOut(out.join(tx`, `)))}</small>${button(T.allColumns, "data-all", "btn-ghost")}</div>` : ""}
        <h4>${T.expected}</h4><p class="test-note">${T.expectedWhat}</p>
        <div class="test-bar">${button(T.fill, "data-fill", "btn-primary")}${rest.length ? `<select data-from aria-label="${T.from}"><option value="">${T.from}</option>${rest.map((n) => `<option>${esc(n)}</option>`).join("")}</select>` : ""}</div>
        ${t.expect.map((g, n) => grid("expect", g, n)).join("")}
        <label class="test-tick"><input type="checkbox" data-only${t.settings.match_mode === "subset" ? " checked" : ""}> ${T.only}</label>
        <div class="test-row">${field(T.tolerance, setting("tolerance", 'placeholder="0.01"'))}${field(T.relative, setting("relative_tolerance"))}</div>${end}</div>`;
    }
    function draw() {
      if (!D) return;
      const wide = box.querySelectorAll(".test-wide"), left = [...wide].map((w) => w.scrollLeft), top = box.parentElement.scrollTop;
      box.innerHTML = E ? editor() : list();
      box.querySelectorAll(".test-wide").forEach((w, i) => { w.scrollLeft = left[i] || 0; });
      box.parentElement.scrollTop = top;
    }

    /** `fresh` for another pipeline; without it the last results stay. */
    async function load(fresh) {
      if (E && !fresh) return;
      if (fresh) { E = D = null; ran = {}; told = say = busy = ""; box.innerHTML = ""; }
      if (!app.file()) return;
      const file = app.file();
      try {
        const d = await ask();
        if (file === app.file()) D = d;
      } catch (e) { box.innerHTML = `<div class="test-err">${esc(e.message)}</div>`; }
      draw();
    }
    function open(t, was) {
      E = { t: structuredClone(t), was, note: "", before: JSON.stringify(t) };
      say = "";
      app.wide(true);
      draw();
      box.parentElement.scrollTop = 0;
    }
    function close() { E = null; say = ""; app.wide(false); draw(); }

    /** The tables of a new test. */
    async function start(all = false) {
      const t = E.t, step = D.steps.find((s) => s.id === t.target);
      t.expect = (t.kind === "flow" ? D.sinks : step.outputs).map((name) => ({ name, headers: [], rows: [] }));
      const names = new Set(D.tests.map((x) => x.id)), base = t.kind === "flow" ? "tc_flow" : `tc_${t.target}`;
      if (!t.id || t.id === E.suggested) {
        let id = base;
        for (let n = 2; names.has(id); n++) id = `${base}_${n}`;
        E.suggested = t.id = id;
      }
      busy = T.reading;
      draw();
      // Another step may be chosen while this one is read.
      const turn = (E.turn = {});
      try {
        const r = await ask({ start: { target: t.target, env: app.env(), params: app.given(), all } });
        if (E?.turn !== turn) return;
        t.inputs = r.inputs;
        // The date the rows were read with, so that the test does not change with the default.
        const used = app.given(), dates = app.params().filter((p) => p.param_type.startsWith("date") && (used[p.name] || p.default)).map((p) => [p.name, used[p.name] || p.default]);
        if (dates.length) t.settings.params = Object.fromEntries(dates);
        E.note = "";
      } catch (e) {
        if (E?.turn !== turn) return;
        t.inputs = app.inputs(t.target).map(([name, headers]) => ({ name, headers, rows: [] }));
        E.note = T.noRows(e.message);
      }
      busy = "";
      E.before = JSON.stringify(t);
      draw();
    }
    /** As it is sent: settings without a value are left out. */
    function asked() {
      const t = structuredClone(E.t);
      for (const [k, v] of Object.entries(t.settings)) if (v === "" || v === null || (k === "params" && !Object.keys(v).length)) delete t.settings[k];
      return t;
    }
    async function fill() {
      say = "";
      try {
        const r = await ask({ result: asked(), was: E.was });
        E.t.expect = E.t.expect.map((g) => {
          const got = r.expect.find((x) => x.name === g.name) || g;
          // Columns that were taken out stay out.
          if (E.t.settings.match_mode !== "subset" || !g.headers.length) return got;
          const at = g.headers.map((h) => got.headers.indexOf(h)).filter((i) => i >= 0);
          return { name: g.name, headers: at.map((i) => got.headers[i]), rows: got.rows.map((q) => at.map((i) => q[i])) };
        });
      } catch (e) { say = e.message; }
      draw();
    }
    async function change(more) {
      D = await ask({ change: more });
      ran = {}; told = "";
      app.changed();
    }
    async function save() {
      say = "";
      if (E.t.kind !== "check" && (!E.t.expect.length || E.t.expect.some((g) => !g.headers.length))) { say = T.empty; return draw(); }
      try {
        await change({ was: E.was, test: asked() });
        close();
      } catch (e) { say = e.message; draw(); }
    }
    async function run() {
      told = "";
      const r = await app.api("/api/pipeline/test", { method: "POST", body: JSON.stringify({ file: app.file() }) });
      ran = Object.fromEntries(r.outcomes.map((o) => [o.id, o]));
      told = T.ran(r.passed, r.failed);
      if (!E) draw();
      return r;
    }

    const place = (s) => { const [side, n, ...at] = s.split(","); return [E.t[side][n], ...at.map(Number)]; };
    box.addEventListener("input", (e) => {
      const d = e.target.dataset, v = e.target.value;
      if (!E) return;
      if (d.cell) { const [g, y, x] = place(d.cell); g.rows[y][x] = v; }
      if (d.id !== undefined) E.t.id = v.trim();
      if (d.set) E.t.settings[d.set] = v;
      if (d.param) {
        const own = { ...E.t.settings.params };
        if (v) own[d.param] = v; else delete own[d.param];
        E.t.settings.params = own;
      }
    });
    box.addEventListener("change", (e) => {
      const d = e.target.dataset, v = e.target.value;
      if (!E) return;
      if (d.target !== undefined) { E.t.target = v; if (v) start(); else draw(); }
      if (d.from !== undefined && v) { E.t.expect.push({ name: v, headers: [], rows: [] }); draw(); }
      if (d.only !== undefined) { if (e.target.checked) E.t.settings.match_mode = "subset"; else delete E.t.settings.match_mode; }
    });
    box.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && e.target.dataset.column) box.querySelector(`[data-add-column="${e.target.dataset.column}"]`).click();
    });
    box.addEventListener("click", async (e) => {
      const d = e.target.closest("button")?.dataset;
      if (!d) return;
      if (d.run !== undefined) return void app.run();
      if (d.open) return open(D.tests[d.open], D.tests[d.open].id);
      if (d.remove) {
        const { id } = D.tests[d.remove];
        if (!confirm(T.sure(id))) return;
        try { await change({ was: id, test: null }); say = ""; } catch (x) { say = x.message; }
        return draw();
      }
      if (d.new) {
        const target = d.new === "step" && D.steps.some((s) => s.id === app.selected()) ? app.selected() : "";
        open({ id: "", kind: d.new, target, settings: {}, inputs: [], expect: [] }, null);
        if (d.new === "flow" || target) start();
        return;
      }
      if (!E) return;
      if (d.save !== undefined) return void save();
      if (d.fill !== undefined) return void fill();
      if (d.all !== undefined) { if (!dirty() || confirm(T.readAgain)) start(true); return; }
      if (d.cancel !== undefined) { if (!dirty() || confirm(T.leave)) close(); return; }
      if (d.noTable) E.t.expect.splice(d.noTable, 1);
      if (d.line) { const [g] = place(d.line); g.rows.push(g.headers.map((_, x) => g.rows.at(-1)?.[x] ?? "")); }
      if (d.noLine) { const [g, y] = place(d.noLine); g.rows.splice(y, 1); }
      if (d.noColumn) {
        const [g, x] = place(d.noColumn);
        g.headers.splice(x, 1);
        g.rows.forEach((r) => r.splice(x, 1));
        if (d.noColumn.startsWith("expect")) E.t.settings.match_mode = "subset";
      }
      if (d.addColumn) {
        const [g] = place(d.addColumn), name = box.querySelector(`[data-column="${d.addColumn}"]`).value.trim();
        if (!name || g.headers.includes(name)) return;
        g.headers.push(name);
        if (!g.rows.length) g.rows.push([]);
        g.rows.forEach((r) => { while (r.length < g.headers.length) r.push(""); });
      }
      draw();
    });
    const dirty = () => !!E && JSON.stringify(E.t) !== E.before;
    return { load, run, dirty, draw };
  };
})();
