// Editing the file of a format or a service: its settings in a form, or the whole file as text.
(() => {
  "use strict";

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.file;

  async function api(path, body) {
    let r;
    try {
      r = await fetch(path, body ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : {});
    } catch {
      throw new Error(window.TEXT.offline);
    }
    const v = reply(await r.json().catch(() => ({ error: `HTTP ${r.status}` })));
    if (!r.ok) throw new Error(v.error);
    return v;
  }

  // Settings of a file that only cleans and checks, instead of describing a CSV or fixed-width file.
  window.isRules = (config) => !!config && (config.dataset !== undefined || (config.table !== undefined && config.connection !== undefined) || ["excel", "json", "xml", "parquet", "database"].includes(config.format));

  // Opens `how` (settings, text or a table) in `box`. `done(saved)` puts back what was there.
  async function open(box, kind, file, how, done) {
    if (window.unsaved?.() && !confirm(T.leave)) return;
    let dirty = false;
    const leave = (saved) => { window.unsaved = null; if (saved) window.refreshObjects?.(); done(saved); };
    let s;
    try {
      s = await api(`/api/source?kind=${kind}&file=${encodeURIComponent(file)}`);
    } catch (e) {
      box.innerHTML = `<div class="err" role="alert">${esc(e.message)}</div>`;
      return;
    }
    const send = async (change) => {
      const err = box.querySelector(".err");
      err.textContent = "";
      try {
        await api("/api/source", { kind, file, was: s.text, ...change });
        leave(true);
      } catch (e) {
        err.textContent = e.message;
        err.scrollIntoView({ block: "nearest" });
      }
    };
    window.unsaved = () => dirty;
    box.oninput = () => { dirty = true; };
    const acts = `<div class="cp-acts"><button type="button" class="main" data-save-file>${T.save}</button><button type="button" data-no>${T.cancel}</button></div><div class="err" role="alert"></div>`;

    if (how === "text" || !s.config) {
      box.innerHTML = `<textarea class="file-edit" spellcheck="false" aria-label="${esc(file)}"></textarea>${acts}`;
      const text = box.querySelector("textarea");
      text.value = s.text;
      box.querySelector("[data-save-file]").addEventListener("click", () => send({ text: text.value }));
      text.focus();
    } else if (how === "settings") {
      const rules = kind === "format" && window.isRules(s.config);
      box.innerHTML = `<div class="set-form cp-form" data-form="${rules ? "rules" : kind}"></div><div class="cp-acts"><button type="button" data-no>${T.cancel}</button></div><div class="err" role="alert"></div>`;
      const items = window.projectItems?.() || [];
      const lists = { connections: s.connections, calendars: s.calendars, datasets: items.filter((x) => x.kind === "dataset").map((x) => x.name), flows: items.filter((x) => x.kind === "pipeline" || x.kind === "subflow").map((x) => x.id) };
      // Without `format`, the layout column tells that a file is of fixed width.
      if (kind === "format" && !rules && !s.config.format && /^\|.*\blayout\b.*\|\s*$/m.test(s.text)) s.config.format = "fixed";
      const form = box.firstElementChild;
      window.ClearPipeSettings.mount(form, { config: s.config }, lists, (settings, problem) => (problem ? (box.querySelector(".err").textContent = problem) : send({ settings })));
      form.addEventListener("click", (e) => { if (e.target.closest("[data-add], [data-del], [data-up], [data-chip]")) dirty = true; });
    } else {
      grid(box, how.table, acts, () => { dirty = true; });
      box.querySelector("[data-save-file]").addEventListener("click", () => send({ table: how.table }));
    }
    box.querySelector("[data-no]").addEventListener("click", () => { if (!dirty || confirm(T.leave)) leave(false); });
  }

  // `table` is changed as someone types.
  function grid(box, table, acts, touch) {
    const all = ["column", "layout", "type", "from", "clean", "check", "note"];
    // Every heading that a table may have, so that a check can be added to a table without one.
    const fixed = table.headers.includes("layout"), full = table.rules ? ["column", "clean", "check", "note"] : all.filter((h) => h !== "layout" || fixed);
    table.rows = table.rows.map((r) => full.map((h) => (table.headers.includes(h) ? r[table.headers.indexOf(h)] : "")));
    table.headers = full;
    box.innerHTML = `<div class="wide grid-edit"></div>${acts}`;
    const wide = box.firstElementChild;
    const draw = (at) => {
      // `null` is the word NULL.
      wide.innerHTML = `<table><tr>${full.map((h) => `<th>${h}</th>`).join("")}<th></th></tr>${table.rows.map((r, y) => `<tr>${r.map((c, x) => `<td><input data-at="${y},${x}" value="${esc(c === null ? "NULL" : c)}" aria-label="${full[x]} ${y + 1}" spellcheck="false"></td>`).join("")}
        <td><span class="row" style="flex-wrap:nowrap"><button type="button" data-up="${y}" title="${T.up}" aria-label="${T.up}"${y ? "" : " disabled"}>↑</button><button type="button" data-del="${y}" title="${T.remove}" aria-label="${T.remove}">×</button></span></td></tr>`).join("")}</table>
        <p style="margin-top:8px"><button type="button" data-add>${T.add}</button></p>`;
      if (at) wide.querySelector(`[data-at="${at}"]`)?.focus();
    };
    wide.addEventListener("input", (e) => {
      const [y, x] = e.target.dataset.at.split(",");
      table.rows[y][x] = e.target.value;
    });
    wide.addEventListener("click", (e) => {
      const d = e.target.closest("button")?.dataset;
      if (!d) return;
      touch();
      if ("add" in d) { table.rows.push(full.map(() => "")); draw(`${table.rows.length - 1},0`); }
      if (d.del) { table.rows.splice(+d.del, 1); draw(); }
      if (d.up) { table.rows.splice(d.up - 1, 0, ...table.rows.splice(+d.up, 1)); draw(); }
    });
    draw();
  }

  // The whole file as text. `save(text)` writes it; `done()` puts back what was there.
  function plain(box, file, { text: was, error }, save, done) {
    box.innerHTML = `${error ? `<div class="err" role="alert">${esc(error)}</div>` : ""}<textarea class="file-edit" spellcheck="false" aria-label="${esc(file)}"></textarea>
      <div class="cp-acts"><button type="button" class="main" data-save-file>${T.save}</button><button type="button" data-no>${T.cancel}</button></div><div class="err" role="alert" data-why></div>`;
    const area = box.querySelector("textarea");
    area.value = was;
    window.unsaved = () => area.value !== was;
    box.querySelector("[data-save-file]").addEventListener("click", async () => {
      try {
        await save(area.value);
        window.unsaved = null;
        window.refreshObjects?.();
        done();
      } catch (e) { box.querySelector("[data-why]").textContent = e.message; }
    });
    box.querySelector("[data-no]").addEventListener("click", () => { if (area.value === was || confirm(T.leave)) done(); });
    area.focus();
  }

  window.sourceEditor = { open, plain, request: api };
})();
