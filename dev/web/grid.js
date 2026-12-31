// Settings of a TOML file with one column for each environment, for the pages of the project and
// of a connection. The page says which rows there are; what is typed is kept here until saved.
(() => {
  "use strict";

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.grid, F = window.TEXT.file, P = window.TEXT.params, { request } = window.sourceEditor;
  const at = (doc, path) => path.reduce((o, k) => (o && typeof o === "object" ? o[k] : undefined), doc);
  const same = (a, b) => JSON.stringify(a ?? null) === JSON.stringify(b ?? null);
  // What is shown of a value, and the value of what is typed; `undefined` is not written.
  const show = (kind, v) => (v === undefined || v === null ? "" : kind === "list" ? (v.length ? v.join(", ") : "-") : kind === "pairs" ? Object.entries(v).map(([k, x]) => `${k} = ${x}`).join("\n") : String(v));
  function value(kind, text) {
    const s = text.trim();
    if (!s) return undefined;
    if (kind === "number") return /^-?\d+$/.test(s) ? Number(s) : s;
    if (kind === "bool") return s === "true";
    if (kind === "list") return s === "-" ? [] : s.split(/[,\s]+/).filter(Boolean);
    if (kind === "pairs") return Object.fromEntries(s.split("\n").map((l) => l.trim()).filter(Boolean).map((l) => { const i = l.indexOf("="); return i < 0 ? [l, ""] : [l.slice(0, i).trim(), l.slice(i + 1).trim()]; }));
    return s;
  }

  /** `page(G)` gives the HTML; `G.cell` makes an input. */
  window.configGrid = (box, file, page) => {
    const G = { D: null, say: "", told: "", changes: new Map(), more: [] };
    // An environment added here is written with its first setting.
    G.envs = () => [...G.D.envs, ...G.more.filter((e) => !G.D.envs.includes(e))];
    G.addEnv = () => `<div class="cp-acts"><form data-new-env><input name="name" placeholder="${P.newEnv}" aria-label="${P.newEnv}" autocomplete="off" spellcheck="false"><button>${P.addEnv}</button></form></div>`;
    G.get = (...path) => { const k = JSON.stringify(path); return G.changes.has(k) ? G.changes.get(k) : at(G.D.doc, path); };
    G.set = (path, v) => {
      const k = JSON.stringify(path);
      if (same(at(G.D.doc, path), v)) G.changes.delete(k);
      else G.changes.set(k, v);
      G.told = G.say = "";
    };
    G.dirty = () => G.changes.size > 0;
    G.cell = (path, f, hint = "", label = "") => {
      const k = esc(JSON.stringify(path)), v = show(f.kind, G.get(...path)), name = ` data-path="${k}" data-kind="${f.kind || "text"}" aria-label="${esc(label || f.label)}"`;
      const options = f.kind === "bool" ? [["true", T.yes], ["false", T.no]] : f.options;
      if (options) {
        const all = v && !options.some(([x]) => x === v) ? [...options, [v, v]] : options;
        return `<select${name}><option value="">${esc(hint || T.notSet)}</option>${all.map(([x, l]) => `<option value="${esc(x)}"${x === v ? " selected" : ""}>${esc(l)}</option>`).join("")}</select>`;
      }
      if (f.kind === "pairs") return `<textarea rows="2"${name} placeholder="${esc(hint)}" spellcheck="false">${esc(v)}</textarea>`;
      return `<input${name} value="${esc(v)}" placeholder="${esc(hint)}" autocomplete="off" spellcheck="false">`;
    };
    G.buttons = () => `<div class="cp-acts cal-save"><button type="button" class="main" data-do="save"${G.dirty() ? "" : " disabled"}>${F.save}</button><button type="button" data-do="undo"${G.dirty() ? "" : " disabled"}>${T.undo}</button><button type="button" data-do="text">${F.editFile}</button><span class="dim" role="status">${esc(G.told)}</span></div>
      <div class="err" role="alert">${esc(G.say)}</div>`;
    G.draw = () => {
      const y = box.scrollTop, was = document.activeElement, k = was?.dataset?.path, from = was?.selectionStart, to = was?.selectionEnd;
      box.innerHTML = page(G);
      box.scrollTop = y;
      const now = k && [...box.querySelectorAll("[data-path]")].find((x) => x.dataset.path === k);
      now?.focus();
      // Somebody may be typing there already; without this the next letter would go to the front.
      if (typeof from === "number") now?.setSelectionRange?.(from, to);
    };
    G.text = () => window.sourceEditor.plain(box, file, G.D, (text) => request("/api/config", { file, was: G.D.text, text }), G.load);
    G.load = async () => {
      window.unsaved = G.dirty;
      G.changes.clear();
      G.say = G.told = "";
      try {
        G.D = await request(`/api/config?file=${file}`);
        if (!G.D.doc) return G.text();
        G.start?.();
        G.draw();
      } catch (e) { box.innerHTML = `<div class="err" role="alert">${esc(e.message)}</div>`; }
    };
    async function save() {
      try {
        // What is taken out goes first, so that a heading is not taken out with something new in it.
        const set = [...G.changes].map(([k, v]) => ({ path: JSON.parse(k), value: v ?? null })).sort((a, b) => (b.value === null) - (a.value === null));
        G.D = await request("/api/config", { file, was: G.D.text, set });
        G.changes.clear();
        G.told = T.saved;
        G.say = "";
        window.refreshObjects?.();
        G.saved?.();
      } catch (e) { G.say = e.message; G.told = ""; }
      G.draw();
    }
    box.addEventListener("submit", (e) => {
      if (!e.target.matches("[data-new-env]")) return;
      e.preventDefault();
      const name = e.target.elements.name.value.trim();
      if (!name) return;
      const ok = /^[A-Za-z0-9_]+$/.test(name), there = G.envs().includes(name);
      G.say = ok && !there ? "" : there ? P.there(name) : P.badName(name);
      if (!G.say) G.more.push(name);
      G.draw();
    });
    const type = (e) => {
      const d = e.target.dataset;
      if (!d.path) return;
      G.set(JSON.parse(d.path), value(d.kind, e.target.value));
      box.querySelectorAll("[data-do=save], [data-do=undo]").forEach((b) => { b.disabled = !G.dirty(); });
    };
    box.addEventListener("input", type);
    // Other columns may show it. Later, so that the click which ended the typing reaches its button.
    box.addEventListener("change", (e) => { if (e.target.dataset.path) setTimeout(G.draw, 150); });
    box.addEventListener("click", (e) => {
      const d = e.target.closest("button")?.dataset;
      if (d?.do === "save") save();
      if (d?.do === "undo") { G.changes.clear(); G.say = ""; G.start?.(); G.draw(); }
      if (d?.do === "text" && (!G.dirty() || confirm(F.leave))) G.text();
    });
    return G;
  };
  window.configGrid.show = show;
})();
