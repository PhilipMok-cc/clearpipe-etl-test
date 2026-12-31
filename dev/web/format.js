// The format page: how a file is recognised, its columns and its checks, as the format file says.
(() => {
  "use strict";

  const body = document.getElementById("body");
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.format, F = window.TEXT.file;
  let shown = null;

  function table({ name, headers, rows }, at) {
    // A column that no row fills only takes room.
    const used = headers.map((_, n) => n).filter((n) => rows.some((r) => r[n]?.trim()));
    return `<div data-table="${at}"><h3>${esc(T.columns(name))}</h3><p><button type="button" data-do="table">${F.editColumns}</button></p><div class="wide"><table><tr>${used.map((n) => `<th>${esc(headers[n])}</th>`).join("")}</tr>${rows.map((r) => `<tr>${used.map((n) => `<td>${headers[n] === "note" ? esc(r[n]) : `<code>${esc(r[n])}</code>`}</td>`).join("")}</tr>`).join("")}</table></div></div>`;
  }
  function version(v, of, at) {
    return `<article data-version="${at}">${of > 1 ? `<h2>${v.from ? T.from(v.from) : T.first}</h2>` : ""}
      ${v.error ? `<div class="err" role="alert">${esc(v.error)}</div>` : ""}${v.text ? `<p>${esc(v.text)}</p>` : ""}
      <div data-part="settings"><div class="cp-acts">${v.settings ? `<button type="button" data-do="settings">${F.settings}</button>` : ""}<button type="button" data-do="text">${F.editFile}</button></div>
      ${v.settings ? `<dl>${v.settings.map(([k, x]) => `<dt>${esc(T.settings[k] || k)}</dt><dd><code>${esc(x)}</code></dd>`).join("")}</dl>` : ""}</div>${v.tables ? v.tables.map(table).join("") : ""}
      <p class="dim">${T.file} <code>${esc(v.file)}</code></p></article>`;
  }
  async function load() {
    const id = decodeURIComponent(location.hash.slice(1));
    window.unsaved = null;
    if (!id) return void (body.innerHTML = `<p class="dim">${T.choose}</p>`);
    try {
      const r = await fetch(`/api/format?file=${encodeURIComponent(id)}`), v = reply(await r.json());
      if (!r.ok) throw new Error(v.error);
      shown = v;
      // What to look at in a format that was drafted from a file.
      let notes = null;
      try { notes = JSON.parse(sessionStorage.getItem("clearpipe.remarks")); } catch { /* nothing kept */ }
      const list = notes?.id === id ? `<div class="notes">${esc([F.check, ...notes.list].join("\n"))}</div>` : "";
      const of = v.rules, about = of ? `<p>${esc(of.dataset ? T.forDataset(of.dataset) : of.table ? T.forTable(of.table.name, of.table.connection) : T.forKind)}</p>` : "";
      body.innerHTML = list + about + (v.error ? `<div class="err" role="alert">${esc(v.error)}</div>` : "") + v.versions.map((x, n) => version(x, v.versions.length, n)).join("");
    } catch (e) {
      body.innerHTML = `<div class="err" role="alert">${esc(e instanceof TypeError ? window.TEXT.offline : e.message)}</div>`;
    }
  }
  body.addEventListener("click", (e) => {
    const b = e.target.closest("[data-do]");
    if (!b) return;
    const v = shown.versions[b.closest("[data-version]").dataset.version], how = b.dataset.do;
    const box = how === "table" ? b.closest("[data-table]") : b.closest("[data-part]");
    window.sourceEditor.open(box, "format", v.file, how === "table" ? { table: { ...structuredClone(v.tables[box.dataset.table]), rules: !!shown.rules } } : how, () => {
      if (how !== "table") try { sessionStorage.removeItem("clearpipe.remarks"); } catch { /* nothing kept */ }
      load();
    });
  });
  addEventListener("hashchange", load);
  load();
})();
