// The data dictionary: each table, file and dataset with where its columns come from, and for a
// source where its columns end up.
(() => {
  "use strict";

  const body = document.getElementById("body");
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.dictionary, { icon } = window.ICONS;
  let D = null, words = "", files = new Map();

  const idOf = (a) => [a.kind, a.connection || "", a.name].join(":");
  const link = (a, column) => `<a href="#${encodeURIComponent(idOf(a))}">${esc(a.name)}</a>${column ? `: ${column}` : ""}`;
  const pipe = (p) => {
    const file = files.get(p.pipeline), text = `${esc(p.pipeline)}${p.node ? ` <span class="dim">${esc(p.node)}</span>` : ""}`;
    return file ? `<a href="/?file=${encodeURIComponent(file)}">${text}</a>` : text;
  };
  /** One line for each table or file, with its columns. */
  function grouped(all) {
    const by = new Map();
    for (const o of all) {
      const k = idOf(o.asset);
      if (!by.has(k)) by.set(k, [o.asset, []]);
      by.get(k)[1].push(`<code>${esc(ours(o.column))}</code>`);
    }
    return [...by.values()].map(([a, columns]) => link(a, columns.join(", "))).join("<br>");
  }

  const groups = () => [
    [T.outputs, D.outputs.filter((o) => o.asset.kind !== "dataset")], [T.datasets, D.outputs.filter((o) => o.asset.kind === "dataset")], [T.sources, D.inputs],
  ];
  function list(now) {
    const find = words.toLowerCase(), has = (s) => s.toLowerCase().includes(find);
    const html = groups().map(([title, all]) => {
      const shown = all.map((o) => [o, find ? o.columns.filter((c) => has(c.name) || has(c.note)) : []]).filter(([o, c]) => !find || has(o.asset.name) || c.length);
      return shown.length ? `<h3>${title} <span class="dim">${shown.length}</span></h3>${shown.map(([o, c]) =>
        `<a class="pick" href="#${encodeURIComponent(idOf(o.asset))}"${idOf(o.asset) === now ? ' aria-current="true"' : ""} title="${esc(o.asset.name)}">${esc(o.asset.name)}${c.length ? `<small>${c.slice(0, 4).map((x) => esc(x.name)).join(", ")}${c.length > 4 ? ` +${c.length - 4}` : ""}</small>` : ""}</a>`).join("")}` : "";
    }).join("");
    return html || `<p class="dim">${T.nothingFound}</p>`;
  }

  function detail(o, source) {
    const a = o.asset, find = words.toLowerCase();
    // For a source: what is made from each of its columns.
    const used = (name) => grouped(D.outputs.filter((x) => x.asset.kind !== "dataset").flatMap((x) =>
      x.columns.filter((c) => c.from.some((f) => idOf(f.asset) === idOf(a) && f.column.toLowerCase() === name.toLowerCase())).map((c) => ({ asset: x.asset, column: c.name }))));
    const from = (c) => [grouped(c.from), ...c.unclear.map((u) => `<span class="slow">${T.unclear} ${esc(message(u))}</span>`)].filter(Boolean).join("<br>") || `<span class="dim">${T.made}</span>`;
    const personal = (c) => (c.personal ? `<em class="st ${c.personal === "yes" ? "warn" : "ok"}">${T.personal[c.personal]}</em>` : "");
    const rows = o.columns.map((c) => {
      const hit = find && `${c.name} ${c.note}`.toLowerCase().includes(find);
      return `<tr${hit ? ' class="hit"' : ""}><td><code>${esc(ours(c.name))}</code></td><td class="dim">${esc(c.type)}</td><td>${esc(ours(c.note))}</td><td>${source ? used(c.name) || `<span class="dim">${T.notUsed}</span>` : from(c)}</td>${source ? "" : `<td>${c.how.map((h) => `<div title="${esc(`${h.at.pipeline} (${h.at.node})`)}"><code>${esc(h.text)}</code></div>`).join("")}</td>`}<td>${personal(c)}</td></tr>`;
    });
    return `<h2>${esc(a.name)}</h2><p class="dim">${esc(T.kind[a.kind])}${a.connection ? `, ${T.connection} ${esc(a.connection)}` : ""}${a.kind === "dataset" ? ` · <a href="/dataset#${encodeURIComponent(a.name)}">${T.openDataset}</a>` : ""}</p>
      <dl>${source ? "" : `<dt>${T.writtenBy}</dt><dd>${o.writers.map(pipe).join(", ") || "–"}</dd>`}<dt>${T.readBy}</dt><dd>${o.readers.map(pipe).join(", ") || "–"}</dd></dl>
      ${o.open.map((u) => `<p class="slow">${T.unclear} ${esc(message(u))}</p>`).join("")}
      ${rows.length ? `<div class="wide" style="margin-top:14px"><table><tr><th>${T.column}</th><th>${T.type}</th><th>${T.note}</th><th>${source ? T.usedIn : T.from}</th>${source ? "" : `<th>${T.how}</th>`}<th>${T.pii}</th></tr>${rows.join("")}</table></div>` : `<p class="dim">${T.noColumns}</p>`}`;
  }

  function show() {
    const all = [...D.outputs, ...D.inputs];
    if (!all.length) return void (body.innerHTML = `<p class="dim">${T.empty}</p>`);
    let id = location.hash.slice(1);
    try { id = decodeURIComponent(id); } catch { /* as it is */ }
    const o = all.find((x) => idOf(x.asset) === id) || groups().flatMap((g) => g[1])[0], now = idOf(o.asset);
    const picks = body.querySelector(".picks"), at = picks.scrollTop;
    picks.innerHTML = list(now);
    picks.scrollTop = at;
    body.querySelector(".what").innerHTML = `${id && id !== now ? `<p class="slow">${T.gone}</p>` : ""}${detail(o, D.inputs.includes(o))}`;
  }

  async function load() {
    body.innerHTML = `<p class="dim" role="status">${T.loading}</p>`;
    try {
      const get = async (path) => {
        const r = await fetch(path), v = reply(await r.json());
        if (!r.ok) throw new Error(v.error);
        return v;
      };
      const [d, o] = await Promise.all([get("/api/dictionary"), get("/api/objects")]);
      D = d;
      files = new Map(o.items.filter((x) => x.kind === "pipeline").map((x) => [x.name, x.id]));
    } catch (e) {
      body.innerHTML = `<div class="err" role="alert">${esc(e instanceof TypeError ? window.TEXT.offline : e.message)}</div>`;
      return;
    }
    body.classList.add("dict");
    body.innerHTML = `<aside><label class="find">${icon("search", 15)}<input type="search" placeholder="${esc(T.find)}" aria-label="${esc(T.find)}" autocomplete="off" spellcheck="false"></label><nav class="picks" aria-label="${esc(T.items)}"></nav></aside>
      <div><div class="what"></div>${D.unclear.length ? `<h3>${T.cannotTell}</h3><div class="wide"><table>${D.unclear.map((u) => `<tr><td>${pipe(u.at)}</td><td>${esc(u.why)}</td></tr>`).join("")}</table></div>` : ""}</div>`;
    body.querySelector("input").addEventListener("input", (e) => { words = e.target.value.trim(); show(); });
    show();
  }
  addEventListener("hashchange", () => { if (D) { show(); body.scrollTop = 0; } });
  load();
})();
