// What every page has around it: Build or Monitor, the list of everything in the project, the open
// tabs, and what the open item is connected to. The pages stay separate addresses.
(() => {
  "use strict";

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.shell, { icon } = window.ICONS;
  const BUILD = ["pipeline", "subflow", "format", "dataset", "schedule", "service", "params", "calendar", "connection"];
  const MONITOR = ["schedule", "service"];
  const PAGE = { "/monitor": "overview", "/checks": "checks", "/dictionary": "dictionary", "/format": "format", "/dataset": "dataset", "/schedule": "schedule", "/service": "service", "/params": "params", "/calendar": "calendar", "/connection": "connection", "/project": "project", "/history": "history", "/release": "history", "/users": "project" };

  // ---- kept by the browser ----
  const read = (store, key, none) => {
    try { return JSON.parse(store.getItem(`clearpipe.${key}`)) ?? none; } catch { return none; }
  };
  const keep = (store, key, value) => {
    try { store.setItem(`clearpipe.${key}`, JSON.stringify(value)); } catch { /* full or forbidden: only lost at the next page */ }
  };
  const tabs = read(sessionStorage, "tabs", { build: [], monitor: [] });
  // Two pages of an earlier version now belong to others.
  tabs.build = tabs.build.filter((k) => k !== "release:" && k !== "users:");
  const folded = new Set(read(localStorage, "folded", []));
  // A small window has no room for the list, whatever was chosen in a large one.
  const small = matchMedia("(max-width: 900px)"), wish = () => small.matches || read(localStorage, "narrow", false);
  let narrow = wish();
  const setNarrow = (on) => { narrow = on; if (!small.matches) keep(localStorage, "narrow", on); };
  small.addEventListener("change", () => { narrow = wish(); draw(); dispatchEvent(new Event("resize")); });
  let P = read(sessionStorage, "objects", { items: [], links: [], env: "" });
  let words = "", problem = "", allRelated = "", fresh = false;

  // ---- addresses ----
  const family = (kind) => (kind === "subflow" ? "pipeline" : kind);
  const keyOf = (kind, id) => `${family(kind)}:${id}`;
  const itemOf = (key) => P.items.find((x) => keyOf(x.kind, x.id) === key);
  function href(mode, key) {
    const at = key.indexOf(":"), kind = key.slice(0, at), id = key.slice(at + 1);
    if (kind === "overview") return "/monitor";
    if (kind === "checks") return "/checks";
    // Somebody who may not look has only their own password there.
    if (key === "project:" && !may("look")) return "/users";
    if (["dictionary", "project", "history"].includes(kind)) return `/${kind}`;
    if (kind === "schedules") return `/schedule${mode === "build" ? "?m=build" : ""}`;
    if (kind === "pipeline") return `/?file=${encodeURIComponent(id)}`;
    return `/${kind}${mode === "build" && MONITOR.includes(kind) ? "?m=build" : ""}#${encodeURIComponent(id)}`;
  }
  /** What this page shows now; `key` is empty when it shows nothing in particular. */
  function here() {
    const q = new URLSearchParams(location.search), kind = PAGE[location.pathname];
    if (!kind) return { mode: "build", key: q.get("file") ? `pipeline:${q.get("file")}` : "" };
    if (["overview", "checks"].includes(kind)) return { mode: "monitor", key: `${kind}:` };
    // Somebody with only Monitor stays there for their own password.
    if (kind === "project" && !may("look")) return { mode: "monitor", key: "project:" };
    if (["dictionary", "project", "history"].includes(kind)) return { mode: "build", key: `${kind}:` };
    const mode = MONITOR.includes(kind) && q.get("m") !== "build" ? "monitor" : "build";
    let id = location.hash.slice(1);
    try { id = decodeURIComponent(id); } catch { /* as it is */ }
    if (!id) return { mode, key: kind === "schedule" ? "schedules:" : "" };
    return { mode, key: `${kind}:${id}` };
  }
  const nameOf = (key) => (key === "overview:" ? T.overview : key === "checks:" ? T.checks : key === "schedules:" ? T.schedules : key === "dictionary:" ? T.dictionary : key === "project:" ? (manages() ? T.projectAll : may("look") ? T.project : window.TEXT.users.ownPassword) : key === "history:" ? T.historyAll : itemOf(key)?.name || key.slice(key.indexOf(":") + 1).split("/").pop().replace(/\.(pipe|format)\.md$/, ""));
  const iconOf = (key) => (key === "overview:" ? "home" : key === "checks:" ? "checks" : key === "schedules:" ? "schedule" : key === "dictionary:" ? "dictionary" : key === "project:" ? "project" : key === "history:" ? "history" : itemOf(key)?.kind || key.slice(0, key.indexOf(":")));

  // ---- the frame ----
  const side = document.createElement("div"), head = document.createElement("div");
  side.className = "cp cp-side";
  head.className = "cp cp-head";
  head.innerHTML = `<div class="cp-tabs" role="navigation" aria-label="${esc(T.openTabs)}"></div><div class="cp-bar"><div class="cp-about"></div><div class="cp-tools"></div></div>`;
  side.innerHTML = `<div class="cp-top"><b>ClearPipe</b><button type="button" data-cp="narrow"></button></div>
    <div class="cp-modes" role="navigation" aria-label="${esc(T.parts)}"></div>
    <label class="cp-find">${icon("search", 15)}<input type="search" placeholder="${esc(T.find)}" aria-label="${esc(T.find)}" autocomplete="off" spellcheck="false"></label>
    <nav class="cp-list" aria-label="${esc(T.items)}"></nav><div class="cp-foot"><div class="cp-env"></div><select class="cp-lang" aria-label="${esc(tx`Language`)}">${LANGUAGE.all.map(([l, name]) => `<option value="${l}"${l === LANGUAGE.id ? " selected" : ""}>${name}</option>`).join("")}</select></div>`;
  side.querySelector(".cp-lang").addEventListener("change", (e) => {
    if (window.unsaved?.() && !confirm(T.leave)) { e.target.value = LANGUAGE.id; return; }
    LANGUAGE.set(e.target.value);
  });
  // Whose sign-in this is, and what it allows. Without accounts nobody signs in and all is allowed.
  // The server decides; here only what would be refused is left out.
  let me = read(sessionStorage, "me", {});
  const may = (what) => !me.name || !!me[what];
  // Without accounts, everybody may make the first one.
  const manages = () => may("admin");
  function rights() {
    document.body.classList.toggle("no-look", !may("look"));
    document.body.classList.toggle("no-operate", !may("operate"));
    document.body.classList.toggle("no-build", !may("build"));
    document.body.classList.toggle("no-admin", !may("admin"));
    lookOnly();
    // An operator has only Monitor: the design can hold rows of real data in its tests.
    if (!may("look") && (here().mode === "build" || ["checks:", "project:"].includes(here().key)) && location.pathname !== "/users") location.replace("/monitor");
  }
  // On the pages of the design, somebody who may only look gets no fields and no buttons that change.
  const EDITED = "#inspectorContent, #side, #body", LOOKS = "#inspBackOverview, #inspPeekBtn, #inspJumpMdBtn, #inspOpenSub, #inspOpenMapper, #inspOpenFsm, [data-pick-stage], [data-tab], [data-sel], [data-year], [data-node], .badge-clickable, .cp-new";
  function lookOnly() {
    const { mode, key } = here(), kind = key.slice(0, key.indexOf(":"));
    if (may("build") && !P.locked || mode !== "build" || !BUILD.includes(kind) || kind === "dataset") return;
    for (const e of document.querySelectorAll(".cp-edit:not(.cp-off)")) e.classList.add("cp-off");
    for (const root of document.querySelectorAll(EDITED)) {
      for (const e of root.querySelectorAll("input:not([type=search]), select, textarea")) e.disabled = true;
      for (const e of root.querySelectorAll("button")) {
        // A day or a choice still shows how it is set.
        if (e.hasAttribute("aria-pressed") && !e.matches("[data-map], [data-year]")) e.disabled = true;
        else if (!e.matches(LOOKS)) e.classList.add("cp-off");
      }
    }
  }
  new MutationObserver(lookOnly).observe(document.body, { childList: true, subtree: true });
  fetch("/api/me").then(async (r) => {
    // The sign-in has ended while the page was open.
    if (r.status === 401) return location.reload();
    me = await r.json();
    keep(sessionStorage, "me", me);
    rights();
    follow();
    if (me.quit) offerToQuit();
    const at = document.createElement("div");
    at.className = "cp-me";
    if (!me.name) {
      at.innerHTML = `<a href="/users">${esc(window.TEXT.users.firstMake)}</a>`;
      side.querySelector(".cp-foot").prepend(at);
      return;
    }
    at.innerHTML = `<a href="/users" title="${esc(T.signedInAs(me.name))}">${esc(me.name)}</a><button type="button" data-cp="out">${esc(T.signOut)}</button>`;
    side.querySelector(".cp-foot").prepend(at);
    at.querySelector("button").addEventListener("click", async () => {
      if (window.unsaved?.() && !confirm(T.leave)) return;
      const r = await fetch("/api/logout", { method: "POST" }).catch(() => null);
      if (!r?.ok) return alert(window.TEXT.offline);
      window.unsaved = null;
      // What was open here is not for the next person.
      try { sessionStorage.clear(); } catch { /* nothing was kept */ }
      location.href = "/login";
    });
  }).catch(() => { /* the list says that ClearPipe cannot be reached */ });
  // Started from the desktop, there may be no window in which it can be stopped.
  function offerToQuit() {
    const at = document.createElement("div");
    at.className = "cp-me";
    at.innerHTML = `<span></span><button type="button">${esc(T.quit)}</button>`;
    side.querySelector(".cp-foot").append(at);
    at.querySelector("button").addEventListener("click", async () => {
      if (window.unsaved?.() && !confirm(T.leave)) return;
      if (!confirm(T.quitAsk)) return;
      const r = await fetch("/api/quit", { method: "POST" }).catch(() => null);
      if (!r?.ok) return alert((await r?.json().catch(() => null))?.error ?? window.TEXT.offline);
      window.unsaved = null;
      const end = document.createElement("div");
      end.className = "cp-end";
      end.setAttribute("role", "status");
      end.innerHTML = `<b>${esc(T.quitDone)}</b><span>${esc(T.quitAgain)}</span>`;
      document.body.append(end);
    });
  }
  document.body.prepend(side, head);
  // The page's own controls go into the bar; the rest of its old header is not needed.
  document.querySelectorAll("[data-keep]").forEach((x) => head.querySelector(".cp-tools").append(x));
  document.querySelector("body > header")?.classList.add("cp-gone");
  document.body.classList.add("cp-in");
  new ResizeObserver(() => document.body.style.setProperty("--cp-head", `${head.offsetHeight}px`)).observe(head);

  function draw() {
    const { mode, key } = here(), kinds = mode === "build" ? BUILD : MONITOR;
    document.body.classList.toggle("cp-narrow", narrow);
    const gone = isGone(key);
    if (gone) { tabs[mode] = tabs[mode].filter((k) => k !== key); keep(sessionStorage, "tabs", tabs); }
    sayGone(gone && key);
    if (key && !gone && !tabs[mode].includes(key)) { tabs[mode].push(key); keep(sessionStorage, "tabs", tabs); }
    document.title = `${key ? nameOf(key) : T[mode]} – ClearPipe`;

    const fold = side.querySelector("[data-cp=narrow]");
    fold.innerHTML = icon(narrow ? "right" : "left");
    fold.title = narrow ? T.unfoldList : T.foldList;
    fold.setAttribute("aria-label", fold.title);
    side.querySelector(".cp-modes").innerHTML = ["build", "monitor"].map((m) =>
      `<a href="${esc(m === mode ? location.href : start(m))}" title="${T[m]}"${m === mode ? ' aria-current="true"' : ""}>${icon(m, 16)}<span>${T[m]}</span></a>`).join("");
    side.querySelector(".cp-env").innerHTML = P.env ? `<span>${T.environment}</span> <b>${esc(P.env)}</b>${P.installed ? ` <a href="/release" title="${esc(P.changed ? T.changedSince(P.installed) : T.fromPackage(P.installed))}">${esc(P.changed ? T.changedSince(P.installed) : P.installed)}</a>` : ""}${P.locked ? ` <small>${T.deployOnly}</small>` : ""}` : "";

    const find = words.toLowerCase();
    const fits = (x) => !find || `${x.name} ${x.title}`.toLowerCase().includes(find);
    const row = (k, item) => `<a class="cp-it${item?.error ? " bad" : ""}" href="${esc(href(mode, k))}" title="${esc([nameOf(k), item?.title, item?.error].filter(Boolean).join("\n"))}"${k === key ? ' aria-current="page"' : ""}><span>${esc(nameOf(k))}</span>${item?.error ? `<i>${T.broken}</i>` : ""}</a>`;
    let html = problem ? `<p class="cp-err" role="alert">${esc(problem)}</p>` : "";
    if (mode === "monitor") html += `<a class="cp-gh" href="/monitor" title="${T.overview}"${key === "overview:" ? ' aria-current="page"' : ""}>${icon("home")}<span>${T.overview}</span></a>${may("look") ? `<a class="cp-gh" href="/checks" title="${T.checks}"${key === "checks:" ? ' aria-current="page"' : ""}>${icon("checks")}<span>${T.checks}</span></a>` : ""}`;
    for (const kind of kinds) {
      const of = P.items.filter((x) => x.kind === kind), shown = of.filter(fits);
      if (find && !shown.length) continue;
      const open = !!find || !folded.has(kind);
      const fresh = kind === "schedule" ? T.newSchedule : M[kind].title;
      const plus = find || mode !== "build" || P.locked || !may("build") ? "" : kind === "schedule" ? `<a class="cp-new" href="/schedule?m=build&new=1" title="${esc(fresh)}" aria-label="${esc(fresh)}">+</a>` : `<button type="button" class="cp-new" data-new="${kind}" title="${esc(fresh)}" aria-label="${esc(fresh)}">+</button>`;
      html += `<div class="cp-kind"><button type="button" class="cp-gh" data-cp="fold" data-kind="${kind}" aria-expanded="${open}" title="${of.length ? T.kinds[kind] : T.none[kind]}">${icon(kind)}<span>${T.kinds[kind]}</span><em>${find ? `${shown.length} / ${of.length}` : of.length}</em></button>${plus}</div>`;
      if (open) html += shown.map((x) => row(keyOf(x.kind, x.id), x)).join("");
    }
    const page = (k) => `<a class="cp-gh" href="${href(mode, k)}" title="${esc(nameOf(k))}"${key === k ? ' aria-current="page"' : ""}>${icon(iconOf(k))}<span>${esc(nameOf(k))}</span></a>`;
    if (mode === "build" && !find) html += ["dictionary:", "project:", "history:"].map(page).join("");
    const list = side.querySelector(".cp-list"), at = list.scrollTop, focus = document.activeElement?.closest?.(".cp-gh")?.dataset.kind;
    list.innerHTML = html;
    list.scrollTop = at;
    if (focus) list.querySelector(`[data-kind="${focus}"]`)?.focus();

    head.querySelector(".cp-tabs").innerHTML = tabs[mode].map((k) =>
      `<span class="cp-tab"${k === key ? ' aria-current="page"' : ""}><a href="${esc(href(mode, k))}">${icon(iconOf(k), 15)}<span>${esc(nameOf(k))}</span></a><button type="button" data-cp="close" data-key="${esc(k)}" aria-label="${esc(T.close(nameOf(k)))}">${icon("x", 13)}</button></span>`).join("");
    const tab = head.querySelector(".cp-tab[aria-current]"), bar = tab?.parentElement;
    if (tab && (tab.offsetLeft < bar.scrollLeft || tab.offsetLeft + tab.offsetWidth > bar.scrollLeft + bar.clientWidth)) bar.scrollLeft = tab.offsetLeft - 40;
    head.querySelector(".cp-about").innerHTML = about(mode, key);
  }

  /** An address of something that is not in the project, once the list has just been read. */
  const isGone = (key) => fresh && ["pipeline", "schedule", "service", "format", "calendar", "params"].includes(key.slice(0, key.indexOf(":"))) && !itemOf(key);
  function sayGone(key) {
    document.querySelector(".cp-missing")?.remove();
    document.body.classList.toggle("cp-lost", !!key);
    if (!key) return;
    const box = document.createElement("div"), kind = key.slice(0, key.indexOf(":"));
    box.className = "cp-missing";
    box.setAttribute("role", "alert");
    box.innerHTML = `<b>${esc(T.notThere(T.kind[kind], nameOf(key)))}</b><span>${esc(T.notThereWhy)}</span>${may("look") ? `<a href="/history#gone=1">${esc(T.seeDeleted)}</a>` : ""}`;
    document.body.append(box);
  }

  /** Two pages under one name in the list. */
  function parts(key) {
    const all = key === "history:" ? [["/history", T.history], ["/release", T.release]]
      : key === "project:" ? [...(may("look") ? [["/project", T.project]] : []), ["/users", manages() ? T.users : window.TEXT.users.ownPassword]] : [];
    return all.length < 2 ? "" : `<nav class="cp-parts" aria-label="${esc(nameOf(key))}">${all.map(([to, name]) => `<a href="${to}"${to === location.pathname ? ' aria-current="page"' : ""}>${esc(name)}</a>`).join("")}</nav>`;
  }
  function about(mode, key) {
    if (!key) return "";
    const item = itemOf(key), kind = key.slice(0, key.indexOf(":"));
    let html = `<b class="cp-name">${icon(iconOf(key), 20)}${esc(nameOf(key))}</b>${item?.title && item.title !== nameOf(key) ? `<span class="cp-title">${esc(item.title)}</span>` : ""}`;
    html += parts(key);
    if (mode === "build" && item && !P.locked && !may("build")) html += `<span class="cp-fixed">${esc(T.onlyLook)}</span>`;
    if (mode === "build" && item && P.locked) html += `<a class="cp-fixed" href="/release">${esc(T.locked)}</a>`;
    if (mode === "build" && item && !P.locked && may("build")) html += `<span class="cp-more"><button type="button" data-more aria-haspopup="menu" aria-expanded="false" title="${T.more}" aria-label="${T.more}">···</button></span>`;
    // One line; the rest comes on a click.
    const few = (keys) => (allRelated === key || keys.length <= 3 ? keys : keys.slice(0, 2));
    const chips = (label, keys) => (keys.length ? `<span class="cp-rel"><small>${label}</small>${few(keys).map((k) => `<a href="${esc(href("build", k))}" title="${esc(nameOf(k))}">${icon(iconOf(k), 14)}<span>${esc(nameOf(k))}</span></a>`).join("")}${few(keys).length < keys.length ? `<button type="button" data-cp="related" title="${esc(keys.slice(2).map(nameOf).join("\n"))}" aria-label="${esc(T.showAll(keys.length - 2))}">+${keys.length - 2}</button>` : ""}</span>` : "");
    html += chips(T.uses, P.links.filter(([a]) => a === key).map((l) => l[1])) + chips(T.usedBy, P.links.filter(([, b]) => b === key).map((l) => l[0]));
    if (MONITOR.includes(kind)) {
      const other = mode === "build" ? "monitor" : "build";
      html += `<a class="cp-go" href="${esc(href(other, key))}">${icon(other, 15)}${mode === "build" ? T.seeInMonitor : T.openInBuild}</a>`;
    }
    return html;
  }
  /** Where a part begins: the tab used last there. */
  function start(mode) {
    const last = read(sessionStorage, "last", {})[mode];
    if (last && tabs[mode].includes(last)) return href(mode, last);
    return mode === "build" ? "/" : "/monitor";
  }

  // ---- following the page ----
  function follow() {
    const { mode, key } = here();
    if (key) keep(sessionStorage, "last", { ...read(sessionStorage, "last", {}), [mode]: key });
    draw();
  }
  const replace = history.replaceState;
  history.replaceState = function (...x) {
    const before = location.href;
    replace.apply(this, x);
    if (location.href !== before) follow();
  };
  // Something new may have been made: it is looked for again before it is called missing.
  addEventListener("hashchange", () => { fresh = false; follow(); load(); });
  // The browser may show a page again as it was left, with old tabs.
  addEventListener("pageshow", (e) => { if (e.persisted) location.reload(); });
  // A page says here that something typed has not been saved.
  addEventListener("beforeunload", (e) => { if (window.unsaved?.()) e.preventDefault(); });

  document.addEventListener("click", (e) => {
    const t = e.target.closest("[data-cp]");
    if (!t) return;
    const d = t.dataset;
    if (d.cp === "related") { allRelated = here().key; return draw(); }
    if (d.cp === "narrow") { setNarrow(!narrow); draw(); dispatchEvent(new Event("resize")); }
    if (d.cp === "fold") {
      if (narrow) { setNarrow(false); folded.delete(d.kind); dispatchEvent(new Event("resize")); }
      else if (!folded.delete(d.kind)) folded.add(d.kind);
      keep(localStorage, "folded", [...folded]);
      draw();
    }
    if (d.cp === "close") {
      const { mode, key } = here(), at = tabs[mode].indexOf(d.key);
      const next = tabs[mode][at + 1] || tabs[mode][at - 1];
      if (d.key === key && !next) return; // the last one: there is nothing else to show
      if (d.key === key && window.unsaved?.() && !confirm(T.leave)) return;
      tabs[mode].splice(at, 1);
      keep(sessionStorage, "tabs", tabs);
      if (d.key === key) { window.unsaved = null; location.href = href(mode, next); } else draw();
    }
  });
  side.querySelector("input").addEventListener("input", (e) => { words = e.target.value.trim(); draw(); });

  async function load() {
    try {
      const r = await fetch("/api/objects"), v = reply(await r.json());
      if (!r.ok) throw new Error(v.error);
      problem = "";
      fresh = true;
      if (JSON.stringify(v) === JSON.stringify(P)) return draw();
      P = v;
      keep(sessionStorage, "objects", v);
    } catch (e) {
      problem = e instanceof TypeError ? window.TEXT.offline : e.message;
    }
    draw();
  }

  // ---- something new ----
  const M = window.TEXT.make;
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
  function make(kind) {
    const t = M[kind], of = (...kinds) => P.items.filter((x) => kinds.includes(x.kind));
    const field = (name, label, hint, input) => `<label data-for="${name}">${esc(label)}${input || `<input name="${name}" autocomplete="off" spellcheck="false">`}${hint ? `<small>${esc(hint)}</small>` : ""}</label>`;
    const choose = (name, all) => `<select name="${name}">${all.map(([v, l]) => `<option value="${esc(v)}">${esc(l)}</option>`).join("")}</select>`;
    const files = (list) => list.map((x) => [x.id, x.name]);
    const parts = [field("name", M.name, t.nameHint)];
    if (!["dataset", "params", "calendar", "connection"].includes(kind)) parts.push(field("title", M.about, M.aboutHint));
    if (kind === "format") parts.push(field("format", M.fileKind, "", choose("format", [["csv", "CSV"], ["fixed", M.fixed]])), field("sample", M.sample, M.sampleHint));
    if (kind === "service") parts.push(field("from", M.startedBy, "", choose("from", [["api", M.byCall], ["file", M.byFile], ["kafka", M.byMessage]])), field("pipe", M.runs, "", choose("pipe", [])));
    if (kind === "calendar") parts.push(field("from", M.startWith, "", choose("from", [["days", M.withHolidays], ["daily", M.everyDay], ...of("calendar").map((x) => [`copy:${x.id}`, M.copyOf(x.name)])])));
    if (kind === "connection") parts.push(field("from", M.connectsTo, "", choose("from", Object.entries(window.TEXT.connection.types))));
    if (kind === "dataset") parts.push(field("pipe", M.writer, "", choose("pipe", files(of("pipeline")))), field("input", M.rows, M.rowsHint, choose("input", [["", M.later]])));
    const d = document.createElement("dialog");
    d.className = "cp-ask";
    d.innerHTML = `<form novalidate><h2>${esc(t.title)}</h2><p>${esc(t.what)}</p>${parts.join("")}<div class="err" role="alert"></div><div class="acts"><button type="button" data-no>${esc(M.cancel)}</button><button type="submit">${esc(M.create)}</button></div></form>`;
    document.body.append(d);
    const form = d.querySelector("form"), err = d.querySelector(".err"), el = (n) => form.elements[n];
    const fill = (n, all) => { el(n).innerHTML = all.map(([v, l]) => `<option value="${esc(v)}">${esc(l)}</option>`).join(""); };
    const tell = (e) => { err.textContent = e; };
    if (kind === "service") {
      const flows = () => {
        const all = files(of(el("from").value === "file" ? "pipeline" : "subflow"));
        fill("pipe", all);
        tell(all.length ? "" : el("from").value === "file" ? M.noPipeline : M.noSubflow);
      };
      el("from").addEventListener("change", flows);
      flows();
    }
    if (kind === "dataset") {
      const rows = async () => {
        const file = el("pipe").value;
        if (!file) return tell(M.noPipeline);
        try {
          const g = await api(`/api/pipeline?file=${encodeURIComponent(file)}`);
          if (file !== el("pipe").value) return;
          const many = ["transform.map", "transform.waterfall", "subflow"];
          const all = g.nodes.filter((n) => !/^(sink|exec)\./.test(n.stage_type)).flatMap((n) => (many.includes(n.stage_type) ? n.outputs.map((o) => `${n.id}.${o.port}`) : [n.id]));
          fill("input", [...all.map((x) => [x, x]).reverse(), ["", M.later]]);
        } catch (e) { tell(e.message); }
      };
      el("pipe").addEventListener("change", rows);
      const open = here().key.replace(/^pipeline:/, "");
      if (of("pipeline").some((x) => x.id === open)) el("pipe").value = open;
      rows();
    }
    d.addEventListener("close", () => d.remove());
    d.querySelector("[data-no]").addEventListener("click", () => d.close());
    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      if (window.unsaved?.() && !confirm(T.leave)) return;
      tell("");
      if (kind === "connection") {
        // It is written once its address is filled in.
        const name = el("name").value.trim();
        if (!/^[A-Za-z][A-Za-z0-9_-]*$/.test(name)) return tell(M.connectionName(name));
        if (of("connection").some((x) => x.id === name)) return tell(M.connectionThere(name));
        window.unsaved = null;
        location.href = `/connection?new=${el("from").value}#${name}`;
        return d.close();
      }
      try {
        const v = await api("/api/new", { kind, ...Object.fromEntries(new FormData(form)) });
        window.unsaved = null;
        if (v.remarks.length) keep(sessionStorage, "remarks", { id: v.id, list: v.remarks });
        location.href = href("build", keyOf(v.kind, v.id)) + (v.node ? `&node=${encodeURIComponent(v.node)}` : "");
        // Only the part after # changes when this kind of page is already open.
        d.close();
        load();
      } catch (x) { tell(x.message); }
    });
    d.showModal();
    el("name").focus();
  }
  document.addEventListener("click", (e) => {
    const b = e.target.closest("[data-new]");
    if (b && b.dataset.new in M) make(b.dataset.new);
  });

  // ---- another name, or out ----
  const N = window.TEXT.names;
  const shut = () => { document.querySelector(".cp-menu")?.remove(); document.querySelector("[data-more]")?.setAttribute("aria-expanded", "false"); };
  document.addEventListener("click", (e) => {
    const more = e.target.closest("[data-more]"), open = !!document.querySelector(".cp-menu"), act = e.target.closest("[data-act]")?.dataset.act;
    shut();
    if (act) return ask(act);
    if (!more || open) return;
    more.setAttribute("aria-expanded", "true");
    const m = document.createElement("div");
    m.className = "cp-menu";
    m.setAttribute("role", "menu");
    m.innerHTML = `<button type="button" role="menuitem" data-act="rename">${N.rename}</button>${/^(pipeline|subflow)$/.test(itemOf(here().key)?.kind) ? `<button type="button" role="menuitem" data-act="copy">${N.copy}</button>` : ""}${itemOf(here().key)?.kind === "dataset" ? "" : `<a role="menuitem" href="/history#item=${encodeURIComponent(here().key)}">${N.history}</a>`}<button type="button" role="menuitem" data-act="delete">${N.delete}</button>`;
    more.after(m);
    m.querySelector("button").focus();
  });
  document.addEventListener("keydown", (e) => { if (e.key === "Escape" && document.querySelector(".cp-menu")) { shut(); document.querySelector("[data-more]")?.focus(); } });

  function ask(act) {
    const { key } = here(), item = itemOf(key);
    if (!item) return;
    if (window.unsaved?.()) return alert(N.saveFirst);
    const { kind, id, name } = item, d = document.createElement("dialog");
    d.className = "cp-ask wide";
    d.innerHTML = `<form novalidate><h2>${esc({ rename: N.renameTitle, copy: N.copyTitle, delete: N.deleteTitle }[act](name))}</h2><div class="what"></div><div class="err" role="alert"></div><div class="acts"><button type="button" data-no>${esc(M.cancel)}</button><button type="submit"></button></div></form>`;
    document.body.append(d);
    const form = d.querySelector("form"), what = d.querySelector(".what"), go = d.querySelector("[type=submit]"), err = d.querySelector(".err");
    let plan = null;
    const links = (keys) => keys.map((k) => `<li>${k === "project:" ? `<a href="/project">${esc(T.project)}</a>` : `<a href="${esc(href("build", k))}">${esc(nameOf(k))}</a> <small>${esc(T.kind[itemOf(k)?.kind || k.split(":")[0]])}</small>`}</li>`).join("");
    const same = (x) => (x.before ? `<del>- ${esc(x.before.trim())}</del>\n` : "") + (x.after ? `<ins>+ ${esc(x.after.trim())}</ins>` : "");
    const show = () => {
      what.innerHTML = `<p>${esc(N.renamePlan(plan.files.length + plan.moves.length))}</p><div class="plan">${plan.notes.map((n) => `<div class="notes">${esc(n)}</div>`).join("")}
        <pre>${plan.moves.map(([a, b]) => `${esc(a)} → <ins>${esc(b)}</ins>`).join("\n")}</pre>${plan.files.map((f) => `<h3>${esc(f.file)}</h3><pre>${f.lines.map(same).join("\n")}</pre>`).join("")}</div>`;
      go.textContent = N.renameNow;
    };
    d.addEventListener("close", () => d.remove());
    d.querySelector("[data-no]").addEventListener("click", () => d.close());
    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      err.textContent = "";
      go.disabled = true;
      try {
        const body = { kind, id, name: form.elements.name?.value.trim() ?? form.dataset.name ?? "" };
        if (act === "rename" && !plan) {
          plan = await api("/api/rename", body);
          form.dataset.name = body.name;
          show();
        } else {
          const v = await api(`/api/${act}`, { ...body, plan });
          // The same thing may be open in the other part too.
          if (act !== "copy") for (const m of ["build", "monitor"]) {
            const i = tabs[m].indexOf(key);
            if (i >= 0) tabs[m].splice(i, 1, ...(act === "rename" ? [keyOf(v.kind, v.id)] : []));
          }
          keep(sessionStorage, "tabs", tabs);
          window.unsaved = null;
          const next = act !== "delete" ? href("build", keyOf(v.kind, v.id)) : "/history#gone=1";
          const stay = new URL(next, location.href);
          location.href = next;
          if (stay.pathname === location.pathname && stay.search === location.search) location.reload();
          return;
        }
      } catch (x) { err.textContent = x.message; }
      go.disabled = false;
    });
    d.showModal();
    if (kind === "dataset") {
      what.innerHTML = `<p>${esc(N.dataset)}</p><div class="plan"><ul>${links(P.links.filter(([a]) => a === key).map((l) => l[1]))}</ul></div>`;
      go.hidden = true;
      return;
    }
    if (act === "copy") {
      const taken = new Set(P.items.map((x) => x.name));
      let next = `${name}_copy`;
      for (let n = 2; taken.has(next); n++) next = `${name}_copy${n}`;
      what.innerHTML = `<label>${esc(N.newName)}<input name="name" value="${esc(next)}" autocomplete="off" spellcheck="false"><small>${esc(N.copyWhat)}</small></label>${kind === "pipeline" ? `<p>${esc(N.copyWrites)}</p>` : ""}`;
      go.textContent = N.copyNow;
      form.elements.name.select();
      return;
    }
    if (act === "rename") {
      what.innerHTML = `<label>${esc(N.newName)}<input name="name" value="${esc(kind === "format" ? id.split("/").pop().replace(/\.format\.md$/, "") : name)}" autocomplete="off" spellcheck="false"><small>${esc(N.renameWhat)}</small></label>`;
      go.textContent = N.next;
      form.elements.name.select();
      return;
    }
    go.textContent = N.deleteNow;
    go.className = "bad";
    go.disabled = true;
    api("/api/delete", { kind, id }).then((p) => {
      plan = p;
      if (p.users.length) {
        what.innerHTML = `<p>${esc(N.inUse)}</p><div class="plan"><ul>${links(p.users)}</ul></div>`;
        go.hidden = true;
        return;
      }
      what.innerHTML = `<p>${esc(N.deleteWhat)}</p><div class="plan"><pre>${p.files.map(esc).join("\n")}</pre></div>`;
      go.disabled = false;
    }, (x) => { err.textContent = x.message; });
  }

  window.itemHref = (kind, id) => href("build", keyOf(kind, id));
  window.projectItems = () => P.items;
  /** This machine only takes packages, so nothing can be changed on the pages. */
  window.designLocked = () => !!P.locked || !may("build");
  window.projectEnv = () => P.env;
  // An empty page says that it is still being read, unless that takes no time.
  document.documentElement.style.setProperty("--cp-wait", JSON.stringify(tx`Loading…`));
  rights();
  follow();
  side.querySelector(".cp-it[aria-current]")?.scrollIntoView({ block: "center" });
  load();
  addEventListener("focus", load);
  // A page calls this after it has changed a file.
  window.refreshObjects = load;
})();
