// What every page has around it: Build or Monitor, the list of everything in the project, the open
// tabs, and what the open item is connected to. The pages stay separate addresses.
(() => {
  "use strict";

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.shell, { icon } = window.ICONS;
  const BUILD = ["pipeline", "subflow", "format", "dataset", "schedule", "service", "params", "calendar", "connection"];
  const MONITOR = ["schedule", "service"];
  const PAGE = { "/monitor": "overview", "/checks": "checks", "/compare": "compare", "/dictionary": "dictionary", "/format": "format", "/dataset": "dataset", "/schedule": "schedule", "/service": "service", "/params": "params", "/calendar": "calendar", "/connection": "connection", "/project": "project", "/history": "history", "/release": "history", "/users": "project" };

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
    if (["checks", "compare"].includes(kind)) return `/${kind}`;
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
    if (["overview", "checks", "compare"].includes(kind)) return { mode: "monitor", key: `${kind}:` };
    // Somebody with only Monitor stays there for their own password.
    if (kind === "project" && !may("look")) return { mode: "monitor", key: "project:" };
    if (["dictionary", "project", "history"].includes(kind)) return { mode: "build", key: `${kind}:` };
    const mode = MONITOR.includes(kind) && q.get("m") !== "build" ? "monitor" : "build";
    let id = location.hash.slice(1);
    try { id = decodeURIComponent(id); } catch { /* as it is */ }
    if (!id) return { mode, key: kind === "schedule" ? "schedules:" : "" };
    return { mode, key: `${kind}:${id}` };
  }
  const nameOf = (key) => (key === "overview:" ? T.overview : key === "checks:" ? T.checks : key === "compare:" ? T.compare : key === "schedules:" ? T.schedules : key === "dictionary:" ? T.dictionary : key === "project:" ? (manages() ? T.projectAll : may("look") ? T.project : window.TEXT.users.ownPassword) : key === "history:" ? T.historyAll : itemOf(key)?.name || key.slice(key.indexOf(":") + 1).split("/").pop().replace(/\.(pipe|format)\.md$/, ""));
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
    if (!may("look") && (here().mode === "build" || ["checks:", "compare:", "project:"].includes(here().key)) && location.pathname !== "/users") location.replace("/monitor");
  }
  // On the pages of the design, somebody who may only look gets no fields and no buttons that change.
  const EDITED = "#inspectorContent, #side, #body", LOOKS = "#inspBackOverview, #inspPeekBtn, #inspAllBtn, #inspJumpMdBtn, #inspOpenSub, #inspOpenMapper, #inspOpenFsm, [data-pick-stage], [data-tab], [data-sel], [data-year], [data-node], .badge-clickable, .cp-new";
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
    const which = document.createElement("div");
    which.className = "cp-version";
    which.textContent = `ClearPipe ${me.version}`;
    side.querySelector(".cp-foot").append(which);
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
    if (mode === "monitor") html += `<a class="cp-gh" href="/monitor" title="${T.overview}"${key === "overview:" ? ' aria-current="page"' : ""}>${icon("home")}<span>${T.overview}</span></a>${may("look") ? `<a class="cp-gh" href="/checks" title="${T.checks}"${key === "checks:" ? ' aria-current="page"' : ""}>${icon("checks")}<span>${T.checks}</span></a><a class="cp-gh" href="/compare" title="${T.compare}"${key === "compare:" ? ' aria-current="page"' : ""}>${icon("compare")}<span>${T.compare}</span></a>` : ""}`;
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
  /** The tables of a connection, to choose one. `chosen` takes its name and may take time. */
  function chooseTable(connection, chosen) {
    const d = document.createElement("dialog");
    d.className = "cp-ask";
    d.innerHTML = `<form method="dialog"><h2>${tx`Choose a table`}</h2><p>${esc(connection)}</p><input type="search" placeholder="${tx`Find a table`}" aria-label="${tx`Find a table`}" autocomplete="off" spellcheck="false" />
      <div class="set-found" role="group" aria-label="${tx`Tables`}"></div><div class="err" role="alert"></div><div class="acts"><button value="cancel">${tx`Cancel`}</button></div></form>`;
    document.body.append(d);
    const find = d.querySelector("input"), list = d.querySelector(".set-found"), err = d.querySelector(".err"), note = (text) => { list.innerHTML = `<p>${esc(text)}</p>`; };
    let all = null, more = false;
    const MOST = 200;
    const show = () => {
      if (!all) return;
      const words = find.value.trim().toLowerCase(), fits = all.filter((t) => t.name.toLowerCase().includes(words));
      list.innerHTML = fits.slice(0, MOST).map((t) => `<button type="button" data-table="${esc(t.name)}">${esc(t.name)}${t.view ? ` <small>${tx`view`}</small>` : ""}</button>`).join("")
        + (fits.length ? "" : `<p>${tx`No table found that this user may see.`}</p>`)
        + (fits.length > MOST ? `<p>${tx`${fits.length - MOST} more. Type a part of the name.`}</p>` : "")
        + (more ? `<p>${tx`The database has more tables than can be listed. The name of another can be typed.`}</p>` : "");
    };
    find.addEventListener("input", show);
    // Enter would close the dialog without a choice.
    find.addEventListener("keydown", (e) => { if (e.key === "Enter") { e.preventDefault(); list.querySelector("[data-table]")?.focus(); } });
    list.addEventListener("click", async (e) => {
      const name = e.target.closest("[data-table]")?.dataset.table;
      if (!name) return;
      all = null;
      note(tx`Reading the columns…`);
      await chosen(name, () => d.open);
      d.close();
    });
    d.addEventListener("close", () => d.remove());
    note(tx`Asking the database…`);
    d.showModal();
    api("/api/connection/tables", { id: connection }).then((v) => { all = v.tables; more = v.more; show(); }, (e) => { list.innerHTML = ""; err.textContent = e.message; });
  }

  window.chooseTable = chooseTable;

  // The file that a new pipeline starts from: sent when it is chosen, so that its rows can be shown.
  // Gives what to ask the program for, or null while something is missing.
  function ownFile(d, tell) {
    const box = d.querySelector(".own"), pick = d.querySelector("[data-own]"), name = d.querySelector("[name=name]"), create = d.querySelector("[type=submit]");
    let uri = "", sheets = null, filled = "", at = 0, turns = 0;
    // Overviews that were made, by what was asked for, with the checks that were taken from each.
    let seen = new Map(), wanted = "";
    const table = (v) => `<div class="rows"><table><thead><tr>${v.headings.map((h) => `<th>${esc(h)}</th>`).join("")}</tr></thead><tbody>${v.sample.slice(0, 5).map((r) => `<tr>${r.map((c) => `<td>${esc(c)}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
    const way = (s) => (s.turned ? s.left : s.top);
    const chosen = () => sheets.filter((s) => s.on);
    // One table is possible when the columns are the same, in any order.
    const alike = () => chosen().length > 1 && new Set(chosen().map((s) => JSON.stringify([s.turned, s.settings().range, [...way(s).headings].sort()]))).size === 1;
    const one = (s) => ({ sample: uri, sheets: [{ name: s.name, left: s.turned }], together: false });
    const asTable = () => !!box.querySelector("[data-together]")?.checked;
    const all = () => ({ sample: uri, sheets: chosen().map((s) => ({ name: s.name, left: s.turned })), together: true });
    /** The overview of what is chosen now, below the first rows. */
    const overview = async () => {
      const ask = !sheets ? { sample: uri } : asTable() ? all() : way(sheets[at]) ? one(sheets[at]) : null, O = window.TEXT.overview;
      const place = box.querySelector(".ov"), sum = box.querySelector(".ov-sum");
      if (!ask || !place) return;
      const key = (wanted = JSON.stringify(ask));
      if (!seen.has(key)) seen.set(key, { picked: new Map(), found: api("/api/file/overview", ask) });
      const { picked, found } = seen.get(key);
      sum.textContent = O.reading;
      try {
        const [o] = await found;
        // Something else was chosen in the meantime.
        if (key !== wanted || !place.isConnected) return;
        sum.textContent = window.dataOverview.sum(o);
        window.dataOverview.show(place, o, { picked });
      } catch (e) {
        if (key === wanted && place.isConnected) sum.textContent = O.failed(e.message);
      }
    };
    const below = (v) => `<details class="ov-first"><summary>${esc(window.TEXT.overview.firstRows)}</summary>${table(v)}</details>`;
    const place = `<p class="ov-sum"></p><div class="ov"></div>`;
    const taken = (ask, sheet) => [...(seen.get(JSON.stringify(ask))?.picked.values() || [])].map((c) => ({ ...c, sheet }));
    const show = () => {
      if (!sheets) return;
      const s = sheets[at], together = box.querySelector("[data-together]")?.checked;
      box.innerHTML = `<fieldset><legend>${esc(M.sheets)}</legend><small>${esc(M.sheetsHint)}</small><ul>${sheets.map((x, i) => `<li><label><input type="checkbox" data-sheet="${i}"${x.on ? " checked" : ""}${way(x) ? "" : " disabled"}> ${esc(x.name)}</label>${way(x) ? `<button type="button" data-see="${i}" aria-pressed="${i === at}" aria-label="${esc(M.preview(x.name))}">${esc(M.look)}</button>` : `<small>${esc(M.noTable)}</small>`}</li>`).join("")}</ul></fieldset>
        ${alike() ? `<label class="tick"><input type="checkbox" data-together${together ? " checked" : ""}> ${esc(M.together)}<small>${esc(M.togetherHint)}</small></label>` : ""}
        ${way(s) ? `<div class="which"><b>${esc(M.preview(s.name))}</b> <span>${esc(s.turned ? M.turned : M.upright)}</span>${s.top && s.left ? `<button type="button" data-turn>${esc(M.turn)}</button>` : ""}</div>${place}${below(way(s))}` : ""}`;
      overview();
    };
    box.addEventListener("click", (e) => {
      const b = e.target.closest("[data-see], [data-turn]");
      if (!b) return;
      if (b.dataset.see) at = +b.dataset.see;
      else sheets[at].turned = !sheets[at].turned;
      const again = b.dataset.see ? `[data-see="${at}"]` : "[data-turn]";
      show();
      box.querySelector(again)?.focus();
    });
    box.addEventListener("change", (e) => {
      const i = e.target.dataset.sheet;
      if (e.target.matches("[data-together]")) return void overview();
      if (i === undefined) return;
      sheets[i].on = e.target.checked;
      if (e.target.checked) at = +i;
      tell("");
      show();
      box.querySelector(`[data-sheet="${i}"]`)?.focus();
    });
    pick.addEventListener("change", async () => {
      const file = pick.files[0], turn = ++turns;
      (uri = ""), (sheets = null), (at = 0), (seen = new Map());
      box.innerHTML = "";
      tell("");
      if (!file) return void (create.disabled = false);
      create.disabled = true;
      box.innerHTML = `<p>${esc(M.readingFile(file.name))}</p>`;
      try {
        const to = await sendFile(file);
        if (turn !== turns) return;
        if (!to) return void ((pick.value = ""), (box.innerHTML = ""));
        const v = await api("/api/file/look", { uri: to });
        if (turn !== turns) return;
        uri = to;
        if (v.sheets) {
          sheets = v.sheets.map((s) => ({ ...s, on: false, settings() { return way(this).settings; } }));
          at = Math.max(0, sheets.findIndex(way));
          if (way(sheets[at])) sheets[at].on = true;
          show();
        } else {
          box.innerHTML = `${place}${v.headings ? below(v) : ""}`;
          overview();
        }
        // The day in the name of a file is not part of what the pipeline is called.
        const plain = file.name.replace(/\.gz$/i, "").replace(/\.[^.]*$/, "").replace(/\d{8}|\d{4}-\d{2}-\d{2}/, "").toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "");
        if (!name.value.trim() || name.value === filled) name.value = filled = /^[a-z]/.test(plain) ? plain : `load_${plain}`.replace(/_$/, "");
      } catch (e) {
        if (turn !== turns) return;
        (pick.value = ""), (box.innerHTML = "");
        tell(e.message);
      } finally {
        if (turn === turns) create.disabled = false;
      }
    });
    return () => {
      if (!uri) return {};
      if (!sheets) return { sample: uri, checks: taken({ sample: uri }, "") };
      if (!chosen().length) return void tell(M.noSheet);
      const together = asTable();
      return { ...all(), together, checks: together ? taken(all(), "") : chosen().flatMap((s) => taken(one(s), s.name)) };
    };
  }

  // The table or the query that a new pipeline starts from. Like ownFile, it gives what to ask for.
  function ownDatabase(d, tell) {
    const el = d.querySelector(".db"), O = window.TEXT.overview, name = d.querySelector("[name=name]");
    const place = el.querySelector(".ov"), sum = el.querySelector(".ov-sum"), box = el.querySelector(".own"), more = el.querySelector("[data-all]"), hint = el.querySelector("[data-few]");
    const on = el.querySelector("[data-on]"), table = el.querySelector("[data-table-name]"), sql = el.querySelector("[data-sql]"), where = el.querySelector("[data-condition]");
    let columns = [], of = "", filled = "", turn = 0, picked = new Map(), all = false, started = false;
    const byQuery = () => el.querySelector("[data-way]").value === "sql";
    const what = () => (byQuery() ? { sql: sql.value.trim() } : { table: table.value.trim(), condition: where.value.trim() });
    const ready = () => on.value && Object.values(what())[0];
    /** Checks belong to the columns that were looked at. */
    const forget = () => { turn++; picked = new Map(); all = false; more.hidden = hint.hidden = true; box.hidden = true; place.innerHTML = sum.textContent = ""; tell(""); };
    const ways = () => el.querySelectorAll("[data-for-way]").forEach((x) => { x.hidden = x.dataset.forWay !== (byQuery() ? "sql" : "table"); });
    async function look() {
      if (!ready()) return tell(byQuery() ? M.noSql : M.noTableYet);
      const mine = ++turn;
      tell("");
      box.hidden = false;
      sum.textContent = O.reading;
      try {
        const o = await api("/api/connection/overview", { id: on.value, ...what(), all });
        if (mine !== turn) return;
        sum.textContent = window.dataOverview.sum(o);
        more.hidden = o.whole || all;
        // The first rows show what a column holds, not what is always true of it.
        const few = !more.hidden;
        if (few) o.columns.forEach((c) => { c.checks = []; });
        hint.hidden = !few;
        window.dataOverview.show(place, o, { picked });
      } catch (e) {
        if (mine === turn) sum.textContent = e.message;
      }
    }
    async function read() {
      const t = table.value.trim(), c = on.value;
      forget();
      (columns = []), (of = "");
      if (!t || !c) return;
      const mine = turn;
      look();
      const plain = t.split(".").pop().replace(/["`[\]]/g, "").toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "");
      if (!name.value.trim() || name.value === filled) name.value = filled = /^[a-z]/.test(plain) ? plain : `load_${plain}`.replace(/_$/, "");
      try {
        const v = await api("/api/connection/columns", { id: c, table: t });
        // Without the columns the pipeline takes them as they come.
        if (table.value.trim() === t && on.value === c) (columns = v.columns), (of = t);
      } catch { if (mine === turn) of = ""; }
    }
    el.querySelector("[data-pick-table]").addEventListener("click", () => {
      if (!on.value) return tell(M.noDatabase);
      window.chooseTable(on.value, async (t, open) => { if (open()) { table.value = t; where.value = ""; read(); } });
    });
    table.addEventListener("change", () => { where.value = ""; read(); });
    // What is shown is of the condition before; the database is asked again with the new one.
    [sql, where].forEach((x) => x.addEventListener("input", () => { if (!box.hidden) forget(); }));
    const again = () => { forget(); look(); };
    el.querySelectorAll("[data-look]").forEach((x) => x.addEventListener("click", again));
    where.addEventListener("keydown", (e) => { if (e.key === "Enter" && !e.isComposing) { e.preventDefault(); again(); } });
    more.addEventListener("click", () => { all = true; more.hidden = hint.hidden = true; look(); });
    on.addEventListener("change", () => { table.value = where.value = ""; columns = []; forget(); });
    el.querySelector("[data-way]").addEventListener("change", () => { forget(); ways(); });
    el.querySelector("[data-new-connection]").addEventListener("click", () => { d.close(); make("connection"); });
    ways();
    return {
      async start() {
        if (started) return;
        started = true;
        try {
          const { databases } = await api("/api/databases");
          on.innerHTML = databases.map((x) => `<option>${esc(x)}</option>`).join("");
          el.querySelector("[data-none]").hidden = !!databases.length;
          el.querySelector("[data-some]").hidden = !databases.length;
        } catch (e) { started = false; tell(e.message); }
      },
      given() {
        if (!on.value) return void tell(M.noDatabase);
        if (!ready()) return void tell(byQuery() ? M.noSql : M.noTableYet);
        return { connection: on.value, ...what(), columns: !byQuery() && of === table.value.trim() ? columns : [], checks: [...picked.values()] };
      },
    };
  }

  /** Send a file of this person to data/in; the place in the project, or null when it was not agreed. */
  async function sendFile(file) {
    const A = window.TEXT.addStep;
    if (file.size > 60 * 1024 * 1024) throw new Error(A.tooBig);
    const send = async (more) => {
      let r;
      try {
        r = await fetch(`/api/file?name=${encodeURIComponent(file.name)}${more}`, { method: "POST", body: file });
      } catch {
        throw new Error(window.TEXT.offline);
      }
      const v = reply(await r.json().catch(() => ({ error: `HTTP ${r.status}` })));
      if (!r.ok) throw new Error(v.error);
      return v;
    };
    let r = await send("");
    if (r.taken) {
      if (!confirm(A.replace(r.uri))) return null;
      r = await send("&replace=1");
    }
    return r.uri;
  }
  window.sendFile = sendFile;

  function make(kind) {
    const t = M[kind], of = (...kinds) => P.items.filter((x) => kinds.includes(x.kind));
    const field = (name, label, hint, input) => `<label data-for="${name}">${esc(label)}${input || `<input name="${name}" autocomplete="off" spellcheck="false">`}${hint ? `<small>${esc(hint)}</small>` : ""}</label>`;
    const choose = (name, all) => `<select name="${name}">${all.map(([v, l]) => `<option value="${esc(v)}">${esc(l)}</option>`).join("")}</select>`;
    const files = (list) => list.map((x) => [x.id, x.name]);
    const parts = [field("name", M.name, t.nameHint)];
    if (kind === "pipeline") parts.unshift(`<fieldset class="from"><legend>${esc(M.startFrom)}</legend>${[["file", M.fromFile], ["db", M.fromDatabase], ["", M.fromNothing]].map(([v, l], i) => `<label><input type="radio" name="start" value="${v}"${i ? "" : " checked"}>${esc(l)}</label>`).join("")}</fieldset>
      <div data-start="file"><label>${esc(M.ownFile)}<input type="file" data-own accept=".csv,.tsv,.txt,.dat,.gz,.xlsx,.xlsm,.xlsb,.xls,.ods,.parquet"><small>${esc(M.ownFileHint)}</small></label><div class="own" aria-live="polite"></div></div>
      <div data-start="db" class="db" hidden><div data-none hidden><p>${esc(M.noDatabases)} <button type="button" data-new-connection>${esc(M.connection.title)}</button></p></div>
        <div data-some><label>${esc(M.database)}<select data-on></select></label>
        <label>${esc(M.readWhat)}<select data-way><option value="table">${esc(M.aTable)}</option><option value="sql">${esc(M.aQuery)}</option></select><small>${esc(M.databaseHint)}</small></label>
        <div class="line" data-for-way="table"><label>${esc(M.table)}<input data-table-name autocomplete="off" spellcheck="false"></label><button type="button" data-pick-table>${esc(M.chooseTable)}</button></div>
        <div class="line" data-for-way="table"><label>${esc(M.condition)}<input data-condition autocomplete="off" spellcheck="false" placeholder="${esc(M.conditionLike)}"></label><button type="button" data-look>${esc(M.lookAgain)}</button></div>
        <div data-for-way="sql"><label>SQL<textarea data-sql spellcheck="false" placeholder="SELECT …"></textarea></label><p><button type="button" data-look>${esc(window.TEXT.overview.open)}</button></p></div>
        <div class="own" aria-live="polite" hidden><p class="ov-sum"></p><p data-few hidden>${esc(M.fewRows)}</p><p><button type="button" data-all hidden>${esc(M.lookAtMore)}</button></p><div class="ov"></div></div></div></div>`);
    if (!["dataset", "params", "calendar", "connection"].includes(kind)) parts.push(field("title", M.about, M.aboutHint));
    if (kind === "format") parts.push(field("format", M.fileKind, "", choose("format", [["csv", "CSV"], ["fixed", M.fixed], ["rules", M.rules]])), field("sample", M.sample, M.sampleHint), field("rules", M.rulesFor, M.rulesHint, choose("rules", [...of("dataset").map((x) => [x.id, x.name]), ["format:excel", "Excel"], ["format:json", "JSON"], ["format:xml", "XML"], ["format:parquet", "Parquet"], ["format:database", M.rulesQuery]])));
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
    if (kind === "format") {
      const both = () => {
        const rules = el("format").value === "rules";
        form.querySelector("[data-for=sample]").hidden = rules;
        form.querySelector("[data-for=rules]").hidden = !rules;
      };
      el("format").addEventListener("change", both);
      both();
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
    let own = null;
    if (kind === "pipeline") {
      const file = ownFile(d, tell), db = ownDatabase(d, tell), start = () => form.querySelector("[name=start]:checked").value;
      own = () => (start() === "file" ? file() : start() === "db" ? db.given() : {});
      form.querySelector(".from").addEventListener("change", () => {
        d.querySelectorAll("[data-start]").forEach((x) => { x.hidden = x.dataset.start !== start(); });
        tell("");
        if (start() === "db") db.start();
      });
    }
    d.addEventListener("close", () => d.remove());
    d.querySelector("[data-no]").addEventListener("click", () => d.close());
    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      const given = own ? own() : {};
      if (!given) return;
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
        const v = await api("/api/new", { kind, ...Object.fromEntries(new FormData(form)), ...given });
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
