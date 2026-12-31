// The versions of the design: when it changed, how a pipeline looked then, and putting it back.
// The address says what is open: #item=<kind:id>&id=<version>&show=<kind:id>&now=1, or #gone=1.
(() => {
  "use strict";

  const body = document.getElementById("body");
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.history, KIND = window.TEXT.shell.kind, { icon, NODE } = window.ICONS, { request } = window.sourceEditor;
  const W = 210, H = 62;
  let P = new URLSearchParams(location.hash.slice(1));
  let list = { versions: [], left_out: [] }, gone = [], at = null, shown = null, node = "", zoom = 1, say = "", told = "", asked = 0;

  const kindOf = (key) => key.slice(0, key.indexOf(":"));
  const nameOf = (key) => (key === "project:" ? window.TEXT.shell.project : key.slice(key.indexOf(":") + 1).replace(kindOf(key) === "file" ? /^$/ : /^.*\//, "").replace(/\.(pipe|format)\.md$/, ""));
  const day = (v) => new Date(`${v.at.slice(0, 10)}T12:00`).toLocaleDateString(LANGUAGE.locale, { weekday: "short", year: "numeric", month: "short", day: "numeric" });
  const q = (o) => new URLSearchParams(Object.entries(o).filter(([, v]) => v)).toString();
  function go(change) {
    for (const [k, v] of Object.entries(change)) if (v) P.set(k, v); else P.delete(k);
    history.replaceState(null, "", `#${P}`);
  }

  // ---- the list ----
  function about(i) {
    const n = nameOf(i.key), p = i.parts;
    if (i.was) return esc(T.renamed(nameOf(i.was), n));
    if (i.state !== "changed") return esc(T[i.state](n));
    if (i.moved) return `<b>${esc(n)}</b> ${T.moved}`;
    const some = (cls, sign, all) => all.slice(0, 3).map((x) => `<span class="${cls}">${sign} ${esc(x)}</span>`).join(" ") + (all.length > 3 ? ` ${esc(T.more(all.length - 3))}` : "");
    const what = p ? [some("d-add", "+", p.added), some("d-chg", "~", p.changed), some("d-rem", "−", p.removed), p.settings && T.settings, p.tests && T.tests].filter(Boolean).join(" ") : "";
    return `<b>${esc(n)}</b> ${what}`;
  }
  function row(v, i) {
    const now = !P.get("item") && i === 0;
    const what = v.how === "first" ? T.first : v.items.slice(0, 3).map(about).join("<br>") + (v.items.length > 3 ? `<br>${esc(T.more(v.items.length - 3))}` : "");
    return `<button type="button" class="ver" data-id="${esc(v.id)}"${v.id === P.get("id") ? ' aria-current="true"' : ""}><time>${esc(v.at.slice(11))}</time><span>${what}${v.how === "installed" ? `<small>${esc(T.installed(v.of))}</small>` : T[v.how] && v.how !== "first" ? `<small>${esc(T[v.how])}</small>` : ""}${v.by ? `<small>${esc(T.by(v.by))}</small>` : ""}${v.baselines.map((b) => `<small class="base">${esc(T.baseline(b))}</small>`).join("")}</span>${now ? `<em>${T.now}</em>` : ""}</button>`;
  }
  function side() {
    let last = "", html = "";
    list.versions.forEach((v, i) => {
      const d = day(v);
      if (d !== last) html += `<h3>${esc(d)}</h3>`;
      last = d;
      html += row(v, i);
    });
    return html + (list.next ? `<button type="button" data-older>${T.older}</button>` : "");
  }

  // ---- one version ----
  const linesOf = (lines) => `<pre class="lines">${lines.map((l) => (l.k === "…" ? `<i>⋯</i>` : l.k === "+" ? `<ins>+ ${esc(l.t)}</ins>` : l.k === "-" ? `<del>- ${esc(l.t)}</del>` : `<span>  ${esc(l.t)}</span>`)).join("\n")}</pre>`;
  function picture(g) {
    const nodes = g.nodes.map((n) => ({ ...n }));
    // What was taken out may lie under something that came later.
    const placed = nodes.filter((n) => !n.ghost);
    for (const n of nodes.filter((x) => x.ghost)) {
      while (placed.some((m) => Math.abs(m.x - n.x) < W && Math.abs(m.y - n.y) < H + 8)) n.y += H + 16;
      placed.push(n);
    }
    const left = Math.min(...nodes.map((n) => n.x)) - 16, top = Math.min(...nodes.map((n) => n.y)) - 16;
    const wide = Math.max(...nodes.map((n) => n.x)) + W + 16 - left, high = Math.max(...nodes.map((n) => n.y)) + H + 16 - top;
    const by = new Map(nodes.map((n) => [n.id, n]));
    const line = (e) => {
      const a = by.get(e.from), b = by.get(e.to);
      if (!a || !b) return "";
      const x = a.x + W - left, y = a.y + H / 2 - top, X = b.x - left, Y = b.y + H / 2 - top, d = Math.max(40, Math.abs(X - x) / 2);
      return `<path class="${e.state || ""}${e.ghost ? " ghost" : ""}" d="M${x} ${y}C${x + d} ${y} ${X - d} ${Y} ${X} ${Y}"/>`;
    };
    const card = (n) => {
      const kind = NODE[n.type], name = n.id.replace(/^outputs\./, "");
      return `<button type="button" class="nd ${n.state || ""}${n.ghost ? " ghost" : ""}" data-node="${esc(n.id)}" aria-pressed="${n.id === node}" style="left:${n.x - left}px;top:${n.y - top}px" title="${esc([name, kind?.text, n.state && T.state[n.state]].filter(Boolean).join("\n"))}">${icon(n.type, 18)}<span><b>${esc(name)}</b><small>${esc(n.summary || kind?.name || n.type)}</small></span>${n.state ? `<i>${{ added: "+", changed: "~", removed: "−" }[n.state]}</i>` : ""}</button>`;
    };
    const any = (s) => nodes.some((n) => n.state === s) || g.edges.some((e) => e.state === s);
    return `<div class="legend">${["added", "changed", "removed"].filter(any).map((s) => `<span class="${s}">${T.state[s]}</span>`).join("")}${nodes.some((n) => n.ghost) ? `<span class="ghost">${P.get("now") ? T.ghostNow : T.ghost}</span>` : ""}<span class="dim">${T.click}</span><span class="zoom"><button type="button" data-zoom="-1" aria-label="${T.smaller}" title="${T.smaller}">−</button><button type="button" data-zoom="1" aria-label="${T.bigger}" title="${T.bigger}">+</button></span></div>
      <div class="pic"><div style="width:${wide * zoom}px;height:${high * zoom}px"><div class="in" style="width:${wide}px;height:${high}px;transform:scale(${zoom})"><svg width="${wide}" height="${high}" aria-hidden="true">${g.edges.map(line).join("")}</svg>${nodes.map(card).join("")}</div></div></div>`;
  }
  function thing() {
    if (!shown) return "";
    const g = shown.graph, n = g?.nodes.find((x) => x.id === node);
    let html = shown.was ? `<p>${esc(T.renamed(P.get("now") ? shown.name : shown.was, P.get("now") ? shown.was : shown.name))}</p>` : "";
    if (g?.error) html += `<div class="notes">${T.broken} ${esc(message(g.error))}</div>`;
    if (g?.nodes.length) html += picture(g);
    if (n) return `${html}<h3>${esc(T.settingsOf(n.id.replace(/^outputs\./, "")))} <button type="button" class="quiet" data-node="">${T.wholeFile}</button></h3>${linesOf(n.lines)}`;
    const it = at.items.find((i) => i.key === shown.key), same = shown.files.every((f) => !f.lines.length);
    if (same && at.how !== "first") html += `<p class="dim">${it?.moved ? T.onlyMoved : T.same}</p>`;
    return html + shown.files.map((f) => `<h3><code>${esc(f.was ? `${f.was} → ${f.file}` : f.file)}</code></h3>${f.lines.length ? linesOf(f.lines) : f.text == null ? "" : `<details><summary>${T.wholeFile}</summary>${linesOf(f.text.replace(/\n$/, "").split("\n").map((t) => ({ k: " ", t })))}</details>`}`).join("");
  }
  function main() {
    if (!at) return `<p class="dim">${list.versions.length ? "" : T.none}</p>`;
    const now = !!P.get("now"), show = P.get("show"), item = P.get("item");
    const chip = (i) => `<button type="button" class="set-chip ${i.moved ? "" : i.state}${i.key === show ? " on" : ""}" data-show="${esc(i.key)}">${icon(kindOf(i.key), 14)} ${esc(nameOf(i.key))}</button>`;
    const chips = item ? [] : at.items.slice(0, 40).map(chip);
    if (show && !item && !at.items.some((i) => i.key === show)) chips.push(chip({ key: show, state: "" }));
    const others = at.all.filter((x) => x.key !== show);
    const groups = [...new Set(others.map((x) => kindOf(x.key)))];
    const there = show && at.all.some((x) => x.key === show);
    // What this version took away is in the one before it.
    const took = !there && !now && at.items.some((i) => i.key === show && i.state === "removed");
    const putBack = (id) => `<button type="button" class="main" data-back="${esc(show)}" data-from="${esc(id)}">${esc(T.back(nameOf(show)))}</button>`;
    return `<div class="row top"><h2>${esc(day(at))} ${esc(at.at.slice(11))}</h2>
        <div class="seg" role="group" aria-label="${T.against}">${at.how === "first" ? "" : `<button type="button" data-now="" class="${now ? "" : "on"}" aria-pressed="${!now}">${T.before}</button>`}<button type="button" data-now="1" class="${now ? "on" : ""}" aria-pressed="${now}">${T.withNow}</button></div>
        <span class="acts">${window.designLocked?.() ? "" : at.latest && !now && at.before && at.how !== "first" ? `<button type="button" class="main" data-back="${esc(item || "")}" data-from="${esc(at.before)}" data-newest>${esc(T.undoThis)}</button>` : took ? putBack(at.before) : there && !at.latest ? putBack(at.id) : ""}${at.latest || window.designLocked?.() ? "" : `<button type="button" data-back="" data-from="${esc(at.id)}">${T.backAll}</button>`}</span></div>
      <div class="row">${chips.join("")}${item ? "" : `<select data-other aria-label="${T.choose}"><option value="">${T.choose}</option>${groups.map((k) => `<optgroup label="${esc(KIND[k] || (k === "project" ? window.TEXT.shell.project : T.otherFile))}">${others.filter((x) => kindOf(x.key) === k).map((x) => `<option value="${esc(x.key)}">${esc(nameOf(x.key))}</option>`).join("")}</optgroup>`).join("")}</select>`}</div>
      ${!show ? `<p class="dim">${at.how === "first" && !now ? T.startWith : T.nothing}</p>` : ""}<div class="thing">${thing()}</div>`;
  }
  function deleted() {
    return gone.length ? `<div class="wide"><table><thead><tr><th>${T.name}</th><th>${T.kind}</th><th>${T.when}</th><th></th></tr></thead><tbody>${gone.map((g, i) => `<tr><td><b>${esc(nameOf(g.key))}</b></td><td>${esc(KIND[kindOf(g.key)] || T.otherFile)}</td><td>${esc(g.at)}</td><td>${window.designLocked?.() ? "" : `<button type="button" data-gone="${i}">${esc(T.back(nameOf(g.key)))}</button>`}</td></tr>`).join("")}</tbody></table></div>` : `<p>${T.noneGone}</p>`;
  }
  function draw() {
    const off = !!P.get("gone"), item = P.get("item"), pic = body.querySelector(".pic"), vers = body.querySelector(".vers");
    const keep = [pic?.scrollLeft, pic?.scrollTop, vers?.scrollTop], focus = document.activeElement?.dataset?.node ?? null;
    body.innerHTML = `<p class="dim">${T.what}</p>
      ${list.problem ? `<div class="err" role="alert">${T.problem} ${esc(list.problem)}</div>` : ""}<div class="err" role="alert">${esc(say)}</div>${told ? `<p role="status" class="told">${told}</p>` : ""}
      ${list.left_out?.length ? `<div class="notes">${T.leftOut}\n${list.left_out.map((l) => `${esc(l.file)}: ${esc(message(l.why))}`).join("\n")}</div>` : ""}
      <div class="row"><div class="seg"><button type="button" data-gone-tab="" class="${off ? "" : "on"}" aria-pressed="${!off}">${T.all}</button><button type="button" data-gone-tab="1" class="${off ? "on" : ""}" aria-pressed="${off}">${T.gone}</button></div>
      ${item && !off ? `<b>${esc(T.only(nameOf(item)))}</b><button type="button" class="quiet" data-all>${T.everything}</button>` : ""}</div>
      ${off ? deleted() : `<div class="two"><div class="vers">${side()}</div><div class="one">${main()}</div></div>`}`;
    const p = body.querySelector(".pic"), v = body.querySelector(".vers");
    if (p && keep[0] !== undefined) [p.scrollLeft, p.scrollTop] = keep;
    if (v && keep[2] !== undefined) v.scrollTop = keep[2];
    if (focus) body.querySelector(`.nd[data-node="${CSS.escape(focus)}"]`)?.focus();
  }

  // ---- reading ----
  const attempt = async (work) => {
    const mine = ++asked;
    try { await work(() => mine === asked); } catch (e) { if (mine === asked) { say = e.message; draw(); } }
  };
  const load = () => attempt(async (still) => {
    say = "";
    if (P.get("gone")) {
      const v = await request("/api/history/gone");
      if (!still()) return;
      [gone, list.problem] = [v.gone, v.problem];
      return draw();
    }
    const v = await request(`/api/history?${q({ item: P.get("item") })}`);
    if (!still()) return;
    list = v;
    const id = P.get("id") || v.versions[0]?.id;
    if (id) await open(id, still); else draw();
  });
  // The key of the thing changes when the list goes back past another name.
  async function open(id, still) {
    const v = list.versions.find((x) => x.id === id), item = v?.item || P.get("item");
    let now = P.get("now");
    const a = await request(`/api/history/at?${q({ id, against: now && "now" })}`);
    if (!still()) return;
    const known = (k) => k && (a.all.some((x) => x.key === k) || a.items.some((i) => i.key === k));
    // What was open stays open, when this version has something to say about it.
    const was = P.get("show"), first = a.items.find((i) => !i.moved) || a.items[0];
    const show = item || (a.items.some((i) => i.key === was) || (now && known(was)) ? was : first?.key) || "";
    const s = show ? await request(`/api/history/show?${q({ id, item: show, against: now && "now" })}`) : null;
    if (!still()) return;
    const other = shown?.key !== show;
    if (at?.id !== id || other) node = "";
    [at, shown] = [a, s];
    go({ id, show });
    if (other) zoom = fit();
    draw();
  }
  function fit() {
    const g = shown?.graph;
    if (!g?.nodes.length) return zoom;
    const wide = Math.max(...g.nodes.map((n) => n.x)) - Math.min(...g.nodes.map((n) => n.x)) + W + 32;
    return Math.min(1, Math.max(0.6, (body.clientWidth - 380) / wide));
  }
  const reopen = (id) => attempt((still) => { say = told = ""; return open(id, still); });
  async function other(key) {
    attempt(async (still) => {
      const s = await request(`/api/history/show?${q({ id: at.id, item: key, against: P.get("now") && "now" })}`);
      if (!still()) return;
      [shown, node, say] = [s, "", ""];
      go({ show: key });
      zoom = fit();
      draw();
    });
  }

  // ---- putting back ----
  function back(id, item, when, title) {
    const name = item ? nameOf(item) : T.project, d = document.createElement("dialog");
    d.className = "cp-ask wide";
    d.innerHTML = `<form novalidate><h2>${esc(title || T.backTitle(name, when))}</h2><div class="what"></div><div class="err" role="alert"></div><div class="acts"><button type="button" data-no>${T.cancel}</button><button type="submit" disabled>${T.go}</button></div></form>`;
    document.body.append(d);
    const err = d.querySelector(".err"), ok = d.querySelector("[type=submit]");
    let plan = null;
    d.addEventListener("close", () => d.remove());
    d.querySelector("[data-no]").addEventListener("click", () => d.close());
    d.querySelector("form").addEventListener("submit", async (e) => {
      e.preventDefault();
      ok.disabled = true;
      try {
        const v = await request("/api/history/restore", { id, item, plan });
        d.close();
        const said = item ? T.done(name) : T.doneAll, kind = kindOf(item || "x:"), href = item && KIND[kind] ? window.itemHref(kind, item.slice(kind.length + 1)) : "";
        told = `${href ? `<a href="${esc(href)}">${esc(said)}</a>` : esc(said)} <button type="button" data-undo="${esc(plan.latest)}">${T.undo}</button>${v.broken.length ? `<br>${esc(T.mistakes(v.broken.join(", ")))}` : ""}`;
        const keep = told;
        go({ id: "", gone: "", show: "", now: "" });
        window.refreshObjects?.();
        await load();
        told = keep;
        draw();
      } catch (x) { err.textContent = x.message; ok.disabled = false; }
    });
    d.showModal();
    request("/api/history/restore", { id, item }).then((p) => {
      plan = p;
      d.querySelector(".what").innerHTML = `<p>${T.plan}</p><div class="plan">${p.notes.map((n) => `<div class="notes">${esc(n)}</div>`).join("")}${p.files.map((f) => `<h3>${esc(f.file)}${f.picture ? ` <small>${T.picture}</small>` : f.state === "added" ? ` <small class="d-add">${T.comes}</small>` : f.state === "removed" ? ` <small class="d-rem">${T.goes}</small>` : ""}</h3>${f.lines.length ? linesOf(f.lines) : ""}`).join("")}</div>`;
      ok.disabled = false;
      ok.focus();
    }, (x) => { err.textContent = x.message; });
  }

  body.addEventListener("click", (e) => {
    const t = e.target.closest("button");
    if (!t) return;
    const d = t.dataset;
    if (d.id) return reopen(d.id);
    if (d.show) return other(d.show);
    if ("node" in d) { node = node === d.node ? "" : d.node; return draw(); }
    if (d.zoom) { zoom = Math.min(1.5, Math.max(0.3, zoom * (d.zoom > 0 ? 1.25 : 0.8))); return draw(); }
    if ("now" in d) { go({ now: d.now }); return reopen(at.id); }
    if ("back" in d) return back(d.from, d.back, at.at, "newest" in d && T.undoTitle);
    if (d.gone) { const g = gone[d.gone]; return back(g.id, g.key, g.at); }
    // What was put back may have had several files, so the whole of that moment comes back.
    if (d.undo) { const v = list.versions.find((x) => x.id === d.undo); return back(d.undo, "", v?.at || T.before); }
    if ("goneTab" in d) { told = ""; go({ gone: d.goneTab }); return load(); }
    if ("all" in d) { go({ item: "" }); return load(); }
    if ("older" in d) attempt(async (still) => {
      const v = await request(`/api/history?${q({ item: list.item, from: list.next })}`);
      if (!still()) return;
      list = { ...list, versions: [...list.versions, ...v.versions], next: v.next, item: v.item };
      draw();
    });
  });
  body.addEventListener("change", (e) => { if ("other" in e.target.dataset && e.target.value) other(e.target.value); });
  // Up and down go through the time.
  body.addEventListener("keydown", (e) => {
    const step = { ArrowDown: 1, ArrowUp: -1 }[e.key], all = [...body.querySelectorAll(".ver")], i = all.indexOf(e.target.closest(".ver"));
    if (!step || i < 0 || !all[i + step]) return;
    e.preventDefault();
    const id = all[i + step].dataset.id;
    all[i + step].focus();
    reopen(id).then(() => body.querySelector(`.ver[data-id="${id}"]`)?.focus());
  });
  addEventListener("hashchange", () => { P = new URLSearchParams(location.hash.slice(1)); at = shown = null; told = ""; load(); });
  load();
})();
