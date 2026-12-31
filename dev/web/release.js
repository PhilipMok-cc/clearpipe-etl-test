// Baselines and packages. Where the design is made: check it, name it, download it. Where packages
// are installed: what works now, another package from a file, or one that was here before.
(() => {
  "use strict";

  const T = window.TEXT.release, { request: api } = window.sourceEditor;
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const body = document.querySelector("#body");
  const time = (t) => new Date(t).toLocaleString(LANGUAGE.locale, { dateStyle: "medium", timeStyle: "short" });
  let v = null, checked = null, busy = "", problem = "", told = "", typed = { name: "", note: "" };

  /** A package is sent as it is, everything else as JSON. */
  async function request(url, data) {
    if (!(data instanceof Blob)) return api(url, data);
    const r = await fetch(url, { method: "POST", headers: { "Content-Type": "application/zip" }, body: data });
    const x = window.reply(await r.json().catch(() => ({})));
    if (!r.ok) throw new Error(x.error || r.statusText);
    return x;
  }
  async function load() {
    try { v = await request("/api/release"); problem = ""; } catch (e) { problem = e.message; }
    draw();
  }

  // ---- parts ----
  const variables = (list) => (list.length ? `<table><thead><tr><th>${T.variable}</th><th>${T.usedBy}</th>${"set" in list[0] ? `<th>${T.here}</th>` : `<th>${T.environment}</th>`}</tr></thead><tbody>${list.map((n) => `<tr><td><code>${esc(n.name)}</code></td><td>${esc(n.what)}</td><td>${"set" in n ? `<span class="st ${n.set ? "ok" : "bad"}">${n.set ? T.set : T.notSet}</span>` : esc(n.env || T.every)}</td></tr>`).join("")}</tbody></table>` : `<p class="dim">${T.noVariables}</p>`);
  const listed = (all) => `<ul class="found">${all.map((p) => `<li><code>${esc(p.file)}</code> ${esc(message(p.text))}</li>`).join("")}</ul>`;
  function result() {
    if (!checked) return "";
    const c = checked.checked, n = c.problems.length;
    return `<div class="result"><p role="status"><span class="st ${n ? "bad" : "ok"}">${n ? T.problems(n) : T.fine}</span> ${esc(T.counts(c.pipelines, c.tests, c.schedules, c.services))}${c.skipped ? ` ${esc(T.skipped(c.skipped))}` : ""}</p>${n ? listed(c.problems) : ""}
      ${c.notes.length ? `<details><summary>${esc(T.elsewhere(c.notes.length))}</summary>${listed(c.notes)}</details>` : ""}
      ${n ? "" : `<details><summary>${esc(T.needs(checked.needs.length))}</summary>${variables(checked.needs)}</details>`}</div>`;
  }
  const picker = () => `<p><label class="pick"><input type="file" accept=".clearpipe,.zip" data-file${busy ? " disabled" : ""}><span class="btn">${busy === "file" ? T.reading : T.choose}</span></label></p>`;

  function designed() {
    const rows = v.baselines.map((b) => `<tr><td><b>${esc(b.name)}</b>${b.now ? ` <span class="st ok">${T.same}</span>` : ""}</td><td>${esc(time(b.at))}</td><td>${esc(b.note)}</td><td>${esc(T.tests(b.pipelines, b.tests))}</td>
      <td class="acts"><a class="btn" href="/history#id=${esc(b.id)}">${T.look}</a> <a class="btn" href="/api/baseline/package?name=${encodeURIComponent(b.name)}" download="${esc(`${v.project}-${b.name}.clearpipe`)}">${T.download}</a></td></tr>`).join("");
    return `<p>${T.what}</p>
      <form class="make"><label>${T.name}<input name="name" value="${esc(typed.name)}" placeholder="v1.0" autocomplete="off" spellcheck="false" maxlength="60"></label><label class="long">${T.note}<input name="note" value="${esc(typed.note)}" autocomplete="off"></label>
        <button type="submit" class="main"${busy ? " disabled" : ""}>${busy === "make" ? T.checking : T.make}</button><button type="button" data-check${busy ? " disabled" : ""}>${busy === "check" ? T.checking : T.check}</button></form>
      <p class="dim made">${T.rule}</p>${result()}
      <h3>${T.baselines}</h3>${rows ? `<table><thead><tr><th>${T.name}</th><th>${T.made}</th><th>${T.note}</th><th>${T.checkedWith}</th><th></th></tr></thead><tbody>${rows}</tbody></table>` : `<p class="dim">${T.none}</p>`}${v.installed ? "" : `
      <details class="other adm"><summary>${T.installHere}</summary><p>${T.installWhat}</p>${picker()}</details>`}`;
  }
  function installed() {
    const now = v.packages.find((p) => p.now), missing = (now?.needs || []).filter((n) => !n.set);
    const rows = v.packages.map((p) => `<tr><td><b>${esc(p.name)}</b>${p.now ? ` <span class="st ok">${T.now}</span>` : ""}</td><td>${esc(time(p.at))}</td><td>${esc(p.note)}</td><td><code>${esc(p.fingerprint.slice(0, 12))}</code></td><td class="acts">${p.now && !v.touched.length ? "" : `<button type="button" data-use="${esc(p.name)}"${busy ? " disabled" : ""}>${p.now ? T.again : T.use}</button>`}</td></tr>`).join("");
    return `${v.problem ? `<div class="notes bad" role="alert">${esc(v.problem)}</div>` : ""}<p><b>${esc(T.worksWith(v.touched.length && !v.locked ? T.changedSince(v.installed.name) : v.installed.name))}</b> ${esc(T.since(time(v.installed.at)))}</p>
      ${v.touched.length ? `<div class="notes">${v.locked ? T.touchedLocked : T.touched}<br><code>${v.touched.map(esc).join("<br>")}</code></div>` : ""}
      ${missing.length ? `<div class="notes">${esc(T.missing(missing.map((n) => n.name).join(", ")))}</div>` : ""}
      <div class="adm"><h3>${T.another}</h3><p>${T.anotherWhat}</p>${picker()}</div>
      <h3>${T.packages}</h3><table><thead><tr><th>${T.name}</th><th>${T.made}</th><th>${T.note}</th><th>${T.fingerprint}</th><th></th></tr></thead><tbody>${rows}</tbody></table>
      <h3>${T.variables}</h3>${variables(now?.needs || [])}
      <details><summary>${T.log}</summary><table><tbody>${[...v.installed.log].reverse().map((s) => `<tr><td>${esc(time(s.at))}</td><td>${esc(s.name)}</td></tr>`).join("")}</tbody></table></details>`;
  }
  function parts() {
    const here = v.installed ? installed() : "";
    if (v.locked) return `<p>${T.lockedWhat}</p>${here || picker()}`;
    return here ? `${here}<div class="then">${designed()}</div>` : designed();
  }
  function draw() {
    const open = [...body.querySelectorAll("details[open]")].map((d) => d.className);
    body.innerHTML = `${problem ? `<div class="notes bad" role="alert">${esc(problem)}</div>` : ""}${told ? `<p class="told" role="status">${told}</p>` : ""}${v ? parts() : ""}`;
    if (open.some((x) => x.startsWith("other"))) body.querySelector("details.other")?.setAttribute("open", "");
  }

  // ---- baselines ----
  async function check(kind) {
    [busy, problem, told, checked] = [kind, "", "", null];
    draw();
    try {
      checked = await request("/api/baseline", kind === "make" ? typed : {});
      if (checked.made) {
        told = esc(T.madeIt(checked.made));
        typed = { name: "", note: "" };
        v = await request("/api/release");
      }
    } catch (e) { problem = e.message; }
    busy = "";
    draw();
  }

  // ---- installing ----
  /** The plan first, and the same request again with its stamp to do it. */
  async function install(url, data) {
    [problem, told] = ["", ""];
    let plan;
    try { plan = await request(url, data); } catch (e) { problem = e.message; }
    busy = "";
    draw();
    if (!plan) return;
    const d = document.createElement("dialog"), missing = plan.needs.filter((n) => !n.set);
    d.className = "cp-ask wide";
    const files = plan.files.map((f) => `<h3>${esc(f.file)}${f.picture ? ` <small>${T.picture}</small>` : f.state === "added" ? ` <small class="d-add">${T.comes}</small>` : f.state === "removed" ? ` <small class="d-rem">${T.goes}</small>` : ""}</h3>${f.lines.length ? `<pre class="lines">${f.lines.map((l) => (l.k === "…" ? "<i>⋯</i>" : l.k === "+" ? `<ins>+ ${esc(l.t)}</ins>` : l.k === "-" ? `<del>- ${esc(l.t)}</del>` : `<span>  ${esc(l.t)}</span>`)).join("\n")}</pre>` : ""}`).join("");
    d.innerHTML = `<form novalidate class="hist"><h2>${esc(plan.from ? T.replaceTitle(plan.from, plan.name) : T.installTitle(plan.name))}</h2><p>${esc(T.about(plan.project, time(plan.at), plan.env))}${plan.note ? ` ${esc(plan.note)}` : ""}</p><p>${T.runs}</p>
      <div class="plan">${plan.lost.length ? `<div class="notes">${T.lost}<br><code>${plan.lost.map(esc).join("<br>")}</code></div>` : ""}${missing.length ? `<div class="notes">${esc(T.missing(missing.map((n) => n.name).join(", ")))}</div>` : ""}${plan.notes.map((n) => `<div class="notes">${esc(n)}</div>`).join("")}${files || `<p>${T.noFiles}</p>`}</div>
      <div class="err" role="alert"></div><div class="acts"><button type="button" data-no>${T.cancel}</button><button type="submit">${T.install}</button></div></form>`;
    document.body.append(d);
    const ok = d.querySelector("[type=submit]");
    d.addEventListener("close", () => d.remove());
    d.querySelector("[data-no]").addEventListener("click", () => d.close());
    d.querySelector("form").addEventListener("submit", async (e) => {
      e.preventDefault();
      ok.disabled = true;
      try {
        const done = await request(`${url}${url.includes("?") ? "&" : "?"}agreed=${plan.stamp}`, data);
        d.close();
        told = esc(T.installedIt(done.installed));
        window.refreshObjects?.();
        await load();
      } catch (x) { d.querySelector(".err").textContent = x.message; ok.disabled = false; }
    });
    d.showModal();
    ok.focus();
  }

  body.addEventListener("input", (e) => { if (e.target.name in typed) typed[e.target.name] = e.target.value; });
  body.addEventListener("submit", (e) => { e.preventDefault(); check("make"); });
  body.addEventListener("change", (e) => {
    const f = "file" in e.target.dataset && e.target.files[0];
    if (!f) return;
    busy = "file";
    draw();
    install("/api/package/install", f);
  });
  body.addEventListener("click", (e) => {
    const d = e.target.closest("button")?.dataset;
    if (!d) return;
    if ("check" in d) check("check");
    if (d.use) { busy = "use"; draw(); install(`/api/package/use?name=${encodeURIComponent(d.use)}`, {}); }
  });
  load();
})();
