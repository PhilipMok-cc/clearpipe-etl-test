// Who may sign in to this machine and what they may do, and what everybody did. Somebody who is no
// admin only finds their own password here.
(() => {
  "use strict";

  const T = window.TEXT.users, { request } = window.sourceEditor;
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const body = document.querySelector("#body");
  const time = (s) => new Date(s * 1000).toLocaleString(LANGUAGE.locale, { dateStyle: "medium", timeStyle: "medium" });
  let me = {}, v = null, log = null, who = "", problem = "", told = "";

  // One choice for everybody, although an account can have two roles.
  const CHOICES = [["viewer", T.viewer], ["operator", T.operator], ["viewer,operator", T.both], ["builder", T.builder], ["admin", T.admin]];
  const choose = (now, more) => `<select ${more}>${CHOICES.map(([k, name]) => `<option value="${k}"${k === now ? " selected" : ""}>${esc(name)}</option>`).join("")}</select>`;
  const passwords = (id) => `<label>${esc(id ? T.newPassword : T.password)}<input name="password" type="password" autocomplete="new-password" minlength="12" required></label>`;

  const first = () => (!v.possible ? `<p>${esc(T.noHome)}</p>` : !v.here ? `<p>${esc(T.notHere)}</p>` : `<p>${esc(T.firstWhat)}</p>
    <form data-do="add" class="make"><label>${esc(T.name)}<input name="name" autocomplete="username" autocapitalize="none" spellcheck="false" required></label>${passwords()}
    <button type="submit" class="main">${esc(T.firstMake)}</button></form>`);

  function accounts() {
    const rows = v.accounts.map((a) => {
      const role = a.roles.join(","), above = ["builder", "admin"].includes(role), sees = above || a.roles.includes("viewer");
      return `<tr${a.active ? "" : ' class="off"'}><td><b>${esc(a.name)}</b></td>
        <td class="role">${choose(role, `data-role="${esc(a.name)}" aria-label="${esc(T.roleOf(a.name))}"`)}</td>
        <td><input type="checkbox" data-personal="${esc(a.name)}" aria-label="${esc(T.personalOf(a.name))}"${sees && (above || a.personal) ? " checked" : ""}${above || !sees ? " disabled" : ""}></td>
        <td class="acts"><button type="button" data-password="${esc(a.name)}">${esc(T.setPassword)}</button>${a.name === me.name ? "" : ` <button type="button" data-active="${esc(a.name)}">${esc(a.active ? T.turnOff : T.turnOn)}</button>`}</td></tr>`;
    }).join("");
    return `<div class="wide"><table><thead><tr><th>${esc(T.name)}</th><th>${esc(T.role)}</th><th>${esc(T.personal)}</th><th></th></tr></thead><tbody>${rows}</tbody></table></div>
      <p class="dim">${esc(T.personalWhat)}</p>
      <h3>${esc(T.addTitle)}</h3><form data-do="add" class="make"><label>${esc(T.name)}<input name="name" autocomplete="off" autocapitalize="none" spellcheck="false" required></label>${passwords()}
      <label>${esc(T.role)}${choose("viewer", 'name="roles"')}</label><button type="submit" class="main">${esc(T.add)}</button></form>
      <details><summary>${esc(T.rolesTitle)}</summary><dl>${[[T.viewer, T.viewerWhat], [T.operator, T.operatorWhat], [T.builder, T.builderWhat], [T.admin, T.adminWhat]].map(([a, b]) => `<dt>${esc(a)}</dt><dd>${esc(b)}</dd>`).join("")}</dl></details>`;
  }

  function records() {
    if (!log) return "";
    const rows = log.records.map(({ record: r }) => `<tr><td>${esc(time(r.at))}</td><td>${r.who ? esc(r.who) : `<span class="dim">${esc(T.unknown)}</span>`}</td><td>${esc(T.did[r.what] || r.what.replace(/^\/api\//, ""))}${r.ok ? "" : ` <span class="st bad">${esc(T.refused)}</span>`}</td>
      <td>${r.item ? `<code>${esc(r.item)}</code>` : ""}${r.note ? ` ${esc(r.note)}` : ""}</td><td>${esc(r.project)}</td><td class="dim">${esc(r.place)}</td></tr>`).join("");
    return `<article><h2>${esc(T.records)}</h2><p><label>${esc(T.of)} <select data-who><option value="">${esc(T.everybody)}</option>${v.accounts.map((a) => `<option${a.name === who ? " selected" : ""}>${esc(a.name)}</option>`).join("")}</select></label></p>
      <div class="wide"><table><thead><tr><th>${esc(T.when)}</th><th>${esc(T.who)}</th><th>${esc(T.what)}</th><th>${esc(T.item)}</th><th>${esc(T.project)}</th><th>${esc(T.from)}</th></tr></thead><tbody>${rows}</tbody></table></div>${log.more ? `<button type="button" data-older>${esc(T.older)}</button>` : ""}</article>`;
  }

  const own = () => `<article><h2>${esc(T.ownPassword)}</h2><form data-do="own" class="make"><input name="user" autocomplete="username" value="${esc(me.name)}" hidden>
    <label>${esc(T.oldPassword)}<input name="old" type="password" autocomplete="current-password" required></label>${passwords(true)}<button type="submit">${esc(T.change)}</button></form></article>`;

  function draw() {
    body.innerHTML = `${problem ? `<div class="err" role="alert">${esc(problem)}</div>` : ""}${told ? `<p role="status"><span class="st ok">${esc(told)}</span></p>` : ""}
      ${v ? `<article>${me.name ? accounts() : first()}</article>` : ""}${me.name ? own() : ""}${v && me.name ? records() : ""}`;
  }
  const more = (before) => request(`/api/records?who=${encodeURIComponent(who)}${before ? `&before=${before}` : ""}`);
  async function load() {
    try {
      me = await request("/api/me");
      if (!me.name || me.admin) v = await request("/api/accounts");
      if (me.admin) log = await more();
    } catch (e) { problem = e.message; }
    draw();
  }
  async function change(what, then) {
    problem = told = "";
    try {
      const x = await request("/api/accounts", what);
      if (!me.name) return location.reload(); // the first account: signed in with it
      v = x;
      told = then || T.saved;
      log = await more();
    } catch (e) { problem = e.message; }
    draw();
  }

  body.addEventListener("submit", async (e) => {
    e.preventDefault();
    const f = Object.fromEntries(new FormData(e.target));
    if (e.target.dataset.do === "add") return change({ do: "add", name: f.name, password: f.password, roles: (f.roles || "admin").split(",") }, T.added(f.name));
    problem = told = "";
    try {
      await request("/api/password", { old: f.old, new: f.password });
      told = T.saved;
    } catch (x) { problem = x.message; }
    draw();
  });
  body.addEventListener("change", async (e) => {
    const d = e.target.dataset;
    if (d.role) change({ do: "roles", name: d.role, roles: e.target.value.split(",") });
    if (d.personal) change({ do: "personal", name: d.personal, on: e.target.checked });
    if ("who" in d) {
      who = e.target.value;
      try { log = await more(); } catch (x) { problem = x.message; }
      draw();
    }
  });
  body.addEventListener("click", async (e) => {
    const b = e.target.closest("button"), d = b?.dataset;
    if (!d) return;
    if (d.active) {
      const on = v.accounts.find((a) => a.name === d.active).active;
      if (!on || confirm(T.askOff(d.active))) change({ do: "active", name: d.active, on: !on });
    }
    if (d.password) {
      const at = document.createElement("dialog");
      at.className = "cp-ask";
      at.innerHTML = `<form method="dialog"><h2>${esc(T.passwordOf(d.password))}</h2>${passwords(true)}<div class="acts"><button type="button" data-no>${esc(T.cancel)}</button><button type="submit">${esc(T.change)}</button></div></form>`;
      document.body.append(at);
      at.addEventListener("close", () => at.remove());
      at.querySelector("[data-no]").addEventListener("click", () => at.close());
      at.querySelector("form").addEventListener("submit", () => change({ do: "password", name: d.password, password: at.querySelector("input").value }));
      at.showModal();
    }
    if ("older" in d) {
      try {
        const x = await more(log.records.at(-1).id);
        log = { more: x.more, records: [...log.records, ...x.records] };
      } catch (x) { problem = x.message; }
      draw();
    }
  });
  load();
})();
