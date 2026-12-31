// One connection: a line for each setting, a column for each environment.
(() => {
  "use strict";

  const body = document.getElementById("body");
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.connection, P = window.TEXT.params, { request } = window.sourceEditor;
  const id = () => decodeURIComponent(location.hash.slice(1));
  const DB = ["postgres", "mysql", "mariadb", "sqlserver", "oracle", "db2"];
  const PORT = { postgres: 5432, mysql: 3306, mariadb: 3306, sqlserver: 1433, oracle: 1521, db2: 50000, sftp: 22 };
  const HAS = {
    db: ["host", "port", "database", "user", "password_env", "tls", "ca_file"],
    s3: ["bucket", "region", "endpoint", "user", "password_env", "tls", "ca_file"],
    sftp: ["host", "port", "user", "password_env", "host_key", "key_file"],
    http: ["url", "auth", "user", "password_env", "auth_header", "token_url", "scope", "headers", "tls", "ca_file"],
    kafka: ["brokers", "auth", "user", "password_env", "tls", "ca_file", "cert_file", "key_file", "registry", "registry_user", "registry_password_env"],
  };
  const NEED = ["host", "database", "bucket", "url", "brokers"];
  const KIND = { port: "number", tls: "bool", headers: "pairs" };
  const options = (k, type) => (k === "auth" ? (type === "http" ? ["none", "basic", "bearer", "header", "oauth2"] : ["scram-sha-512", "scram-sha-256", "plain"]).map((x) => [x, x]) : undefined);
  let tried = null, trying = false;

  // Where the password is, and a place to type it. It is kept encrypted on this machine and is
  // never shown again. An environment variable comes first, so then there is nothing to type.
  function password(s, dirty) {
    const name = `<code>${esc(s.name)}</code>`, kept = s.at === "kept";
    if (s.at === "env") return `<div class="dim">${T.secretSet(name)}</div>`;
    return `<form class="secret ${kept ? "" : "notes"}" data-password><p>${kept ? T.kept : T.noPassword}</p>
      <div class="row"><input type="password" name="password" autocomplete="new-password" aria-label="${T.password}" placeholder="${kept ? T.another : T.password}"${dirty ? " disabled" : ""}><button${dirty ? " disabled" : ""}>${T.keep}</button>${kept ? `<button type="button" data-forget${dirty ? " disabled" : ""}>${T.forget}</button>` : ""}${dirty ? `<span class="dim">${T.saveFirst}</span>` : ""}</div>
      <div class="err" role="alert"></div><p class="dim">${T.keptHow(name)}</p></form>`;
  }

  /** From which environment a setting comes, for one that does not have it itself. */
  function given(G, env, key) {
    const seen = new Set([env]);
    for (let e = G.get(env, "extends"); typeof e === "string" && !seen.has(e); e = G.get(e, "extends")) {
      const v = G.get(e, id(), key);
      if (v !== undefined && v !== null) return { from: e, value: v };
      seen.add(e);
    }
    return null;
  }
  const typeIn = (G, env) => G.get(env, id(), "type") || given(G, env, "type")?.value;

  const G = window.configGrid(body, "connections.toml", (G) => {
    const name = id();
    if (!name) return `<p class="dim">${T.choose}</p>`;
    const envs = G.envs(), used = [...new Set(envs.map((e) => typeIn(G, e)).filter(Boolean))];
    const keys = [...new Set(used.flatMap((t) => HAS[DB.includes(t) ? "db" : t] || []))];
    const secret = G.D.secrets?.[name], now = G.D.env;
    const head = envs.map((e) => {
      const from = envs.filter((o) => o !== e).map((o) => [o, o]);
      return `<th><div class="env-name">${esc(e)}${e === now ? ` <span class="st run">${P.now}</span>` : ""}</div>${from.length ? `<label>${P.rest}${G.cell([e, "extends"], { options: from }, P.nowhere, `${P.rest} (${e})`)}</label>` : ""}</th>`;
    }).join("");
    const cell = (e, k) => {
      const type = typeIn(G, e), own = G.get(e, name, k), g = own === undefined || own === null ? given(G, e, k) : null;
      const usual = !type ? "" : k === "port" ? PORT[type] : k === "password_env" ? `${name.replaceAll("-", "_").toUpperCase()}_PASSWORD` : k === "tls" ? T.automatic : NEED.includes(k) || (k === "user" && (DB.includes(type) || type === "sftp")) ? T.needed : k === "headers" ? T.headersHint : "";
      const kind = k === "type" ? { options: Object.entries(T.types) } : { kind: KIND[k], options: options(k, type) };
      return `<td>${G.cell([e, name, k], kind, g ? (k === "type" && T.types[g.value]) || (KIND[k] === "bool" ? (g.value ? window.TEXT.grid.yes : window.TEXT.grid.no) : window.configGrid.show(KIND[k], g.value)) : usual || (k === "type" ? T.notHere : ""), `${T.fields[k]}, ${e}`)}${g ? `<small>${esc(P.from(g.from))}</small>` : ""}</td>`;
    };
    const line = (k) => `<tr><td>${esc(T.fields[k])}${T.hints[k] ? `<small>${esc(T.hints[k])}</small>` : ""}</td>${envs.map((e) => cell(e, k)).join("")}</tr>`;
    const here = typeIn(G, now);
    return `<p class="dim">${T.what}</p>${G.D.error ? `<div class="err" role="alert">${esc(G.D.error)}</div>` : ""}
      ${here && secret ? password(secret, G.dirty()) : ""}
      <div class="wide grid-edit params conn"><table><thead><tr><th></th>${head}</tr></thead><tbody>${["type", ...keys].map(line).join("")}</tbody></table></div>
      ${G.addEnv()}${G.buttons()}
      ${here ? `<h3>${T.tryTitle(esc(now))}</h3><div class="row"><button type="button" data-try${trying || G.dirty() ? " disabled" : ""}>${trying ? T.trying : T.tryIt}</button>${G.dirty() ? `<span class="dim">${T.saveFirst}</span>` : tried ? `<span class="${tried.ok ? "st ok" : "err"}" role="status">${esc(tried.ok ? T.works : tried.error)}</span>` : `<span class="dim">${T.tryWhat}</span>`}</div>` : ""}
      <p class="dim">${P.file} <code>connections.toml</code></p>`;
  });
  // A new one is only written once it is complete, so its kind arrives in the address.
  G.start = () => {
    const kind = new URLSearchParams(location.search).get("new");
    if (kind && T.types[kind] && id() && !G.envs().some((e) => G.get(e, id()))) G.set([G.D.env, id(), "type"], kind);
  };
  G.saved = () => { tried = null; if (location.search) history.replaceState(null, "", `/connection${location.hash}`); };

  body.addEventListener("click", async (e) => {
    if (!e.target.closest("[data-try]")) return;
    const name = id();
    trying = true;
    tried = null;
    G.draw();
    try { await request("/api/connection/try", { id: name }); tried = { ok: true }; } catch (x) { tried = { error: x.message }; }
    trying = false;
    if (name === id()) G.draw();
  });
  async function send(form, what) {
    const err = form.querySelector(".err");
    err.textContent = "";
    try {
      await request("/api/connection/password", { id: id(), password: what });
      tried = null;
      await G.load();
    } catch (x) { err.textContent = x.message; }
  }
  body.addEventListener("submit", (e) => {
    if (!e.target.matches("[data-password]")) return;
    e.preventDefault();
    const typed = e.target.elements.password;
    if (typed.value) send(e.target, typed.value); else typed.focus();
  });
  body.addEventListener("click", (e) => {
    const b = e.target.closest("[data-forget]");
    if (b && confirm(T.forgetSure)) send(b.closest("form"), null);
  });
  addEventListener("hashchange", () => { tried = null; G.load(); });
  G.load();
})();
