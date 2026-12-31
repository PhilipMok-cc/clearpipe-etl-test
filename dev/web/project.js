// The settings of the project, clearpipe.toml.
(() => {
  "use strict";

  const body = document.getElementById("body");
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.project, P = window.TEXT.params;
  const CARE = [["alert", "list"], ["retry", "number"], ["timeout", "text"]];
  const calendars = () => (window.projectItems?.() || []).filter((x) => x.kind === "calendar").map((x) => [x.id, x.title ? `${x.id} (${x.title})` : x.id]);
  const GROUPS = () => [
    ["results", [["defaults", "timezone"], ["defaults", "calendar", { options: calendars() }], ["defaults", "nullable", { kind: "bool" }], ["defaults", "unmapped", { options: ["drop", "passthrough", "error"].map((x) => [x, T.unmapped[x]]) }], ["defaults", "pii_propagation", { kind: "bool" }]]],
    ["dataset", [["dataset", "dir"], ["dataset", "keep"]]],
    ["mail", [["mail", "server"], ["mail", "from"], ["mail", "user"]]],
    ["scheduler", [["scheduler", "max_jobs", { kind: "number" }], ["scheduler", "job_memory_mb", { kind: "number" }], ["scheduler", "public_url"], ["scheduler", "workers"]]],
    ["service", [["service", "address"], ["service", "cert"], ["service", "key"], ["service", "plain_http", { kind: "bool" }], ["service", "memory_mb", { kind: "number" }], ["service", "workers"]]],
  ];

  const G = window.configGrid(body, "clearpipe.toml", (G) => {
    const envs = G.envs(), all = (k) => G.get("defaults", k);
    const line = ([k, kind]) => {
      const f = T.fields[`defaults.${k}`], usual = all(k), none = usual === undefined || usual === null;
      return `<tr><td>${esc(f.label)}<small>${esc(f.hint)}</small></td><td>${G.cell(["defaults", k], { kind }, f.usual, f.label)}</td>${envs.map((e) => {
        const own = G.get("defaults", e, k);
        return `<td>${G.cell(["defaults", e, k], { kind }, none ? f.usual : window.configGrid.show(kind, usual), `${f.label}, ${e}`)}${!none && (own === undefined || own === null) ? `<small>${T.fromAll}</small>` : ""}</td>`;
      }).join("")}</tr>`;
    };
    const field = ([part, key, f = {}]) => {
      const t = T.fields[`${part}.${key}`];
      return `<label class="set-line"><span>${esc(t.label)}</span>${G.cell([part, key], f, t.usual, t.label)}<small>${esc(t.hint || "")}</small></label>`;
    };
    return `${G.D.error ? `<div class="err" role="alert">${esc(G.D.error)}</div>` : ""}<p class="dim">${T.what}</p>
      <h3>${T.groups.care}</h3><p class="dim">${T.about.care}</p>
      <div class="wide grid-edit params conn"><table><thead><tr><th></th><th><div class="env-name">${T.every}</div></th>${envs.map((e) => `<th><div class="env-name">${esc(e)}${e === G.D.env ? ` <span class="st run">${P.now}</span>` : ""}</div></th>`).join("")}</tr></thead><tbody>${CARE.map(line).join("")}</tbody></table></div>${G.addEnv()}
      ${GROUPS().map(([g, list]) => `<h3>${T.groups[g]}</h3>${T.about[g] ? `<p class="dim">${T.about[g]}</p>` : ""}<div class="set-lines">${list.map(field).join("")}</div>`).join("")}
      ${G.buttons()}<p class="dim">${P.file} <code>clearpipe.toml</code></p>`;
  });
  G.load();
})();
