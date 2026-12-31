// The dataset page: what datasets there are, what they hold, and a SELECT over them.
(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT;
  let all = [], cur = decodeURIComponent(location.hash.slice(1)), running = "";

  $("envLabel").textContent = T.environment;
  $("list").setAttribute("aria-label", T.datasets);
  $("sqlLabel").textContent = T.sql;
  $("run").textContent = T.run;
  $("stop").textContent = T.stop;
  $("limits").textContent = T.limits;

  async function api(path, body) {
    let r;
    try {
      r = await fetch(path, body ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : {});
    } catch {
      throw new Error(T.offline);
    }
    const v = reply(await r.json().catch(() => ({ error: `HTTP ${r.status}` })));
    if (!r.ok) throw new Error(v.error);
    return v;
  }
  const env = () => $("env").value.trim() || "dev";
  const fail = (e) => ($("result").innerHTML = `<div class="err" role="alert">${esc(e.message)}</div>`);
  const name = (n) => (/^[a-z_][a-z0-9_]*$/.test(n) ? n : `"${n.replaceAll('"', '""')}"`);

  async function load() {
    const asked = env();
    try {
      const found = await api(`/api/datasets?env=${encodeURIComponent(asked)}`);
      if (asked !== env()) return;
      all = found;
    } catch (e) {
      all = [];
      fail(e);
    }
    const first = all.find((d) => d.name === cur) || all.find((d) => d.days.length) || all[0];
    choose(first?.name || "");
  }

  function choose(n) {
    cur = n;
    history.replaceState(null, "", n ? `#${encodeURIComponent(n)}` : location.pathname);
    $("list").innerHTML = all.map((d) => `<button data-name="${esc(d.name)}"${d.name === cur ? ' aria-current="true"' : ""}><b>${esc(d.name)}</b><small>${d.days.length ? (d.days[0] === "latest" ? "latest" : `${T.days(d.days.length)}, ${esc(d.days[0])}`) : T.noData}</small></button>`).join("");
    const d = all.find((x) => x.name === cur);
    if (!d) {
      $("about").innerHTML = `<p class="dim">${esc(T.noDatasets)}</p>`;
      return;
    }
    const who = (list) => list.map(([p, node]) => `${esc(p)} <span class="dim">(${esc(node)})</span>`).join(", ") || `<span class="dim">${T.nobody}</span>`;
    const facts = [[T.writtenBy, who(d.writers)], [T.readBy, who(d.readers)]];
    if (d.days.length) facts.push([T.newest, esc(d.days[0])]);
    if (d.days.length > 1) facts.push([T.dayList, esc(d.days.slice(0, 10).join(", ")) + (d.days.length > 10 ? " …" : "")]);
    if (d.parts.length) facts.push([T.parts, esc(d.parts.join(", "))]);
    $("about").innerHTML = `<dl>${facts.map(([k, v]) => `<dt>${k}</dt><dd>${v}</dd>`).join("")}</dl>
      ${d.problem ? `<div class="err">${esc(d.problem)}</div>` : ""}
      ${d.columns.length ? `<details open><summary>${T.columns} (${d.columns.length})</summary><dl>${d.columns.map((c) => `<dt>${esc(c.name)}</dt><dd>${esc(c.type)}${c.pii ? ` <span class="dim">· ${T.personal}</span>` : ""}</dd>`).join("")}</dl></details>` : ""}`;
    if (d.days.length) {
      const day = d.days[0] === "latest" ? "" : `\nWHERE _biz_date = '${d.days[0]}'`;
      $("sql").value = `SELECT *\nFROM ${cur.split(".").map(name).join(".")}${day}\nLIMIT 100`;
      run();
    } else {
      $("sql").value = "";
      $("result").innerHTML = "";
    }
  }

  async function run() {
    const sql = $("sql").value.trim();
    if (!sql) return;
    // A newer question replaces the one that is running.
    const before = running, id = (running = crypto.randomUUID?.() || String(Math.random()));
    $("stop").hidden = false;
    $("result").innerHTML = `<p class="dim">${T.running}</p>`;
    try {
      if (before) await api("/api/dataset/stop", { id: before });
      let v;
      for (let tries = 0; ; tries++) {
        try {
          v = await api("/api/dataset/query", { sql, env: env(), id });
          break;
        } catch (e) {
          if (!before || tries > 5 || running !== id || !e.message.startsWith("another query")) throw e;
          await new Promise((r) => setTimeout(r, 200));
        }
      }
      if (running === id) show(v);
    } catch (e) {
      if (running === id) fail(e);
    }
    if (running === id) {
      running = "";
      $("stop").hidden = true;
    }
  }

  function show(v) {
    const number = v.columns.map(([, t]) => /^(decimal|int|double|float|bigint|smallint)/i.test(t));
    const cell = (c, i) => (c === null ? `<td class="null${number[i] ? " n" : ""}">${T.empty}</td>` : `<td${number[i] ? ' class="n"' : ""} title="${esc(c)}">${esc(c)}</td>`);
    $("result").innerHTML = `${v.notes.map((n) => `<p class="dim">${esc(n)}</p>`).join("")}
      <p>${v.more ? T.firstRows(v.rows.length) : T.rows(v.rows.length)}</p>
      <div class="wide" tabindex="0"><table><thead><tr>${v.columns.map(([n, t]) => `<th scope="col">${esc(n)}<small>${esc(t)}</small></th>`).join("")}</tr></thead>
      <tbody>${v.rows.map((r) => `<tr>${r.map(cell).join("")}</tr>`).join("")}</tbody></table></div>`;
  }

  $("list").addEventListener("click", (e) => {
    const b = e.target.closest("button");
    if (b) choose(b.dataset.name);
  });
  $("run").addEventListener("click", run);
  $("stop").addEventListener("click", () => api("/api/dataset/stop", { id: running }).catch(fail));
  $("sql").addEventListener("keydown", (e) => {
    if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
      e.preventDefault();
      run();
    }
  });
  $("env").addEventListener("change", load);
  addEventListener("hashchange", () => choose(decodeURIComponent(location.hash.slice(1))));
  load();
})();
