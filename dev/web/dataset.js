// The dataset page: what datasets there are, what they hold, and a SELECT over them.
(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT;
  let all = [], cur = decodeURIComponent(location.hash.slice(1)), end = () => {};

  $("envLabel").textContent = T.environment;
  $("list").setAttribute("aria-label", T.datasets);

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
      choose("");
      return fail(e);
    }
    const first = all.find((d) => d.name === cur) || all.find((d) => d.days.length) || all[0];
    choose(first?.name || "");
  }

  function choose(n) {
    cur = n;
    history.replaceState(null, "", n ? `#${encodeURIComponent(n)}` : location.pathname);
    $("list").innerHTML = all.map((d) => `<button data-name="${esc(d.name)}"${d.name === cur ? ' aria-current="true"' : ""}><b>${esc(d.name)}</b><small>${d.days.length ? (d.days[0] === "latest" ? "latest" : `${T.days(d.days.length)}, ${esc(d.days[0])}`) : T.noData}</small></button>`).join("");
    const d = all.find((x) => x.name === cur);
    end();
    end = () => {};
    $("result").innerHTML = "";
    if (!d) {
      $("about").innerHTML = `<p class="dim">${esc(T.noDatasets)}</p>`;
      return;
    }
    const who = (list) => list.map(([p, node]) => `${esc(p)} <span class="dim">(${esc(node)})</span>`).join(", ") || `<span class="dim">${T.nobody}</span>`;
    const facts = [[T.writtenBy, who(d.writers)], [T.readBy, who(d.readers)]];
    if (d.days.length) facts.push([T.newest, esc(d.days[0])]);
    if (d.days.length > 1) facts.push([T.dayList, esc(d.days.slice(0, 10).join(", ")) + (d.days.length > 10 ? " …" : "")]);
    facts.push([T.folder, `<code>${esc(d.folder)}</code>`]);
    if (d.parts.length) facts.push([T.parts, esc(d.parts.join(", "))]);
    $("about").innerHTML = `<dl>${facts.map(([k, v]) => `<dt>${k}</dt><dd>${v}</dd>`).join("")}</dl>
      ${d.left_behind.map(([from, n]) => `<div class="err">${T.leftBehind(n, esc(from))}</div>`).join("")}
      ${d.problem ? `<div class="err">${esc(d.problem)}</div>` : ""}
      ${d.columns.length ? `<details open><summary>${T.columns} (${d.columns.length})</summary><dl>${d.columns.map((c) => `<dt>${esc(c.name)}</dt><dd>${esc(c.type)}${c.pii ? ` <span class="dim">· ${T.personal}</span>` : ""}</dd>`).join("")}</dl></details>` : ""}`;
    const day = d.days.length && d.days[0] !== "latest" ? `\nWHERE _biz_date = '${d.days[0]}'` : "";
    const box = document.createElement("div");
    box.className = "ad-panel";
    $("result").append(box);
    // Only the first rows are read without being asked for.
    end = window.allData.panel(box, {
      from: { kind: "dataset", name: cur }, name: cur, env: env(),
      tables: all.filter((x) => x.days.length).map((x) => x.name),
      start: d.days.length ? `SELECT *\nFROM ${cur.split(".").map(name).join(".")}${day}\nLIMIT 100` : "",
    });
  }

  $("list").addEventListener("click", (e) => {
    const b = e.target.closest("button");
    if (b) choose(b.dataset.name);
  });
  $("env").addEventListener("change", load);
  addEventListener("hashchange", () => choose(decodeURIComponent(location.hash.slice(1))));
  load();
})();
