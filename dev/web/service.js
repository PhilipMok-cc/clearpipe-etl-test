// The service page: which services are on, how many calls they get and what went wrong.
(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const STATE = { ready: tx`Running`, stale: tx`Running, but cannot update`, earlier: tx`Running an earlier version`, loading: tx`Loading`, failed: tx`Cannot start`, stuck: tx`Paused, trying again`, part: tx`Running on some machines`, lost: tx`No Worker is connected`, waiting: tx`On, waits for the service program`, off: tx`Off` };
  const CODE = {
    no_key: tx`No key`, wrong_key: tx`Wrong key`, invalid_json: tx`Not JSON`, invalid_xml: tx`Not valid XML or SOAP`, not_understood: tx`A SOAP header that is not supported`, invalid_avro: tx`Not valid Avro`, does_not_fit: tx`The result does not fit the Avro of the topic`, invalid_body: tx`Wrong form`, unknown_input: tx`An unknown input`,
    missing_input: tx`An input is missing`, unknown_column: tx`An unknown column`, missing_column: tx`A column is missing`, missing_value: tx`A required column is empty`, invalid_value: tx`A column has a wrong value`,
    refused_by_rules: tx`A check of the pipeline did not pass`, busy: tx`Too busy`, timeout: tx`Took too long`, unavailable: tx`Database or network cannot be reached`, no_worker: tx`No machine can run it`, failed: tx`The service failed`, starting: tx`Not ready yet`,
    too_large: tx`Too large`, slow_body: tx`Sent too slowly`, broken_body: tx`Broken off while sending`, wrong_method: tx`Use POST`,
  };
  let all = null, one = null, cur = decodeURIComponent(location.hash.slice(1)), busy = false;

  async function api(path, body) {
    const r = await fetch(path, body ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : {});
    const v = reply(await r.json().catch(() => ({ error: tx`The server gave a wrong reply` })));
    if (!r.ok) throw new Error(v.error || `HTTP ${r.status}`);
    return v;
  }
  function say(t) {
    $("toast").textContent = t;
    $("toast").classList.add("on");
    clearTimeout(say.t);
    say.t = setTimeout(() => $("toast").classList.remove("on"), 4500);
  }
  const stateOf = (s) => (s.state === "ready" && s.message ? "stale" : s.state === "ready" && s.changed ? "earlier" : s.state);
  const zone = () => (all?.timezone ? { timeZone: all.timezone } : {});
  const time = (ms) => (ms ? new Date(ms).toLocaleString(LANGUAGE.locale, { ...zone(), month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false }) : "");
  const ms = (v) => (v == null ? "–" : `${v} ms`);

  async function load() {
    try {
      const v = await api("/api/services");
      if (!v.services.some((s) => s.id === cur)) cur = v.services[0]?.id || "";
      const at = cur, d = cur ? await api(`/api/service?id=${encodeURIComponent(cur)}`) : null;
      if (at !== cur) return;
      if (load.down) say(tx`Connected again`);
      load.down = false;
      const same = JSON.stringify([all, one]) === JSON.stringify([v, d]);
      [all, one] = [v, d];
      if (!same) draw();
    } catch (e) {
      if (!load.down) say(e instanceof TypeError ? tx`ClearPipe cannot be reached. Trying again` : e.message);
      load.down = true;
    }
  }

  function draw() {
    const away = all.timezone && all.timezone !== Intl.DateTimeFormat().resolvedOptions().timeZone;
    $("env").textContent = (away ? `${tx`Times in ${all.timezone}`} · ` : "") + (all.process ? tx`Address ${all.process.address}` : tx`The service program is not running`);
    if (!all.services.length) {
      $("about").innerHTML = `<h2>${tx`No services yet`}</h2><p class="dim">${tx`Add a <code>.svc.md</code> file in <code>services/</code> and it is shown here. How to write it is in docs/SERVICES.md.`}</p>`;
      return;
    }
    if (editing) return;
    $("about").innerHTML = (all.problem ? `<div class="err">${esc(all.problem)}</div>` : "") + (build() ? setup(one) : detail(one));
    $("how").innerHTML = build() && one.service.from === "api" ? how(one) : "";
    drawMap();
  }

  // Build shows how a service is set up, Monitor how it does.
  const build = () => new URLSearchParams(location.search).get("m") === "build";
  let mapped = "", own = false, editing = false;
  function drawMap() {
    const is = build() && one.interface && one.map ? JSON.stringify([one.service.id, one.map, one.interface]) : "";
    // Not while someone works on it: a change of the file elsewhere waits until then.
    if (is === mapped || (is && mapped.startsWith(`["${one.service.id}"`) && window.unsaved?.())) return;
    mapped = is;
    // Saved here: the editor already shows it, with the example that was pasted.
    if (own) { own = false; return; }
    window.unsaved = null;
    $("map").innerHTML = "";
    if (is) window.inputMap($("map"), one, api, () => { own = true; load(); });
  }
  function setup(d) {
    const issues = d.issues, f = d.files, t = d.topics, code = (x) => `<code>${esc(x)}</code>`, avro = (x) => (x.avro ? tx` (Avro)` : "");
    const facts = [
      [tx`Callers`, (d.callers || []).map(code).join(tx`, `)], [tx`Time limit`, d.timeout ? tx`${d.timeout} s` : ""],
      f && [tx`Waits for files in`, f.places.map(code).join(`<br>`)], f && [tx`Signals when received`, f.notify.map(esc).join(tx`, `) || tx`not set`],
      t && [tx`Reads`, code(t.read) + avro(t)], t && [tx`What it cannot handle goes to`, code(t.bad)], t && [tx`Consumer group`, code(t.group)],
      t && [tx`Writes`, t.send.map((x) => tx`${code(x.output)} goes to ${code(x.topic)}${avro(x)}${x.key ? tx`, the key is ${code(x.key)}` : ""}`).join(`<br>`) || tx`Writes only to the database`],
    ].filter((x) => x && x[1]);
    const F = window.TEXT.file;
    return `<div class="cp-acts"><button type="button" data-edit="settings">${F.settings}</button><button type="button" data-edit="text">${F.editFile}</button></div>
      ${issues.length ? `<div class="err">${esc(issues.join("\n"))}</div>` : ""}<div class="wide"><table>${facts.map(([k, v]) => `<tr><th scope="row">${k}</th><td>${v}</td></tr>`).join("")}</table></div>`;
  }

  function detail(d) {
    const s = d.service, st = stateOf(s), x = s.status || {};
    const issues = [...d.issues, ...(d.keys ? [message(d.keys)] : [])];
    const facts = [
      [d.files ? tx`Pipeline` : tx`Rules`, s.pipe && `<a class="open" style="color:#7dd3fc" href="/?file=${encodeURIComponent(s.pipe)}">${esc(s.pipe)}</a>`],
      [tx`Version`, esc(x.version)], [tx`Business date`, esc(x.biz_date)], [tx`Loaded at`, time(x.loaded_at)],
      [tx`Reference data`, x.loaded_at && !d.files ? tx`${x.shared_rows.toLocaleString(LANGUAGE.locale)} rows` : ""],
      [tx`Callers`, (d.callers || []).map((c) => `<code>${esc(c)}</code>`).join(tx`, `)], [tx`Time limit`, d.timeout ? tx`${d.timeout} s` : ""],
    ].filter(([, v]) => v);
    const wrong = !s.on && issues.length ? issues.join("\n") : s.message || (s.on && s.state !== "ready" ? issues.join("\n") : "");
    return `<div class="top"><h2>${esc(s.name)}</h2><span class="st ${st}">${STATE[st] || esc(st)}</span>
        <button data-switch="${s.on ? "off" : "on"}" class="${s.on ? "" : "main"}" ${busy || (!s.on && issues.length) ? "disabled" : ""}>${s.on ? tx`Turn off` : tx`Turn on`}</button></div>
      ${s.changed ? `<div class="held">${tx`The design has changed since this version was loaded. The service keeps the earlier version and the data it has until you choose the new one.`} <button data-use class="main" ${busy || issues.length ? "disabled" : ""}>${tx`Use the new version`}</button></div>` : ""}
      ${wrong ? `<div class="err">${esc(wrong)}</div>` : ""}
      ${s.places.length ? `<h3>${tx`Machines`}</h3><div class="wide"><table>${s.places.map((p) => `<tr><th scope="row">${esc(p.worker)}</th><td><span class="st ${stateOf(p)}">${STATE[stateOf(p)] || esc(p.state)}</span></td></tr>`).join("")}</table></div>` : ""}
      ${d.files ? arrivals(d, facts) : d.topics ? messages(d, facts) : calls(d, facts)}`;
  }

  const table = (facts) => `<h3>${tx`Data`}</h3><div class="wide"><table>${facts.map(([k, v]) => `<tr><th scope="row">${k}</th><td>${v}</td></tr>`).join("")}</table></div>`;

  // A service that takes files.
  const LOAD = { queued: tx`In the queue`, running: tx`Loading`, done: tx`Loaded`, failed: tx`Failed` };
  const LOAD_ST = { queued: "waiting", running: "loading", done: "ready", failed: "failed" };
  const KIND = { corrected: tx`Corrected`, again: tx`Load again` };
  function arrivals(d, facts) {
    const s = d.service, f = d.files;
    const list = (title, rows) => (rows.length ? `<h3>${title}</h3><div class="wide"><table>${rows.map(([a, b]) => `<tr><td><code>${esc(a)}</code></td><td>${esc(b)}</td></tr>`).join("")}</table></div>` : "");
    const names = (l) => l.files.map((x) => `<code title="${esc(x.path)}">${esc(x.path.split("/").pop())}</code>`).join(`<br>`);
    const again = (l) => (l.state === "done" || l.state === "failed" ? `<button data-load="${esc(l.label)}" ${busy ? "disabled" : ""}>${tx`Load again`}</button>` : "");
    const why = (l) => (!l.reason ? "" : l.state === "failed" || l.state === "queued" ? `<div class="err">${esc(l.reason)}</div>` : `<div class="dim err">${tx`Warning: ${esc(l.reason)}`}</div>`);
    const latest = new Set(), seen = new Set();
    for (const l of f.loads) if (!seen.has(l.label)) { seen.add(l.label); latest.add(l.id); }
    const rows = f.loads.map((l) => `<tr><td>${time(l.ended_at || l.started_at || l.created_at)}</td><td>${names(l)}</td><td style="white-space:nowrap">${esc(l.params.biz_date || "")}</td>
        <td><span class="st ${LOAD_ST[l.state]}">${LOAD[l.state] || esc(l.state)}${KIND[l.kind] ? tx`(${KIND[l.kind]})` : ""}</span>${why(l)}</td>
        <td style="text-align:end">${l.rows == null ? "" : l.rows.toLocaleString(LANGUAGE.locale)}</td><td>${latest.has(l.id) ? again(l) : ""}</td></tr>`);
    return `<div class="nums"><div>${tx`<b>${s.loaded}</b>loads (24 hours)`}</div><div>${tx`<b>${s.not_loaded}</b>failed`}</div><div>${tx`<b>${s.to_load}</b>not finished`}</div></div>
      ${list(tx`Waiting`, f.waiting)}
      ${list(tx`Files that were not handled`, f.strange.map(([p, w]) => [p.split("/").pop(), w]))}
      <h3>${tx`Files received`}</h3>${rows.length ? `<div class="wide"><table><tr><th>${tx`Time`}</th><th>${tx`File`}</th><th>${tx`Business date`}</th><th>${tx`Result`}</th><th>${tx`Rows written`}</th><th></th></tr>${rows.join("")}</table></div>`
        : `<p class="dim">${tx`No files yet. Files that were in the folder before it was turned on are not loaded by themselves.`}</p>`}
      ${table([[tx`Waits for files in`, f.places.map((p) => `<code>${esc(p)}</code>`).join(`<br>`)], [tx`Signals when received`, f.notify.map(esc).join(tx`, `) || tx`not set`], ...facts])}`;
  }

  // A service that reads messages.
  function messages(d, facts) {
    const s = d.service, t = d.topics, code = (x) => `<code>${esc(x)}</code>`, avro = (x) => (x.avro ? tx` (Avro)` : "");
    const bad = d.minutes.reduce((n, m) => n + m.refused, 0);
    return `<div class="nums"><div>${tx`<b>${s.calls.toLocaleString(LANGUAGE.locale)}</b>messages (60 minutes)`}</div><div>${tx`<b>${bad.toLocaleString(LANGUAGE.locale)}</b>could not be handled`}</div>
        <div>${tx`<b>${s.behind == null ? "–" : s.behind.toLocaleString(LANGUAGE.locale)}</b>waiting`}</div><div>${tx`<b>${ms(s.ms_95)}</b>95% are read and written within this time`}</div></div>
      ${chart(d, tx`messages`)}
      ${table([[tx`Reads`, code(t.read) + avro(t)], [tx`Writes`, t.send.map((x) => tx`${code(x.output)} goes to ${code(x.topic)}${avro(x)}${x.key ? tx`, the key is ${code(x.key)}` : ""}`).join(`<br>`) || tx`Writes only to the database`],
        [tx`What it cannot handle goes to`, code(t.bad)], [tx`Consumer group`, code(t.group)], ...facts])}
      <h3>${tx`Messages that could not be handled lately`}</h3>${d.problems.length ? `<div class="wide"><table><tr><th>${tx`Time`}</th><th>${tx`Reason`}</th><th>${tx`Partition / offset`}</th></tr>${d.problems.map((p) =>
        `<tr><td>${time(p.at)}</td><td>${esc(CODE[p.code] || p.code)}${p.detail ? `<br><span class="dim">${esc(p.detail)}</span>` : ""}</td><td>${code(p.request)}</td></tr>`).join("")}</table></div>`
        : `<p class="dim">${tx`None.`}</p>`}`;
  }

  function calls(d, facts) {
    const s = d.service;
    return `      <div class="nums">
        <div>${tx`<b>${s.calls}</b>calls (60 minutes)`}</div><div>${tx`<b>${s.failed}</b>failed`}</div>
        <div>${tx`<b>${ms(s.ms_middle)}</b>half of the calls are within this time`}</div><div>${tx`<b>${ms(s.ms_95)}</b>95% are within this time`}</div></div>
      ${chart(d)}
      ${table(facts)}
      <h3>${tx`Recent problems`}</h3>${d.problems.length ? `<div class="wide"><table><tr><th>${tx`Time`}</th><th>${tx`State`}</th><th>${tx`Problem`}</th><th>${tx`Callers`}</th><th>${tx`Call number`}</th></tr>${d.problems.map((p) =>
        `<tr><td>${time(p.at)}</td><td>${p.status}</td><td>${esc(CODE[p.code] || p.code)}${p.detail ? `<br><span class="dim">${esc(p.detail)}</span>` : ""}</td><td><code>${esc(p.caller || tx`Unknown`)}</code></td><td><code>${esc(p.request)}</code></td></tr>`).join("")}</table></div>`
        : `<p class="dim">${tx`No problems.`}</p>`}`;
  }

  // Calls in each of the last 60 minutes: good ones below, the others on top.
  function chart(d, what = tx`calls`) {
    const by = new Map(d.minutes.map((m) => [m.minute, m]));
    const total = (m) => m.ok + m.refused + m.failed + m.busy;
    const top = Math.max(1, ...d.minutes.map(total));
    if (!d.minutes.length) return `<p class="dim">${tx`No ${what} in the last 60 minutes.`}</p>`;
    let bars = "";
    for (let i = 0; i < 60; i++) {
      const m = by.get(d.from + i);
      if (!m) continue;
      let y = 100;
      const at = new Date((d.from + i) * 60000).toLocaleTimeString(LANGUAGE.locale, { ...zone(), hour: "2-digit", minute: "2-digit", hour12: false });
      const part = (n, fill) => {
        if (!n) return "";
        const h = Math.max(1.5, (n / top) * 100);
        y -= h;
        return `<rect x="${i * 10 + 1}" y="${y}" width="8" height="${h}" fill="${fill}"/>`;
      };
      bars += `<g><title>${tx`${at}: ${m.ok} succeeded, ${m.refused} with bad data, ${m.failed + m.busy} failed or too busy; 95% within ${m.ms_95} ms`}</title>${part(m.ok, "#34d399")}${part(m.refused, "#fbbf24")}${part(m.failed + m.busy, "#fb7185")}</g>`;
    }
    return `<svg id="chart" viewBox="0 0 600 101" preserveAspectRatio="none" role="img" aria-label="${tx`Each minute of the last 60 minutes, at most ${top} ${what}`}">${bars}<line x1="0" x2="600" y1="100.5" y2="100.5" stroke="#2f3e5c"/></svg>
      <div><span class="key"><i style="background:#34d399"></i>${tx`Succeeded`}</span><span class="key"><i style="background:#fbbf24"></i>${tx`Bad data`}</span><span class="key"><i style="background:#fb7185"></i>${tx`Failed or too busy`}</span><span class="key">${tx`At most ${top} ${what} in a minute`}</span></div>`;
  }

  function how(d) {
    if (!d.interface) return "";
    const sample = (v) => {
      if (Array.isArray(v)) return v.map(sample);
      if (v && typeof v === "object") return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, sample(x)]));
      return { string: tx`Text`, int64: 1, decimal: "12.50", double: 0.05, boolean: true, date: "2026-12-31", timestamp: "2026-12-31T23:59:59" }[v.split(/[(!? ]/)[0]] ?? tx`Text`;
    };
    const body = sample(d.interface.body);
    const address = all.process?.address || all.address || "";
    return `<h3>${tx`How to call it`}</h3><pre>${tx`POST ${esc(address)}/service/${esc(d.service.id)}
Authorization: Bearer &lt;key&gt;

${esc(JSON.stringify(body, null, 2))}`}</pre>
      <p class="dim">${tx`The same address takes XML, plain or in a SOAP envelope, and answers in the same form. The name of the outermost element is free.`}</p><pre>${esc(window.bodyAsXml(body))}</pre>`;
  }

  async function edit(how) {
    if (window.unsaved?.() && !confirm(window.TEXT.file.leave)) return;
    window.unsaved = null;
    editing = true;
    for (const x of ["about", "map", "how"]) $(x).innerHTML = "";
    mapped = "";
    await window.sourceEditor.open($("edit"), "service", `services/${cur}.svc.md`, how, () => { stopEdit(); load().then(draw); });
  }
  function stopEdit() {
    editing = false;
    $("edit").innerHTML = "";
  }
  document.addEventListener("click", async (e) => {
    const change = e.target.closest("[data-edit]");
    if (change) return edit(change.dataset.edit);
    const flip = e.target.closest("[data-switch]"), more = e.target.closest("[data-load]");
    if (e.target.closest("[data-use]") && !busy) {
      busy = true;
      try {
        await api("/api/service/use", { id: cur });
        say(tx`The service loads the new version. Calls in hand are finished with the earlier one.`);
      } catch (err) {
        say(err.message);
      }
      busy = false;
      await load();
      return draw();
    }
    if (more && !busy) {
      busy = true;
      try {
        const r = await api("/api/service/load", { id: cur, what: more.dataset.load });
        say(tx`${r.queued.join(tx`, `)} is in the queue to load`);
      } catch (err) {
        say(err.message);
      }
      busy = false;
      await load();
      draw();
    } else if (flip && !busy) {
      busy = true;
      try {
        await api("/api/service/switch", { id: cur, on: flip.dataset.switch === "on" });
      } catch (err) {
        say(err.message);
      }
      busy = false;
      await load();
      draw();
    }
  });

  addEventListener("hashchange", () => {
    cur = decodeURIComponent(location.hash.slice(1));
    window.unsaved = null;
    stopEdit();
    load();
  });
  load();
  setInterval(load, 2000);
})();
