// The input map of a service: which place in the caller's JSON or XML each column of the pipeline comes from.
// The server tries and saves it; what is worked out here are only the places to choose from.
(() => {
  "use strict";

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.map;
  const SAMPLE = { string: "A1", int64: 1, decimal: "12.50", double: 0.05, boolean: true, date: "2026-12-31", timestamp: "2026-12-31T23:59:59" };
  const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);

  /** The body as the service describes it, with values in the place of types. */
  function example(v) {
    if (Array.isArray(v)) return v.map(example);
    if (isObject(v)) return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, example(x)]));
    return SAMPLE[String(v).split(/[(!? ]/)[0]] ?? "text";
  }
  const isXml = (text) => /^\s*</.test(text);
  /** XML as the service sees it, without the envelope of SOAP: `@name` is an attribute, "" the text beside attributes. */
  function fromXml(text) {
    const doc = new DOMParser().parseFromString(text.trim(), "application/xml"), wrong = doc.querySelector("parsererror");
    if (wrong) throw new Error((wrong.querySelector("div") || wrong).textContent.trim().split("\n")[0]);
    const value = (e) => {
      const out = {}, attributes = [...e.attributes].filter((a) => a.name !== "xmlns" && a.prefix !== "xmlns" && a.localName !== "nil");
      for (const a of attributes) out[`@${a.localName}`] = a.value;
      if (!e.children.length) return attributes.length ? { ...out, "": e.textContent } : e.textContent || null;
      for (const c of e.children) {
        const n = c.localName, v = value(c);
        out[n] = !Object.hasOwn(out, n) ? v : Array.isArray(out[n]) ? [...out[n], v] : [out[n], v];
      }
      return out;
    };
    let top = doc.documentElement;
    if (top.localName === "Envelope" && /soap/.test(top.namespaceURI || "")) top = [...top.children].find((c) => c.localName === "Body")?.children[0];
    if (!top) throw new Error(T.emptyEnvelope);
    return { [top.localName]: value(top) };
  }
  /** A body of the service as XML. JSON has no name for the outermost level, so there it gets one. */
  function toXml(body) {
    const text = (v) => String(v).replace(/[&<>"]/g, (c) => `&#${c.charCodeAt()};`);
    const write = (name, v, pad) => {
      if (Array.isArray(v)) return v.map((x) => write(name, x, pad)).join("");
      if (!isObject(v)) return `${pad}<${name}>${text(v)}</${name}>\n`;
      const all = Object.entries(v), own = all.filter(([k]) => k.startsWith("@")).map(([k, x]) => ` ${k.slice(1)}="${text(x)}"`).join("");
      if (Object.hasOwn(v, "")) return `${pad}<${name}${own}>${text(v[""])}</${name}>\n`;
      return `${pad}<${name}${own}>\n${all.filter(([k]) => k && !k.startsWith("@")).map(([k, x]) => write(k, x, `${pad}  `)).join("")}${pad}</${name}>\n`;
    };
    const names = Object.keys(isObject(body) ? body : {});
    return names.length === 1 && isObject(body[names[0]]) ? write(names[0], body[names[0]], "") : write("request", body, "");
  }
  window.bodyAsXml = toXml;
  /** XML over several lines. */
  function spreadXml(xml) {
    let deep = 0;
    return xml.replace(/>\s*</g, ">\n<").split("\n").map((l) => {
      if (l.startsWith("</")) deep--;
      const line = "  ".repeat(Math.max(0, deep)) + l;
      if (/^<[^/?!]/.test(l) && !/<\/|\/>$/.test(l)) deep++;
      return line;
    }).join("\n");
  }
  /** One object with the names of all items of a list. */
  function merged(v) {
    if (!Array.isArray(v)) return v;
    const all = v.slice(0, 50).map(merged).filter(isObject);
    return all.length ? Object.assign({}, ...all) : null;
  }
  /** JSON over several lines, with the digits of large numbers as they are. */
  function spread(json) {
    let deep = 0;
    const line = () => `\n${"  ".repeat(deep)}`;
    return json.replace(/"(?:[^"\\]|\\.)*"|[[{]\s*[\]}]|[[{\]},:]/g, (x) => {
      if (x === "[" || x === "{") { deep++; return x + line(); }
      if (x === "]" || x === "}") { deep--; return line() + x; }
      return x === "," ? x + line() : x === ":" ? ": " : x;
    });
  }
  const names = (path) => (path === "." ? [] : path.split("/").filter(Boolean));
  /** The way to the rows from the top. In XML it may begin at the outermost element or in it. */
  const way = (body, rows, xml) => { const at = names(rows), top = xml && Object.keys(body)[0]; return top && at[0] !== top ? [top, ...at] : at; };

  /** Where the rows of an input can be. */
  function rowPlaces(body) {
    const out = [];
    const walk = (v, path) => {
      const one = merged(v);
      if (!isObject(one) && !Array.isArray(v)) return;
      out.push(path.join("/") || ".");
      for (const [k, x] of Object.entries(one || {})) if (typeof x === "object" && x) walk(x, [...path, k]);
    };
    walk(body, []);
    return out;
  }
  /** Where a column can be, seen from the rows. */
  function columnPlaces(body, rows, xml) {
    const chain = [merged(body)], at = way(body, rows, xml);
    for (const n of at) {
      const next = isObject(chain[0]) ? merged(chain[0][n]) : null;
      chain.unshift(next);
    }
    const out = [];
    chain.forEach((from, up) => {
      const walk = (v, path) => {
        for (const [k, x] of Object.entries(isObject(v) ? v : {})) {
          // The way down to the rows was already gone through.
          if (up && !path.length && k === at[at.length - up]) continue;
          if (k === "") { if (path.length) out.push("../".repeat(up) + path.join("/")); }
          else if (isObject(x)) walk(x, [...path, k]);
          else if (!Array.isArray(x)) out.push("../".repeat(up) + [...path, k].join("/"));
        }
      };
      walk(from, []);
    });
    return out;
  }

  const bare = (k) => (/^[A-Za-z0-9_-]+$/.test(k) ? k : JSON.stringify(k));
  const toml = (map) => Object.entries(map).map(([input, m]) => {
    const columns = Object.entries(m.columns);
    return [m.rows && `[map.${bare(input)}]\nrows = ${JSON.stringify(m.rows)}`, columns.length && `[map.${bare(input)}.columns]\n${columns.map(([c, p]) => `${bare(c)} = ${JSON.stringify(p)}`).join("\n")}`].filter(Boolean).join("\n\n");
  }).join("\n\n");

  /** Draws the editor for the service `d` into `el`. `done` is called after saving. */
  window.inputMap = (el, d, api, done) => {
    const inputs = d.interface.inputs, single = d.topics && Object.keys(inputs).length === 1;
    const copy = (m) => Object.fromEntries(Object.entries(m || {}).map(([k, x]) => [k, { rows: x.rows, columns: { ...x.columns } }]));
    let saved = copy(d.map), draft = copy(d.map), choose = Object.keys(saved).length > 0;
    let text = JSON.stringify(example(d.interface.body), null, 2), result = null, note = "", turn = 0, timer = 0;

    /** Only what differs from the name in the pipeline. */
    function current() {
      if (!choose) return {};
      const out = {};
      for (const [input, columns] of Object.entries(inputs)) {
        const m = draft[input] || { columns: {} };
        const one = { columns: Object.fromEntries(Object.keys(columns).filter((c) => m.columns[c] && m.columns[c] !== c).map((c) => [c, m.columns[c]])) };
        if (m.rows && m.rows !== input) one.rows = m.rows;
        if (one.rows || Object.keys(one.columns).length) out[input] = one;
      }
      return out;
    }
    const plain = (m) => JSON.stringify(Object.entries(m).map(([k, x]) => [k, x.rows || "", Object.entries(x.columns).sort()]).sort());
    const changed = () => plain(current()) !== plain(saved);
    window.unsaved = changed;

    let body = null, wrong = "";
    function read() {
      try { body = isXml(text) ? fromXml(text) : JSON.parse(text); wrong = ""; } catch (e) { body = null; wrong = e.message; }
    }
    const options = (list, now, same) => [`<option value="">${esc(T.sameName(same))}</option>`, ...[...new Set([...(now && now !== same ? [now] : []), ...list])].filter((p) => p !== same).map((p) => `<option value="${esc(p)}"${p === now ? " selected" : ""}>${esc(p)}</option>`)].join("");

    function tables() {
      return Object.entries(inputs).map(([input, columns]) => {
        const m = draft[input] || { columns: {} }, rows = m.rows || (single ? "." : input), places = body ? columnPlaces(body, rows, isXml(text)) : [];
        const head = `<div class="row"><h4>${esc(T.input(input))}</h4>${choose && !single ? `<label class="rows">${T.rowsAt} <select data-rows="${esc(input)}">${options(body ? rowPlaces(body) : [], m.rows, input)}</select></label>` : ""}</div>`;
        return `${head}<div class="wide"><table><tr><th>${T.column}</th><th>${T.type}</th><th>${T.from}</th></tr>${Object.entries(columns).map(([c, type]) =>
          `<tr><td><code>${esc(c)}</code></td><td class="dim">${esc(type)}</td><td>${choose ? `<select data-input="${esc(input)}" data-column="${esc(c)}" aria-label="${esc(T.comesFrom(c))}">${options(places, m.columns[c], c)}</select>` : `<code>${esc(c)}</code>`}</td></tr>`).join("")}</table></div>`;
      }).join("");
    }
    function outcome() {
      if (wrong) return `<p class="err" role="alert">${esc((isXml(text) ? T.notXml : T.notJson)(wrong))}</p>`;
      if (!result) return "";
      if (result.error) return `<p class="err" role="alert">${esc(result.error)}</p>`;
      if (result.refused) return `<p class="err" role="alert"><b>${T.refused}</b> ${esc(result.refused.message)}</p>`;
      const list = (l) => (l.length ? l.map((x) => `<code>${esc(typeof x === "string" ? x : JSON.stringify(x))}</code>`).join(", ") : T.nothing);
      return Object.entries(result.rows).map(([input, rows]) => {
        const columns = Object.keys(inputs[input] || rows[0] || {});
        return `<h4>${esc(T.rowsOf(input, rows.length))}</h4><div class="wide"><table><tr>${columns.map((c) => `<th>${esc(c)}</th>`).join("")}</tr>${rows.slice(0, 5).map((r) => `<tr>${columns.map((c) => `<td>${r[c] == null ? `<span class="dim">NULL</span>` : `<code>${esc(r[c])}</code>`}</td>`).join("")}</tr>`).join("")}</table></div>`;
      }).join("") + `<dl><dt>${T.unused}</dt><dd>${list(result.unused)}</dd><dt>${T.absent}</dt><dd>${list(result.absent)}</dd></dl>`;
    }
    function buttons() {
      const now = changed();
      el.querySelector(".save").innerHTML = `<button type="button" class="main" data-map="save"${now ? "" : " disabled"}>${T.save}</button>${now ? `<button type="button" data-map="undo">${T.undo}</button>` : ""}<span class="dim" role="status">${esc(note || (now && d.service.on ? T.isOn : ""))}</span>`;
      const file = toml(current());
      el.querySelector(".file").innerHTML = file ? `<h3>${esc(T.inFile(d.service.id))}</h3><pre>${esc(file)}</pre>` : "";
    }
    function parts() {
      read();
      el.querySelector(".tables").innerHTML = tables();
      el.querySelector(".outcome").innerHTML = outcome();
      buttons();
    }
    function draw() {
      el.innerHTML = `<div class="row"><h2>${T.title}</h2><div class="seg"><button type="button" data-map="same" class="${choose ? "" : "on"}" aria-pressed="${!choose}">${T.same}</button><button type="button" data-map="choose" class="${choose ? "on" : ""}" aria-pressed="${choose}">${T.choose}</button></div></div>
        <div class="two"><div><h3><label for="sample">${d.topics ? T.message : T.sends}</label></h3><textarea id="sample" spellcheck="false" rows="${Math.min(22, text.split("\n").length + 1)}">${esc(text)}</textarea></div>
        <div><h3>${esc(T.needs)}</h3><div class="tables"></div></div></div>
        <div class="row save"></div><div class="two"><div class="file"></div><div><h3>${T.result}</h3><p class="dim">${T.resultNote}</p><div class="outcome"></div></div></div>
        <div class="reply"><h2>${d.topics ? T.replyMessage : T.reply}</h2><p class="dim">${T.replyWhat} <a href="/?file=${encodeURIComponent(d.service.pipe)}">${T.openPipeline}</a></p>
        <div class="two"><div class="shape"></div><div><div class="row"><button type="button" data-map="reply">${T.replyTry}</button><span class="dim">${T.replyNote}</span></div><div class="answer" role="status"></div></div></div></div>`;
      shape();
      el.querySelector(".answer").innerHTML = answer;
      parts();
      attempt();
    }
    // What the caller gets back.
    let outputs = null, answer = "", asked = 0;
    async function shape() {
      const at = el.querySelector(".shape");
      if (!outputs) {
        try { outputs = (await api(`/api/service/reply?id=${encodeURIComponent(d.service.id)}`)).outputs; } catch (e) { at.innerHTML = `<p class="err" role="alert">${esc(e.message)}</p>`; return; }
      }
      const now = el.querySelector(".shape");
      if (!now) return;
      now.innerHTML = outputs.map((o) => `<h4>${esc(T.output(o.name))} <span class="dim">${esc(T.outputFrom(o.from))}</span></h4><div class="wide"><table><tr><th>${T.column}</th><th>${T.type}</th></tr>${o.columns.map((c) =>
        `<tr><td><code>${esc(c.name)}</code></td><td class="dim">${esc(c.type || T.unknownType)}${c.pii ? ` (${T.personal})` : ""}</td></tr>`).join("")}</table></div>`).join("") || `<p class="warn">${T.replyNone}</p>`;
    }
    async function reply() {
      const mine = ++asked, show = (html) => { answer = html; const at = el.querySelector(".answer"); if (at) at.innerHTML = html; };
      if (wrong) return show(`<p class="err">${esc((isXml(text) ? T.notXml : T.notJson)(wrong))}</p>`);
      show(`<p class="dim">${T.replyBusy}</p>`);
      let r;
      try { r = await api("/api/service/try-reply", { id: d.service.id, body: text, map: current() }); } catch (e) { r = { error: e.message }; }
      if (mine !== asked) return;
      if (r.error) return show(`<p class="err">${esc(r.error)}</p>`);
      if (r.refused) return show(`<p class="err"><b>${T.refused}</b> ${esc(r.refused.message)}</p>`);
      // Laid out for reading; the values stay as the service writes them.
      const notes = [r.writes.length && T.replyLeft(r.writes.join(", ")), r.unknown.length && T.replyUnknown(r.unknown.join(", "))].filter(Boolean);
      show(`<pre>${esc((isXml(r.body) ? spreadXml : spread)(r.body))}</pre>${notes.map((n) => `<p class="dim">${esc(n)}</p>`).join("")}`);
    }
    /** An answer belongs to the example and the map it was made with. */
    function outdated() {
      asked++;
      answer = "";
      const at = el.querySelector(".answer");
      if (at) at.innerHTML = "";
    }
    async function attempt() {
      const mine = ++turn;
      // Working it out needs the right to change things.
      if (wrong || window.designLocked?.()) return;
      let r;
      try { r = await api("/api/service/try", { id: d.service.id, body: text, map: current() }); } catch (e) { r = { error: e.message }; }
      if (mine !== turn || !el.isConnected) return;
      result = r;
      el.querySelector(".outcome").innerHTML = outcome();
    }
    const soon = () => { clearTimeout(timer); timer = setTimeout(attempt, 250); };

    el.oninput = (e) => {
      if (e.target.id !== "sample") return;
      text = e.target.value;
      outdated();
      parts();
      soon();
    };
    el.onchange = (e) => {
      const { rows, input, column } = e.target.dataset, name = rows ?? input;
      if (name === undefined) return;
      const m = (draft[name] ||= { columns: {} }), to = e.target.value;
      if (rows !== undefined) m.rows = to || undefined;
      else if (to) m.columns[column] = to;
      else delete m.columns[column];
      note = "";
      outdated();
      const back = rows !== undefined ? `[data-rows="${CSS.escape(rows)}"]` : `[data-input="${CSS.escape(input)}"][data-column="${CSS.escape(column)}"]`;
      parts();
      el.querySelector(back)?.focus();
      soon();
    };
    el.onclick = async (e) => {
      const act = e.target.closest("[data-map]")?.dataset.map;
      if (!act) return;
      note = "";
      if (act === "reply") return reply();
      if (act !== "save") outdated();
      if (act === "same" || act === "choose") choose = act === "choose";
      if (act === "undo") { draft = copy(saved); choose = Object.keys(saved).length > 0; }
      if (act === "save") {
        const map = current();
        try {
          await api("/api/service/map", { id: d.service.id, map });
          saved = copy(map);
          note = T.saved;
          done();
        } catch (err) {
          note = err.message;
        }
        return buttons();
      }
      draw();
    };
    draw();
  };
})();
