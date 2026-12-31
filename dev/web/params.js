// A parameter file: one line for each value, one column for each environment.
(() => {
  "use strict";

  const body = document.getElementById("body");
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.params, F = window.TEXT.file, { request } = window.sourceEditor;
  const id = () => decodeURIComponent(location.hash.slice(1));
  // `envs`: name, extends, values (a map; what is not in it is not written), `made` when new here.
  let D = null, envs = [], keys = [], made = new Set(), dirty = false, say = "";

  function reset() {
    envs = D.envs.map((e) => ({ name: e.name, extends: e.extends || "", values: new Map(e.values) }));
    keys = [...new Set(envs.flatMap((e) => [...e.values.keys()]))];
    made = new Set();
    dirty = false;
    say = "";
  }
  /** What an environment gets for a value from the ones it takes the rest from. */
  function given(env, key) {
    const seen = new Set([env.name]);
    for (let e = envs.find((x) => x.name === env.extends); e && !seen.has(e.name); e = envs.find((x) => x.name === e.extends)) {
      if (e.values.has(key)) return { from: e.name, value: e.values.get(key) };
      seen.add(e.name);
    }
    return null;
  }
  const hintOf = (env, key) => {
    if (env.values.has(key)) return T.empty;
    const g = given(env, key);
    return g ? g.value || T.empty : T.notSet;
  };
  const fileName = (f) => f.split("/").pop().replace(/\.pipe\.md$/, "");

  function draw() {
    if (!D) return;
    const now = window.projectEnv?.();
    const head = envs.map((e, n) => `<th><div class="env-name">${esc(e.name)}${e.name === now ? ` <span class="st run">${T.now}</span>` : ""}<button type="button" class="quiet" data-del-env="${n}" title="${esc(T.removeEnv(e.name))}" aria-label="${esc(T.removeEnv(e.name))}">×</button></div>
      ${envs.length > 1 ? `<label>${T.rest}<select data-extends="${n}"><option value="">${T.nowhere}</option>${envs.filter((o) => o !== e).map((o) => `<option${o.name === e.extends ? " selected" : ""}>${esc(o.name)}</option>`).join("")}</select></label>` : ""}</th>`).join("");
    const line = (k, y) => {
      const used = D.used[k] || [];
      return `<tr><td>${made.has(k) ? `<b>${esc(k)}</b>` : `<code>${esc(k)}</code>`}</td>${envs.map((e, x) => {
        const g = !e.values.has(k) && given(e, k);
        return `<td><input data-at="${x},${y}" value="${esc(e.values.get(k) ?? "")}" placeholder="${esc(hintOf(e, k))}" aria-label="${esc(`${k}, ${e.name}`)}" spellcheck="false" autocomplete="off">${g ? `<small>${esc(T.from(g.from))}</small>` : ""}</td>`;
      }).join("")}<td class="used">${used.map((f) => `<a href="/?file=${encodeURIComponent(f)}">${esc(fileName(f))}</a>`).join(", ") || `<span class="dim">${T.unused}</span>`}</td>
        <td><button type="button" data-del="${y}" title="${esc(T.remove(k))}" aria-label="${esc(T.remove(k))}">×</button></td></tr>`;
    };
    body.innerHTML = `<p class="dim">${T.what}</p>${D.error ? `<div class="err" role="alert">${esc(D.error)}</div>` : ""}
      <div class="wide grid-edit params"><table><thead><tr><th>${T.value}</th>${head}<th>${T.usedBy}</th><th></th></tr></thead><tbody>${keys.map(line).join("") || `<tr><td colspan="${envs.length + 3}" class="dim">${T.none}</td></tr>`}</tbody></table></div>
      <div class="cp-acts"><form data-new="value"><input name="name" placeholder="${T.newValue}" aria-label="${T.newValue}" autocomplete="off" spellcheck="false"><button>${T.addValue}</button></form>
      <form data-new="env"><input name="name" placeholder="${T.newEnv}" aria-label="${T.newEnv}" autocomplete="off" spellcheck="false"><button>${T.addEnv}</button></form></div>
      <div class="cp-acts"><button type="button" class="main" data-do="save"${dirty ? "" : " disabled"}>${F.save}</button><button type="button" data-do="undo"${dirty ? "" : " disabled"}>${T.undo}</button><button type="button" data-do="text">${F.editFile}</button></div>
      <div class="err" role="alert">${esc(say)}</div><p class="dim">${T.file} <code>params/${esc(D.id)}.toml</code></p>`;
  }
  function touch() {
    dirty = true;
    say = "";
    body.querySelectorAll("[data-do=save], [data-do=undo]").forEach((b) => { b.disabled = false; });
  }
  function text() {
    window.sourceEditor.plain(body, `params/${D.id}.toml`, D, (t) => request("/api/params", { id: D.id, was: D.text, text: t }), load);
  }
  async function load() {
    window.unsaved = () => dirty;
    dirty = false;
    D = null;
    if (!id()) return void (body.innerHTML = `<p class="dim">${T.choose}</p>`);
    try {
      D = await request(`/api/params?id=${encodeURIComponent(id())}`);
      if (!D.envs) return text();
      reset();
      draw();
    } catch (e) {
      body.innerHTML = `<div class="err" role="alert">${esc(e.message)}</div>`;
    }
  }
  async function save() {
    try {
      // In the order of the file, new ones last.
      const list = envs.map((e) => ({ name: e.name, extends: e.extends || null, values: [...e.values] }));
      D = await request("/api/params", { id: D.id, was: D.text, envs: list });
      reset();
      window.refreshObjects?.();
    } catch (e) {
      say = e.message;
    }
    draw();
  }

  body.addEventListener("input", (e) => {
    const at = e.target.dataset.at;
    if (!at) return;
    const [x, y] = at.split(","), k = keys[y];
    if (e.target.value === "") envs[x].values.delete(k);
    else envs[x].values.set(k, e.target.value);
    touch();
  });
  body.addEventListener("change", (e) => {
    const n = e.target.dataset.extends;
    if (n !== undefined) envs[n].extends = e.target.value;
    // What the others take from this one is shown next to them.
    if (n !== undefined || e.target.dataset.at) {
      if (n !== undefined) touch();
      // After the click that ended the typing has reached its button.
      setTimeout(() => { const at = document.activeElement?.dataset?.at; draw(); if (at) body.querySelector(`[data-at="${at}"]`)?.focus(); }, 150);
    }
  });
  body.addEventListener("submit", (e) => {
    e.preventDefault();
    const name = e.target.elements.name.value.trim(), kind = e.target.dataset.new;
    if (!name) return;
    const there = kind === "env" ? envs.some((x) => x.name === name) : keys.includes(name);
    if (!/^[A-Za-z0-9_]+$/.test(name) || there || name === "extends") {
      say = there ? T.there(name) : T.badName(name);
      return draw();
    }
    touch();
    if (kind === "env") envs.push({ name, extends: "", values: new Map() });
    else { keys.push(name); made.add(name); }
    draw();
    body.querySelector(kind === "env" ? `[data-at="${envs.length - 1},0"]` : `[data-at="0,${keys.length - 1}"]`)?.focus();
  });
  body.addEventListener("click", (e) => {
    const d = e.target.closest("button")?.dataset;
    if (!d) return;
    if (d.del) {
      const k = keys[d.del], used = D.used[k] || [];
      if (used.length && !confirm(T.sureValue(k, used.map(fileName).join(", ")))) return;
      keys.splice(d.del, 1);
      envs.forEach((x) => x.values.delete(k));
      touch();
      draw();
    }
    if (d.delEnv) {
      const x = envs[d.delEnv];
      if (x.values.size && !confirm(T.sureEnv(x.name))) return;
      envs.splice(d.delEnv, 1);
      touch();
      draw();
    }
    if (d.do === "save") save();
    if (d.do === "undo") { reset(); draw(); }
    if (d.do === "text" && (!dirty || confirm(F.leave))) text();
  });
  addEventListener("hashchange", load);
  load();
})();
