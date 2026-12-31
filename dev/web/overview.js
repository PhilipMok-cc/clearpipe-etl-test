// What is in a file or in a source: how full each column is, its values, what looks wrong, and
// checks that can be taken from it. Only what somebody adds here goes into a pipeline.
(() => {
  "use strict";
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const O = window.TEXT.overview;
  const count = (n) => Number(n).toLocaleString("en-US");
  const size = (v) => (/^-?\d+(\.\d+)?$/.test(v) ? Number(v).toLocaleString("en-US", { maximumFractionDigits: 12 }) : v);
  // A share that is not nothing must not look like nothing, nor nearly all like all.
  const share = (n, of) => {
    if (!n || !of) return "0%";
    const p = (n * 100) / of;
    if (p < 0.1) return "<0.1%";
    return n === of ? "100%" : `${Math.min(99.9, p).toFixed(p < 10 || p > 99 ? 1 : 0)}%`;
  };

  /** Draw it in `box`. `picked` maps a key to a check that was added; without it none can be. */
  function show(box, o, { picked = null, changed = () => {} } = {}) {
    let at = Math.max(0, o.columns.findIndex((c) => c.notes.length));
    const key = (c, k) => `${c.name}\n${k.rule}\n${k.unique}`;
    const total = o.rows;
    const bars = (rows, label) => {
      const most = Math.max(...rows.map((r) => r[r.length - 1]));
      return `<table class="ov-bars"><tbody>${rows.map((r) => {
        const n = r[r.length - 1];
        return `<tr><th scope="row" title="${esc(label(r))}">${esc(label(r))}</th><td><i style="width:${Math.max(1, (n * 100) / most)}%"></i></td><td>${count(n)}</td><td>${share(n, total)}</td></tr>`;
      }).join("")}</tbody></table>`;
    };
    const checks = (c) => {
      if (!c.checks.length) return "";
      return `<h4>${esc(O.checks)}</h4><p class="ov-dim">${esc(picked ? O.checksWhat : O.checksLook)}</p><ul class="ov-checks">${c.checks.map((k, i) => {
        const on = picked?.has(key(c, k));
        const now = k.fails ? (k.unique ? O.tooMany(count(k.fails), k.fails) : O.fails(count(k.fails), k.fails)) : O.holds;
        return `<li${on ? ' class="on"' : ""}><div><code>${esc(k.unique ? O.unique(c.name) : k.rule)}</code><small${k.fails ? ' class="ov-warn"' : ""}>${esc(now)}</small></div>
          ${picked ? `<button type="button" data-pick="${i}" aria-pressed="${!!on}">${esc(on ? O.added : O.add)}</button>` : ""}</li>`;
      }).join("")}</ul>`;
    };
    const detail = (c) => {
      if (!c) return "";
      const notes = c.notes.map((n) => `<li>${esc(n)}</li>`).join("");
      let what;
      if (c.covered) what = `<p class="ov-dim">${esc(O.covered)}</p>`;
      else {
        what = c.range ? `<p>${esc(c.range[0] === c.range[1] ? O.only(size(c.range[0])) : O.range(size(c.range[0]), size(c.range[1])))}</p>` : "";
        // Days have the same start and end.
        if (c.spread.length > 1) what += bars(c.spread, (r) => (r[0] === r[1] ? r[0] : /^\d{4}-/.test(r[0]) ? O.between(r[0], r[1]) : O.upTo(size(r[0]), size(r[1]))));
        else if (c.values.length) what += `<h4>${esc(c.distinct > c.values.length ? O.top : O.values)}</h4>${bars(c.values, (r) => r[0])}`;
        else if (c.distinct && !c.range) what += `<p class="ov-dim">${esc(O.once)}</p>`;
      }
      return `<h3>${esc(c.name)}</h3>${notes ? `<ul class="ov-notes">${notes}</ul>` : ""}${what}${checks(c)}`;
    };
    const draw = (focus) => {
      const list = box.querySelector(".ov-list"), left = list?.scrollTop || 0;
      box.innerHTML = `${o.whole ? "" : `<p class="ov-part">${esc(O.part(count(total)))}</p>`}
        ${o.notes.length ? `<ul class="ov-notes ov-all">${o.notes.map((n) => `<li>${esc(n)}</li>`).join("")}</ul>` : ""}
        <div class="ov-two"><div class="ov-list"><table><thead><tr><th>${esc(O.column)}</th><th>${esc(O.type)}</th><th class="n">${esc(O.empty)}</th><th class="n">${esc(O.distinct)}</th><th>${esc(O.look)}</th></tr></thead>
        <tbody>${o.columns.map((c, i) => {
          const mine = c.checks.filter((k) => picked?.has(key(c, k))).length;
          return `<tr data-col="${i}"${i === at ? ' class="on"' : ""}><td><button type="button" data-col="${i}" aria-pressed="${i === at}">${esc(c.name)}</button></td><td>${esc(O.kinds[c.kind] || c.kind)}</td><td class="n${c.empty ? "" : " ov-dim"}">${share(c.empty, total)}</td><td class="n">${count(c.distinct)}</td>
          <td>${c.notes.map((n, j) => `<div class="${!j && c.checks[0]?.unique && !c.checks[0].fails ? "ov-good" : "ov-warn"}">${esc(n)}</div>`).join("")}${mine ? `<div class="ov-good">${esc(O.count(mine))}</div>` : ""}</td></tr>`;
        }).join("")}</tbody></table></div><section class="ov-one" aria-live="polite">${detail(o.columns[at])}</section></div>`;
      box.querySelector(".ov-list").scrollTop = left;
      if (focus) box.querySelector(focus)?.focus({ preventScroll: true });
    };
    // One listener, also when the box is drawn for another table.
    box.onclick = (e) => {
      const b = e.target.closest("[data-pick], [data-col]");
      if (!b || !box.contains(b)) return;
      e.stopPropagation();
      if (b.dataset.pick !== undefined) {
        const c = o.columns[at], k = c.checks[+b.dataset.pick], id = key(c, k);
        if (!picked.delete(id)) picked.set(id, { column: c.name, rule: k.rule, unique: k.unique });
        changed();
        draw(`[data-pick="${b.dataset.pick}"]`);
      } else {
        at = +b.dataset.col;
        draw(`button[data-col="${at}"]`);
      }
    };
    draw();
  }

  /** A window with the overview of a source. `add(checks, everywhere)` puts them into the pipeline,
      or into the rules of `shared`, the dataset or table that it reads. */
  async function open(name, load, add, shared) {
    const d = document.createElement("dialog"), picked = new Map();
    d.className = "cp-ask ov-window";
    d.innerHTML = `<form novalidate><h2>${esc(O.title(name))}</h2><p class="ov-sum">${esc(O.reading)}</p><div class="ov"></div>${add && shared ? `<label class="ov-only" hidden><input type="checkbox"> ${esc(O.onlyHere(shared))}</label>` : ""}<div class="err" role="alert"></div><div class="acts"><button type="button" data-no>${esc(O.close)}</button>${add ? `<button type="submit" hidden></button>` : ""}</div></form>`;
    document.body.append(d);
    const go = d.querySelector("[type=submit]"), err = d.querySelector(".err"), sum = d.querySelector(".ov-sum");
    const only = d.querySelector(".ov-only"), here = () => !only || only.firstElementChild.checked;
    const changed = () => {
      go.hidden = !picked.size;
      if (only) only.hidden = !picked.size;
      go.textContent = here() ? O.addAll(picked.size) : O.addRules(picked.size, shared);
    };
    only?.addEventListener("change", changed);
    d.addEventListener("close", () => d.remove());
    d.querySelector("[data-no]").addEventListener("click", () => d.close());
    d.querySelector("form").addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!picked.size) return;
      go.disabled = true;
      try {
        await add([...picked.values()], !here());
        d.close();
      } catch (x) { err.textContent = x.message; }
      go.disabled = false;
    });
    d.showModal();
    try {
      const o = await load();
      sum.textContent = O.sum(count(o.rows), o.columns.length);
      show(d.querySelector(".ov"), o, { picked: add ? picked : null, changed });
    } catch (x) {
      sum.textContent = "";
      err.textContent = x.message;
    }
  }

  window.dataOverview = { show, open, sum: (o) => O.sum(count(o.rows), o.columns.length) };
})();
