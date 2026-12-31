// The language of the pages. The texts in the code are English; tx`…` looks one up in
// lang/<language>.json, where the key is the English with {0}, {1} for the values in it.
// A test (crates/ui/src/languages.rs) fails when a text has no translation.
(() => {
  "use strict";
  const LANGUAGES = [["en", "English", "en-GB"], ["zh", "繁體中文", "zh-Hant-HK"], ["ja", "日本語", "ja-JP"]];
  let kept = "";
  try { kept = localStorage.getItem("clearpipe.language") || ""; } catch { /* the browser keeps nothing */ }
  const [id, , locale] = LANGUAGES.find((l) => l[0] === kept) || LANGUAGES[0];
  const words = () => window.WORDS || {};
  const fill = (text, values) => text.replace(/\{(\d+)\}/g, (all, n) => (n in values ? values[n] : all));

  /** tx`Open ${name}` in the language of the page. */
  window.tx = (parts, ...values) => {
    const key = parts.reduce((all, p, i) => `${all}{${i - 1}}${p}`);
    const text = words()[key];
    return text === undefined ? parts.reduce((all, p, i) => all + values[i - 1] + p) : fill(text, values);
  };

  // A message of the program is known by its English, with the names and numbers in it taken out.
  let patterns = null;
  const known = () => (patterns ||= Object.keys(window.MESSAGES || {}).map((key) => {
    const fixed = key.replace(/\{\d+\}/g, "");
    return { key, size: fixed.length, order: [...key.matchAll(/\{(\d+)\}/g)].map((m) => m[1]),
      re: new RegExp(`^${key.split(/\{\d+\}/).map((x) => x.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("([\\s\\S]*?)")}$`) };
  }).sort((a, b) => b.size - a.size));
  const said = new Map();
  /** A message of the program in the language of the page. What is not known stays English. */
  function message(text, depth = 0) {
    if (id === "en" || typeof text !== "string" || !/[A-Za-z]/.test(text) || /^CHECK:/.test(text) || depth > 4) return text; // after CHECK: is SQL
    const whole = window.MESSAGES?.[text] ?? words()[text];
    if (whole !== undefined) return whole;
    if (said.has(text)) return said.get(text);
    let out = text;
    const at = text.indexOf(": ");
    for (const p of known()) {
      // Such as “{0} is {1}”, which would also fit a chain of reasons as a whole.
      if (at > 0 && p.size < 12 && !p.key.includes(": ")) continue;
      const m = p.order.length && p.re.exec(text);
      if (!m) continue;
      const values = {};
      // A value may be a message too: “job: what is wrong with it”.
      p.order.forEach((n, i) => { values[n] = m[i + 1].length < text.length ? message(m[i + 1], depth + 1) : m[i + 1]; });
      out = fill(window.MESSAGES[p.key], values);
      break;
    }
    if (out === text) {
      // Reasons follow one another: “cannot start: no such file”.
      if (at > 0) out = message(text.slice(0, at), depth + 1) + ": " + message(text.slice(at + 2), depth);
      else {
        // A list, when every part of it is known: “Mon, month end”.
        const parts = text.split(", "), all = parts.map((p) => (/[A-Za-z]/.test(p) ? message(p, depth + 1) : p));
        if (parts.length > 1 && all.every((p, i) => p !== parts[i] || !/[A-Za-z]/.test(p))) out = all.join("、");
      }
    }
    if (said.size > 2000) said.clear();
    said.set(text, out);
    return out;
  }
  window.message = message;
  /** The same for a field that also holds texts of the user: only what is exactly a message of the program. */
  window.ours = (text) => (/ /.test(text || "") && window.MESSAGES?.[text]) || text;

  // Fields of a reply that hold a message for people. Everything else is a name, a value or a text of the user.
  const SPOKEN = new Set(["error", "message", "problem", "problems", "issues", "warnings", "warning", "suggestion", "parse_error", "why", "detail", "reason", "waiting", "starts", "summary", "notes", "remarks"]);
  function reply(v, spoken = false) {
    if (id === "en" || v == null) return v;
    if (typeof v === "string") return spoken ? message(v) : v;
    if (Array.isArray(v)) return v.map((x) => reply(x, spoken));
    if (typeof v !== "object") return v;
    for (const k of Object.keys(v)) v[k] = reply(v[k], SPOKEN.has(k) || (spoken && k === "text"));
    return v;
  }
  window.reply = reply;

  const day = (d) => (d instanceof Date ? d : new Date(`${d}T12:00`));
  window.LANGUAGE = {
    id, locale, all: LANGUAGES,
    set(next) { localStorage.setItem("clearpipe.language", next); location.reload(); },
    /** Mon, 一, 月 */
    weekday: (d) => day(d).toLocaleDateString(id === "en" ? "en-GB" : locale, { weekday: id === "en" ? "short" : "narrow" }),
    month: (d) => day(d).toLocaleDateString(locale, { year: "numeric", month: "long" }),
  };
  document.documentElement.lang = id === "zh" ? "zh-Hant" : id;

  // The texts written in the page itself.
  function page() {
    const w = words();
    for (const e of document.querySelectorAll("[data-t]")) {
      const key = e.innerHTML.trim().replace(/\s+/g, " ");
      if (w[key] !== undefined) e.innerHTML = w[key];
    }
    const walk = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT, (n) => (/^(SCRIPT|STYLE)$/.test(n.parentElement?.tagName) ? NodeFilter.FILTER_REJECT : NodeFilter.FILTER_ACCEPT));
    while (walk.nextNode()) {
      const n = walk.currentNode, key = n.data.trim().replace(/\s+/g, " ");
      if (key && w[key] !== undefined) n.data = n.data.replace(/\S[\s\S]*\S|\S/, () => w[key]);
    }
    for (const a of ["title", "placeholder", "aria-label"]) {
      for (const e of document.querySelectorAll(`[${a}]`)) if (w[e.getAttribute(a)] !== undefined) e.setAttribute(a, w[e.getAttribute(a)]);
    }
  }
  window.translatePage = page;
  // Read before the scripts that follow, so that no text shows in English first. The file calls
  // translatePage itself: a script written into the page is not allowed to run.
  if (id !== "en") document.write(`<script src="/lang/${id}.js"><\/script>`);
})();
