// A calendar: the days on which schedules do not run. A click on a day makes it a holiday or not.
(() => {
  "use strict";

  const body = document.getElementById("body");
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.calendar, F = window.TEXT.file, { request } = window.sourceEditor;
  const WEEK = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];
  const LANG = LANGUAGE.locale;
  const day = (d, how) => d.toLocaleDateString(LANG, { timeZone: "UTC", ...how });
  const weekday = (n, how = "short") => day(new Date(Date.UTC(2023, 0, 1 + n)), { weekday: how });
  const id = () => decodeURIComponent(location.hash.slice(1));
  let D = null, S = null, year = "", dirty = false, say = "", told = "";

  function reset() {
    S = { name: D.name, every: D.every_day, rest: new Set(D.rest), years: Object.fromEntries(Object.entries(D.years).map(([y, d]) => [y, new Set(d)])) };
    const all = Object.keys(S.years), now = String(new Date().getFullYear());
    if (!all.includes(year)) year = all.includes(now) ? now : all.at(-1) || "";
    dirty = false;
    say = told = "";
  }
  const nextYear = () => { const all = Object.keys(S.years).map(Number); return all.length ? Math.max(...all) + 1 : new Date().getFullYear(); };

  function months() {
    const set = S.years[year];
    return `<div class="year">${Array.from({ length: 12 }, (_, m) => {
      const first = new Date(Date.UTC(+year, m, 1)), count = new Date(Date.UTC(+year, m + 1, 0)).getUTCDate();
      const days = Array.from({ length: count }, (_, n) => {
        const d = new Date(Date.UTC(+year, m, n + 1)), at = d.toISOString().slice(0, 10), on = set.has(at), rest = S.rest.has(WEEK[d.getUTCDay()]);
        return `<button type="button" data-day="${at}" aria-pressed="${on}" class="${rest ? "rest" : ""}" title="${esc(`${day(d, { weekday: "long", day: "numeric", month: "long" })}${on ? `, ${T.holiday}` : rest ? `, ${T.restDay}` : ""}`)}"${n ? "" : ` style="grid-column:${first.getUTCDay() + 1}"`}>${n + 1}</button>`;
      });
      return `<section><h3>${esc(day(first, { month: "long" }))}</h3><div class="days">${WEEK.map((_, n) => `<span>${esc(weekday(n, "narrow"))}</span>`).join("")}${days.join("")}</div></section>`;
    }).join("")}</div>`;
  }
  function draw() {
    if (!S) return;
    const all = Object.keys(S.years).sort(), set = S.years[year], soon = new Date().getFullYear() + 1;
    const last = all.at(-1);
    const notes = [];
    if (!S.every) {
      if (last && +last < soon) notes.push(T.ends(last));
      if (set && !set.size) notes.push(T.emptyYear(year));
    }
    body.innerHTML = `${D.error ? `<div class="err" role="alert">${esc(D.error)}</div>` : ""}
      <label class="cal-name">${T.name}<input data-name value="${esc(S.name)}" placeholder="${esc(D.id)}" autocomplete="off"></label>
      <div class="seg" role="group" aria-label="${T.runs}"><button type="button" data-every="0" aria-pressed="${!S.every}" class="${S.every ? "" : "on"}">${T.working}</button><button type="button" data-every="1" aria-pressed="${S.every}" class="${S.every ? "on" : ""}">${T.everyDay}</button></div>
      ${S.every ? `<p class="dim">${T.everyDayWhat}</p>` : `
      <h3>${T.restDays}</h3><div class="row">${WEEK.map((w, n) => `<button type="button" class="set-chip${S.rest.has(w) ? " on" : ""}" data-rest="${w}" aria-pressed="${S.rest.has(w)}">${esc(weekday(n))}</button>`).join("")}</div>
      <h3>${T.holidays}</h3>${notes.length ? `<div class="notes">${esc(notes.join("\n"))}</div>` : ""}
      <div class="row years"><div class="seg">${all.map((y) => `<button type="button" data-year="${y}" aria-pressed="${y === year}" class="${y === year ? "on" : ""}">${y}</button>`).join("")}</div><button type="button" data-do="year">+ ${nextYear()}</button><button type="button" data-do="paste">${T.paste}</button>
      ${set ? `<span class="dim">${T.count(set.size, year)}</span>` : ""}${all.length > 1 && set ? `<button type="button" class="quiet" data-do="drop">${T.removeYear(year)}</button>` : ""}</div>
      ${set ? `<p class="dim cp-edit">${T.click}</p>${months()}` : ""}`}
      <div class="cp-acts cal-save"><button type="button" class="main" data-do="save"${dirty ? "" : " disabled"}>${F.save}</button><button type="button" data-do="undo"${dirty ? "" : " disabled"}>${T.undo}</button><button type="button" data-do="text">${F.editFile}</button><span class="dim" role="status">${esc(told)}</span></div>
      <div class="err" role="alert">${esc(say)}</div><p class="dim">${T.file} <code>calendars/${esc(D.id)}.toml</code></p>`;
  }
  function change(f) {
    say = told = "";
    f();
    dirty = true;
    const at = document.activeElement?.dataset?.day, y = body.scrollTop;
    draw();
    body.scrollTop = y;
    if (at) body.querySelector(`[data-day="${at}"]`)?.focus();
  }

  /** The dates in a text: 2027-01-01, 2027/1/1, 20270101, or the first day of each event of an .ics file. */
  function datesIn(text) {
    const ics = /BEGIN:VEVENT/.test(text), found = new Set();
    const lines = ics ? text.split(/\r?\n/).filter((l) => /^DTSTART/.test(l)) : [text];
    for (const l of lines) {
      for (const m of l.matchAll(/(?<!\d)(20\d\d)(?:([01]\d)([0-3]\d)|[-/.](\d{1,2})[-/.](\d{1,2})|\s*\u5e74\s*(\d{1,2})\s*\u6708\s*(\d{1,2})\s*\u65e5)(?!\d)/g)) {
        const at = `${m[1]}-${(m[2] || m[4] || m[6]).padStart(2, "0")}-${(m[3] || m[5] || m[7]).padStart(2, "0")}`;
        const d = new Date(`${at}T00:00:00Z`);
        if (!Number.isNaN(+d) && d.toISOString().slice(0, 10) === at) found.add(at);
      }
    }
    return [...found].sort();
  }
  function paste() {
    const d = document.createElement("dialog");
    d.className = "cp-ask";
    d.innerHTML = `<form novalidate><h2>${T.paste}</h2><p>${T.pasteWhat}</p><textarea class="file-edit" style="min-height:180px" aria-label="${T.paste}" spellcheck="false"></textarea><p role="status"></p><div class="acts"><button type="button" data-no>${F.cancel}</button><button type="submit" disabled>${T.add}</button></div></form>`;
    document.body.append(d);
    const area = d.querySelector("textarea"), tell = d.querySelector("[role=status]");
    let found = [];
    area.addEventListener("input", () => {
      found = datesIn(area.value);
      const per = {};
      found.forEach((x) => { per[x.slice(0, 4)] = (per[x.slice(0, 4)] || 0) + 1; });
      tell.textContent = found.length ? T.found(Object.entries(per).map(([y, n]) => `${y}: ${n}`).join(", ")) : area.value.trim() ? T.noDates : "";
      d.querySelector("[type=submit]").disabled = !found.length;
    });
    d.addEventListener("close", () => d.remove());
    d.querySelector("[data-no]").addEventListener("click", () => d.close());
    d.querySelector("form").addEventListener("submit", (e) => {
      e.preventDefault();
      d.close();
      const fresh = found.filter((x) => !S.years[x.slice(0, 4)]?.has(x));
      change(() => {
        found.forEach((x) => (S.years[x.slice(0, 4)] ||= new Set()).add(x));
        year = found.at(-1).slice(0, 4);
        told = T.added(fresh.length);
      });
    });
    d.showModal();
    area.focus();
  }
  function text() {
    window.sourceEditor.plain(body, `calendars/${D.id}.toml`, D, (t) => request("/api/calendar", { id: D.id, was: D.text, text: t }), load);
  }
  async function load() {
    window.unsaved = () => dirty;
    dirty = false;
    D = S = null;
    if (!id()) return void (body.innerHTML = `<p class="dim">${T.choose}</p>`);
    try {
      D = await request(`/api/calendar?id=${encodeURIComponent(id())}`);
      if (D.error) return text();
      reset();
      draw();
    } catch (e) {
      body.innerHTML = `<div class="err" role="alert">${esc(e.message)}</div>`;
    }
  }
  async function save() {
    if (S.every && !D.every_day && Object.values(D.years).some((d) => d.length) && !confirm(T.sureEvery)) return;
    try {
      D = await request("/api/calendar", { id: D.id, was: D.text, name: S.name, every_day: S.every, rest: [...S.rest], years: Object.fromEntries(Object.entries(S.years).map(([y, d]) => [y, [...d]])) });
      reset();
      told = T.saved;
      window.refreshObjects?.();
    } catch (e) {
      say = e.message;
    }
    draw();
  }

  body.addEventListener("input", (e) => {
    if (!("name" in e.target.dataset)) return;
    S.name = e.target.value;
    dirty = true;
    body.querySelectorAll("[data-do=save], [data-do=undo]").forEach((b) => { b.disabled = false; });
  });
  body.addEventListener("click", (e) => {
    const d = e.target.closest("button")?.dataset;
    if (!d || !S) return;
    if (d.day) change(() => { const s = S.years[year]; if (!s.delete(d.day)) s.add(d.day); });
    if (d.rest) change(() => { if (!S.rest.delete(d.rest)) S.rest.add(d.rest); });
    if (d.every && S.every !== (d.every === "1")) {
      change(() => {
        S.every = !S.every;
        if (!S.every && !Object.keys(S.years).length) { year = String(new Date().getFullYear()); S.years[year] = new Set(); S.rest = new Set(["sat", "sun"]); }
      });
    }
    if (d.year) { year = d.year; draw(); }
    if (d.do === "year") change(() => { year = String(nextYear()); S.years[year] = new Set(); });
    if (d.do === "drop" && (!S.years[year].size || confirm(T.sureYear(year)))) change(() => { delete S.years[year]; year = Object.keys(S.years).at(-1); });
    if (d.do === "paste") paste();
    if (d.do === "save") save();
    if (d.do === "undo") { reset(); draw(); }
    if (d.do === "text" && (!dirty || confirm(F.leave))) text();
  });
  addEventListener("hashchange", load);
  load();
})();
