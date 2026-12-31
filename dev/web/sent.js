// Rows that were sent to another system and may not have arrived. A person says what became of them.
window.SENT = (() => {
  "use strict";

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const T = window.TEXT.sent;
  let services = [], zone = "";

  async function call(path, body) {
    const r = await fetch(path, body ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : {});
    const v = reply(await r.json());
    if (!r.ok) throw new Error(v.error || `HTTP ${r.status}`);
    return v;
  }
  /** Whether something is different from last time. */
  async function load() {
    const before = JSON.stringify(services);
    const v = await call("/api/sent");
    [services, zone] = [v.services, v.timezone];
    return JSON.stringify(services) !== before;
  }

  const time = (at) => new Intl.DateTimeFormat("en-GB", { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit", timeZone: zone || undefined }).format(new Date(at));
  const what = (r) => (r.key == null ? T.number(r.number) : r.key);
  function row(s, r, unknown) {
    const buttons = unknown ? `<span class="settle"><button type="button" data-settle="arrived" data-sent="${esc(s.name)}" data-n="${esc(r.number)}">${T.arrived}</button><button type="button" data-settle="again" data-sent="${esc(s.name)}" data-n="${esc(r.number)}">${T.again}</button></span>` : "";
    return `<li><b title="${esc(T.number(r.number))}">${esc(what(r))}</b> <small>${time(r.at)}</small>${r.message ? `<small class="said">${esc(r.message)}</small>` : ""}${buttons}</li>`;
  }
  function one(s, all) {
    const more = (rows, count) => (count > rows.length ? `<p>${T.more(count - rows.length)}</p>` : "");
    // While a run sends, a row waits for its answer and is not lost.
    const unknown = s.busy ? `<p>${T.busy}</p>` : s.unknown_count ? `<p>${T.unknown(s.unknown_count)}</p><ul>${s.unknown.map((r) => row(s, r, true)).join("")}</ul>${more(s.unknown, s.unknown_count)}<p>${T.then}</p>` : "";
    const refused = all && s.refused_count ? `<p>${T.refused(s.refused_count)}</p><ul>${s.refused.map((r) => row(s, r, false)).join("")}</ul>${more(s.refused, s.refused_count)}` : "";
    if (!unknown && !refused) return "";
    return `<div class="sent"><h3>${T.to(`<code>${esc(s.connection)} ${esc(s.uri)}</code>`)}</h3>${unknown}${refused}<p>${T.ok200}</p></div>`;
  }
  /** Of one pipeline everything, for the page of its run; otherwise only what waits for a person. */
  const html = (pipeline) => services.filter((s) => (pipeline ? s.pipelines.includes(pipeline) : s.unknown_count && !s.busy)).map((s) => one(s, !!pipeline)).join("");

  function ask(s, r, again) {
    const d = document.createElement("dialog");
    d.innerHTML = `<form method="dialog"><h2>${esc(again ? T.askAgain(what(r)) : T.askArrived(what(r)))}</h2><p>${again ? T.risk : T.lost}</p>
      <label class="ck"><input type="checkbox" required>${again ? T.sureAgain : T.sureArrived}</label>
      <div class="row"><button value="" formnovalidate>${T.cancel}</button><button class="main" value="ok">${again ? T.again : T.arrived}</button></div></form>`;
    document.body.append(d);
    d.showModal();
    return new Promise((done) => { d.onclose = () => { d.remove(); done(d.returnValue === "ok"); }; });
  }
  /** Handles a click on one of the buttons. `after` draws again; `say` shows a sentence. */
  async function click(e, after, say) {
    const b = e.target.closest("[data-settle]");
    if (!b) return false;
    const s = services.find((x) => x.name === b.dataset.sent), r = s?.unknown.find((x) => x.number === b.dataset.n), again = b.dataset.settle === "again";
    if (!r || !(await ask(s, r, again))) return true;
    try {
      await call(`/api/sent/${again ? "again" : "arrived"}`, { name: s.name, number: r.number });
      say(again ? T.saidAgain : T.saidArrived);
    } catch (x) {
      say(x instanceof TypeError ? window.TEXT.offline : x.message);
    }
    await load().catch(() => {});
    after();
    return true;
  }
  return { load, html, click };
})();
