// The sign-in. It leads back to the page that was asked for.
(() => {
  "use strict";

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt()};`);
  const main = document.querySelector("main");
  main.innerHTML = `<h1>ClearPipe</h1>
    <form novalidate>
      <label>${esc(tx`Name`)}<input name="name" autocomplete="username" autocapitalize="none" spellcheck="false" autofocus></label>
      <label>${esc(tx`Password`)}<input name="password" type="password" autocomplete="current-password"></label>
      <div class="err" role="alert"></div>
      <button type="submit">${esc(tx`Sign in`)}</button>
    </form>
    <select aria-label="${esc(tx`Language`)}">${LANGUAGE.all.map(([l, name]) => `<option value="${l}"${l === LANGUAGE.id ? " selected" : ""}>${name}</option>`).join("")}</select>`;
  document.title = `${tx`Sign in`} – ClearPipe`;
  main.querySelector("select").addEventListener("change", (e) => LANGUAGE.set(e.target.value));

  /** Only to a page of this site, whatever the address says. */
  function next() {
    const to = new URLSearchParams(location.search).get("next") || "/";
    try {
      const url = new URL(to, location.origin);
      // A path that starts with two slashes would be read as the name of another site.
      if (url.origin === location.origin && url.pathname !== "/login" && !url.pathname.startsWith("//")) return url.pathname + url.search + location.hash;
    } catch { /* no address */ }
    return "/";
  }

  const form = main.querySelector("form"), err = main.querySelector(".err"), button = form.querySelector("button");
  form.elements.name.focus();
  form.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (button.disabled) return;
    const name = form.elements.name, password = form.elements.password;
    const empty = [name, password].find((x) => !x.value);
    if (empty) return empty.focus();
    err.textContent = "";
    button.disabled = true;
    try {
      const r = await fetch("/api/login", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ name: name.value, password: password.value }) });
      if (r.ok) return location.replace(next());
      err.textContent = message((await r.json()).error);
      password.select();
    } catch {
      err.textContent = tx`ClearPipe cannot be reached`;
    }
    button.disabled = false;
  });
})();
