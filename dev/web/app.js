(() => {
  const state = {
    pipelines: [],
    currentFile: null,
    graph: null,
    runParams: {}, // values given for a run, by file
    selectedNodeId: null,
    showPii: false,
    mainFocusMode: true,
    rightTab: "edit",
    rightPaneExpanded: false,
    previewEdit: null,
    opened: new Set(),    // subflow nodes shown with what is inside
    subflows: new Map(),  // by file
    previewSections: [],
    highlightedLintStage: null,
    panX: 30,
    panY: 50,
    zoom: 1,
    draggingNode: null,
    panning: null,
    panMoved: false,
    wiring: null,
    pendingAdd: null,
    mapperNodeId: null,
    mapperPortIdx: 0,
    mapperRows: [],
    activeExprInput: null,
    fsmNodeId: null,
    fsmRows: [],
    fsmExtraStates: [],
    fsmPools: [],
    fsmStateColMap: {},
    fsmSelectedNode: null,
    fsmFocusNameInput: false,
    fsmTableLocked: true,
    fsmView: "flow",
    fsmFocusMode: true,
    fsmZoom: 1,
    fsmCanvasBounds: { w: 1200, h: 560 },
    fsmSelectedRuleIdx: null,
    fsmWiring: null,
  };

  const $ = (id) => document.getElementById(id);

  function setStatus(label, kind = "ok") {
    const el = $("statusPill");
    el.textContent = label;
    el.className = `status-pill ${kind}`;
  }

  let toastTimer = null;
  function toast(msg, isErr = false) {
    const el = $("toast");
    el.textContent = msg;
    el.className = `toast ${isErr ? "err" : ""}`;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => el.classList.add("hidden"), Math.max(3000, String(msg).length * 60));
  }

  async function api(path, options = {}) {
    const res = await fetch(path, {
      headers: { "Content-Type": "application/json" },
      ...options,
    });
    const text = await res.text();
    let data;
    try { data = JSON.parse(text); } catch { data = { error: text }; }
    data = reply(data);
    if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
    return data;
  }

  function esc(s) {
    return String(s ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  // Initialization
  window.unsaved = () => (!!state.previewEdit && state.previewEdit.draft !== state.previewEdit.before) || !!tests?.dirty();
  let tests = null;

  async function init() {
    bindToolbar();
    bindCanvasInteractions();
    bindTabs();
    bindTests();
    bindPalette();
    bindMapperModal();
    bindFsmModal();
    bindAddStageModal();
    $("bizDateInput").addEventListener("input", () => { $("bizDateInput").dataset.typed = "1"; });

    try {
      const list = await api("/api/pipelines");
      state.pipelines = list;
      const sel = $("pipelineSelect");
      sel.innerHTML = list
        .map((p) => `<option value="${esc(p.file)}" title="${esc(p.file)}">${esc(p.id)}</option>`)
        .join("");
      // The schedule page links here with ?file=.
      const asked = new URLSearchParams(location.search).get("file");
      const preferred = asked ? list.find((p) => p.file === asked) : list.find((p) => p.file.includes("bank_eod_phase1")) || list[0];
      if (asked && !preferred) {
        // The frame of the page says that it is not there.
        setStatus(tx`Not found`, "err");
      } else if (preferred) {
        sel.value = preferred.file;
        const node = new URLSearchParams(location.search).get("node");
        await loadPipeline(preferred.file);
        if (node && state.graph?.nodes.some((n) => n.id === node)) {
          selectInspectorStage(node);
          fitCanvas();
        }
        tellRemarks(preferred.file);
      } else {
        setStatus(tx`Ready`, "ok");
        $("inspectorContent").innerHTML = `<div class="empty-state"><p>${esc(window.TEXT.make.empty)}</p><button type="button" class="btn btn-primary" data-new="pipeline">${esc(window.TEXT.make.pipeline.title)}</button></div>`;
      }
    } catch (e) {
      setStatus(tx`Load failed`, "err");
      toast(e.message, true);
    }
  }

  async function loadPipeline(file) {
    setStatus(tx`Loading…`, "busy");
    try {
      const g = await api(`/api/pipeline?file=${encodeURIComponent(file)}`);
      // The address says what is open, so a reload or a link from the schedule page finds it again.
      history.replaceState(null, "", `/?file=${encodeURIComponent(file)}`);
      state.currentFile = file;
      state.previewEdit = null;
      state.highlightedLintStage = null;
      state.opened.clear();
      applyGraph(g, true);
      tests.load(true);
      fitCanvas();
      setStatus(g.parse_error ? tx`Mistake in the file` : tx`Saved`, g.parse_error ? "err" : "ok");
    } catch (e) {
      setStatus(tx`Error`, "err");
      toast(e.message, true);
    }
  }

  // What a subflow file gives back is drawn like its inputs: one card for each output. A node cannot
  // have a dot in its name, so these ids are free. Saved positions use them too.
  const exitId = (name) => `outputs.${name}`;
  const isExit = (n) => n.stage_type === "output";
  // A file is read or written; the other names say themselves what they do.
  const kindName = (type) => {
    const kind = window.ICONS.NODE[type];
    return !kind ? type : ["Read", "Write"].includes(kind.group) ? `${window.TEXT.groups[kind.group]}: ${kind.name}` : kind.name;
  };
  const steps = (g) => g.nodes.filter((n) => !isExit(n));
  function addExits(g) {
    if (!g.exits) return g;
    const byId = new Map(g.nodes.map((n) => [n.id, n])), taken = [];
    const x = Math.max(0, ...g.nodes.map((n) => n.x)) + 290;
    for (const o of g.exits) {
      const [source, ...port] = o.from.split(".");
      let y = byId.get(source)?.y ?? 70;
      while (!o.position && taken.some((t) => Math.abs(t - y) < 105)) y += 105;
      const at = o.position || { x, y };
      taken.push(at.y);
      g.nodes.push({ id: exitId(o.name), stage_type: "output", category: "sink", summary: window.TEXT.exit.from(o.from), from: o.from, name: o.name, outputs: [], inputs: {}, pii_columns: [], lint_count: 0, ...at });
      if (byId.has(source)) g.edges.push({ id: exitId(o.name), source, source_port: port.join(".") || null, target: exitId(o.name), label: port.join("."), carries_pii: false });
    }
    const exits = g.nodes.filter(isExit);
    g.addExit = exits.length ? { x: exits[exits.length - 1].x, y: Math.max(...exits.map((n) => n.y)) + 100 } : { x, y: 70 };
    return g;
  }

  /** Save all outputs of the open file. `changed` is a function that is given the list. */
  async function saveExits(change, select) {
    const list = state.graph.exits.map((o) => ({ ...o }));
    change(list);
    setStatus("Saving...", "busy");
    try {
      const g = await api("/api/pipeline/outputs", { method: "POST", body: JSON.stringify({ file: state.currentFile, outputs: list.map(({ name, from }) => ({ name: name.trim(), from })) }) });
      // A new name keeps its place.
      let moved = false;
      for (const o of g.exits || []) {
        const old = list.find((l) => l.name.trim() === o.name)?.position;
        if (old && !o.position) { o.position = old; moved = true; }
      }
      state.selectedNodeId = select ? exitId(select.trim()) : null;
      applyGraph(g, true);
      if (moved) await saveLayout();
      setStatus(g.parse_error ? tx`Draft` : tx`Saved`, g.parse_error ? "busy" : "ok");
      if (g.parse_error) toast(g.parse_error, true);
    } catch (e) {
      setStatus(tx`Error`, "err");
      toast(e.message, true);
    }
  }
  /** Places an output can come from. */
  function exitSources() {
    const out = [];
    for (const s of steps(state.graph)) {
      if (!mayConnect(s, { stage_type: "output" })) continue;
      const ports = s.stage_type === "sink.db" ? ["reject"] : outputPorts(s);
      if (ports.length) out.push(...ports.map((p) => (p ? `${s.id}.${p}` : s.id)));
      else if (s.stage_type !== "subflow") out.push(s.id);
    }
    return out;
  }
  function addExit() {
    const g = state.graph, all = exitSources(), used = new Set(g.edges.map((e) => (e.source_port ? `${e.source}.${e.source_port}` : e.source)));
    if (!all.length) return toast(window.TEXT.exit.noNode, true);
    // What nothing reads yet is most likely what is to be given back.
    const from = [...all].reverse().find((s) => !used.has(s)) || all[all.length - 1];
    const word = from.split(".")[1] || "result";
    let name = word, n = 2;
    while (g.exits.some((o) => o.name === name)) name = `${word}${n++}`;
    return saveExits((l) => l.push({ name, from }), name);
  }

  function applyGraph(g, keepSelection = false) {
    addExits(g);
    state.graph = g;
    const items = window.projectItems?.() || [];
    g.datasets = items.filter((x) => x.kind === "dataset").map((x) => x.name);
    g.paramFiles = items.filter((x) => x.kind === "params").map((x) => x.name);
    g.rules = items.filter((x) => x.rules).map((x) => x.id);
    g.formats = items.filter((x) => x.kind === "format").map((x) => x.id);
    g.pipelines = (state.pipelines || []).map((p) => p.file).filter((f) => f !== g.file);
    if (!keepSelection || !g.nodes.some((n) => n.id === state.selectedNodeId)) {
      state.selectedNodeId = null;
    }

    // The date of the pipeline itself, unless someone has typed one.
    const date = $("bizDateInput"), biz = g.params?.find((p) => p.name === "biz_date");
    date.parentElement.hidden = !biz;
    if (!date.dataset.typed && /^\d{4}-\d{2}-\d{2}$/.test(biz?.default || "")) date.value = biz.default;

    $("pipelineMeta").textContent = tx`${g.id} v${g.version} · ${steps(g).length} steps · ${g.deterministic ? tx`Same result every time` : tx`Result may depend on the time of the run`}`;
    $("filePathBadge").textContent = g.file;

    const banner = $("parseBanner");
    if (g.parse_error) {
      banner.textContent = g.parse_error;
      banner.classList.remove("hidden");
    } else {
      banner.classList.add("hidden");
    }

    renderCanvas();
    renderInspector();
    renderLintDrawer();
    renderDocPreview(g.raw_md);
    window.refreshObjects?.();
  }

  // Subflows opened in place. The frame takes the room of the node, and what stands to the right
  // of it or below it moves aside; only on the screen, the saved positions stay as they are.
  const CARD_W = 224, CARD_H = 118, FRAME_TOP = 48, FRAME_PAD = 26;
  const left = (n) => n.x + (n.dx || 0);
  const top = (n) => n.y + (n.dy || 0);
  const right = (n) => left(n) + (n.frame ? n.frame.w : CARD_W);

  function makeRoom() {
    const nodes = state.graph.nodes;
    for (const n of nodes) { n.dx = n.dy = 0; n.frame = null; }
    for (const n of [...nodes].sort((a, b) => a.x - b.x || a.y - b.y)) {
      const inside = n.stage_type === "subflow" && state.opened.has(n.id) && state.subflows.get(n.config.pipe);
      if (!inside) continue;
      const xs = inside.nodes.map((m) => m.x), ys = inside.nodes.map((m) => m.y);
      const x0 = Math.min(...xs), y0 = Math.min(...ys);
      n.frame = {
        inside,
        x: FRAME_PAD - x0,
        y: FRAME_TOP + 10 - y0,
        w: Math.max(...xs) - x0 + CARD_W + FRAME_PAD * 2,
        h: Math.max(...ys) - y0 + CARD_H + FRAME_TOP + FRAME_PAD,
      };
      for (const m of nodes) {
        if (m === n) continue;
        if (m.x >= n.x + CARD_W / 2) m.dx += n.frame.w - CARD_W;
        else if (m.y > n.y && m.x > n.x - CARD_W) m.dy += Math.max(0, n.frame.h - CARD_H);
      }
    }
  }

  // Where a line starts and ends. A subflow has a row for each input and output; when it is open, lines
  // go to the cards of its own inputs and outputs.
  const ROW_TOP = 96, ROW_H = 20;
  function within(n, id) {
    const m = n.frame?.inside.nodes.find((x) => x.id === id);
    return m && { x: left(n) + n.frame.x + m.x, y: top(n) + n.frame.y + m.y + 46 };
  }
  function startOf(n, port) {
    const at = Math.max(0, (n.outputs || []).findIndex((o) => o.port === port));
    const inner = n.frame && within(n, exitId(n.outputs[at]?.port));
    if (inner) return { x: inner.x + CARD_W, y: inner.y };
    let y = 46;
    if (n.stage_type === "subflow" && n.outputs.length) y = ROW_TOP + at * ROW_H;
    else if (hasPorts(n) && port) y = 40 + at * 24;
    return { x: right(n), y: top(n) + y };
  }
  function endOf(n, alias) {
    const inner = n.frame && within(n, alias);
    if (inner) return inner;
    const at = n.stage_type === "subflow" ? (n.subflow?.inputs || []).indexOf(alias) : -1;
    return { x: left(n), y: top(n) + (at < 0 ? 46 : ROW_TOP + at * ROW_H) };
  }

  /** A point on the canvas as it would be saved, without the room made for frames. */
  function savedPoint(pt) {
    let { x, y } = pt;
    for (const n of state.graph.nodes.filter((m) => m.frame).sort((a, b) => b.x - a.x)) {
      if (x >= right(n)) x -= n.frame.w - CARD_W;
      else if (y >= top(n) + n.frame.h && x > left(n) - CARD_W) y -= n.frame.h - CARD_H;
    }
    return { x, y };
  }

  async function toggleSubflow(node) {
    if (!state.opened.delete(node.id)) {
      try {
        const g = await api(`/api/pipeline?file=${encodeURIComponent(node.config.pipe)}`);
        if (g.parse_error || !g.nodes.length) throw new Error(g.parse_error || window.TEXT.emptySubflow);
        addExits(g);
        state.subflows.set(node.config.pipe, g);
        state.opened.add(node.id);
      } catch (e) {
        toast(e.message, true);
        return;
      }
    }
    renderCanvas();
    if (node.frame) showFrame(node); else fitCanvas();
  }

  /** The frame in view, large enough to read even when that leaves its end outside. */
  function showFrame(node) {
    const vp = $("canvasViewport"), room = vp.clientWidth - 40;
    state.zoom = Math.min(1, Math.max(0.55, room / node.frame.w));
    state.panX = Math.round(20 - left(node) * state.zoom);
    state.panY = Math.round(Math.max(60, (vp.clientHeight - node.frame.h * state.zoom) / 2) - top(node) * state.zoom);
    updateWorldTransform();
  }

  function renderFrame(node) {
    const { icon, NODE } = window.ICONS, T = window.TEXT, f = node.frame, name = f.inside.id;
    const box = document.createElement("div");
    box.className = `subflow-frame${state.selectedNodeId === node.id ? " selected" : ""}`;
    box.style.cssText = `left:${left(node)}px;top:${top(node)}px;width:${f.w}px;height:${f.h}px`;
    $("framesLayer").appendChild(box);
    const bar = document.createElement("div");
    bar.className = "subflow-bar g-Execute";
    bar.style.cssText = `left:${left(node)}px;top:${top(node)}px;width:${f.w}px`;
    bar.innerHTML = `<span class="node-icon">${icon("subflow")}</span><strong>${esc(node.id)}</strong><span class="subflow-lock">${icon("lock", 14)}${T.readOnly}</span>
      <a href="/?file=${encodeURIComponent(node.config.pipe)}">${esc(T.openToEdit(name))}</a><button type="button" class="node-btn">${icon("shrink", 14)}${T.foldSubflow}</button>`;
    bar.querySelector("button").addEventListener("click", () => toggleSubflow(node));
    bar.addEventListener("mousedown", (e) => { if (!e.target.closest("a,button")) selectNode(node.id); });
    $("nodesLayer").appendChild(bar);
    for (const m of f.inside.nodes) {
      const kind = NODE[m.stage_type], card = document.createElement("div");
      card.className = `node-card inner g-${kind?.group || "Shape"}`;
      card.style.cssText = `left:${left(node) + f.x + m.x}px;top:${top(node) + f.y + m.y}px`;
      card.innerHTML = `<div class="node-stripe"></div><div class="node-head"><span class="node-icon" title="${esc(kind?.text || "")}">${icon(m.stage_type)}</span><div class="node-title" title="${esc(m.name || m.id)}">${esc(m.name || m.id)}</div></div>
        <div class="node-type" title="${esc(m.stage_type)}">${esc(kindName(m.stage_type))}</div><div class="node-summary" title="${esc(m.summary)}">${esc(m.summary)}</div>`;
      $("nodesLayer").appendChild(card);
    }
  }

  function innerEdges(node) {
    const f = node.frame, byId = new Map(f.inside.nodes.map((m) => [m.id, m]));
    return f.inside.edges.map((e) => {
      const a = byId.get(e.source), b = byId.get(e.target);
      if (!a || !b) return "";
      const ox = left(node) + f.x, oy = top(node) + f.y;
      const x = ox + a.x + CARD_W, y = oy + a.y + 46, X = ox + b.x, Y = oy + b.y + 46, d = Math.max(40, Math.abs(X - x) * 0.45);
      return `<path class="edge-path" d="M ${x} ${y} C ${x + d} ${y}, ${X - d} ${Y}, ${X} ${Y}" marker-end="url(#arrow)" />`;
    }).join("");
  }

  // Canvas Rendering
  function updateWorldTransform() {
    $("canvasWorld").style.transform = `translate(${state.panX}px, ${state.panY}px) scale(${state.zoom})`;
    $("zoomLabel").textContent = `${Math.round(state.zoom * 100)}%`;
  }

  function computeConnectedSet(targetId) {
    const set = new Set();
    if (!targetId || !state.graph) return set;
    set.add(targetId);
    for (const e of state.graph.edges) {
      if (e.source === targetId) set.add(e.target);
      if (e.target === targetId) set.add(e.source);
    }
    return set;
  }

  function applyMainFocusClasses() {
    const g = state.graph;
    if (!g) return;
    const focusActive = state.mainFocusMode && Boolean(state.selectedNodeId);
    const connected = focusActive ? computeConnectedSet(state.selectedNodeId) : null;
    document.querySelectorAll(".node-card").forEach((el) => {
      const id = el.dataset.id;
      el.classList.toggle("selected", state.selectedNodeId === id);
      el.classList.toggle("node-dim", Boolean(focusActive && !connected.has(id)));
    });
    renderEdges(new Map(g.nodes.map((n) => [n.id, n])));
  }

  function renderCanvas() {
    const g = state.graph;
    if (!g) return;
    updateWorldTransform();
    const nodesLayer = $("nodesLayer");
    nodesLayer.innerHTML = "";
    $("framesLayer").innerHTML = "";
    makeRoom();

    const byId = new Map(g.nodes.map((n) => [n.id, n]));
    const focusActive = state.mainFocusMode && Boolean(state.selectedNodeId);
    const connected = focusActive ? computeConnectedSet(state.selectedNodeId) : null;

    for (const node of g.nodes) {
      if (node.frame) {
        renderFrame(node);
        continue;
      }
      const card = document.createElement("div");
      const isReject = node.id.includes("reject") && node.stage_type.startsWith("sink.");
      const catClass = isReject ? "cat-reject" : `cat-${node.category}`;
      const piiActive = state.showPii && node.pii_columns.length > 0;
      const isDim = focusActive && !connected.has(node.id);
      card.className = `node-card ${catClass} g-${window.ICONS.NODE[node.stage_type]?.group || "Shape"}${state.selectedNodeId === node.id ? " selected" : ""}${isDim ? " node-dim" : ""}${piiActive ? " pii-highlight" : ""}`;
      card.dataset.id = node.id;
      card.tabIndex = 0;
      card.setAttribute("role", "group");
      card.setAttribute("aria-label", `${kindName(node.stage_type)}: ${node.name || node.id}`);
      card.addEventListener("focus", () => { if (card.matches(":focus-visible")) keepFocusInSight(card); });
      card.addEventListener("keydown", (e) => { if (e.key === "Enter" && e.target === card) selectNode(node.id); });
      card.style.left = `${left(node)}px`;
      card.style.top = `${top(node)}px`;

      const badges = [];
      if (node.pii_role === "origin") {
        badges.push(`<span class="badge badge-pii-origin" title="${tx`Columns with PII here: ${esc(node.pii_columns.join(", "))}`}">${tx`PII source`}</span>`);
      } else if (node.pii_role === "protected") {
        const lbl = node.pii_protection === "mask" ? tx`Masked` : tx`Token`;
        badges.push(`<span class="badge badge-pii-safe" title="${tx`Made safe by pii_policy=${esc(node.pii_protection || "")}`}">✓ ${lbl}</span>`);
      } else if (node.pii_role === "passthrough") {
        badges.push(`<span class="badge badge-pii-pass" title="${tx`PII that comes from an earlier step: ${esc(node.pii_columns.join(", "))}`}">PII</span>`);
      }
      const nodeLint = g.lint.filter((d) => parseDiagLocation(d.stage).nodeId === node.id);
      if (node.lint_error || node.lint_count > 0) {
        const firstStage = nodeLint[0]?.stage || node.id;
        const tip = nodeLint.length
          ? nodeLint.map((d) => `[${d.code}] ${d.stage}: ${d.message}`).join("\n") + tx`
(click to see where, and what to do)`
          : tx`Click to see what lint found`;
        const cls = node.lint_error ? "badge-err" : "badge-warn";
        const txt = node.lint_error ? `!${node.lint_count}` : `▲${node.lint_count}`;
        badges.push(`<button type="button" class="badge ${cls} badge-clickable" data-lint-node="${esc(node.id)}" data-lint-stage="${esc(firstStage)}" title="${esc(tip)}">${txt}</button>`);
      }

      // exec.db can run before a source.db and after a sink.db.
      const showIn = !isEntry(node) || node.stage_type === "source.db" || asksEach(node);
      const showOut = !isExit(node) && (!node.stage_type.startsWith("sink.") || node.stage_type === "sink.db");
      const isMap = node.stage_type === "transform.map";
      const isFsm = node.stage_type === "transform.fsm";
      const hasMultiPorts = hasPorts(node) && node.outputs.length > 0;

      let handlesHtml = "";
      const T = window.TEXT, given = node.stage_type === "subflow" ? node.subflow?.inputs || [] : [];
      const rows = node.stage_type === "subflow" ? Math.max(given.length, node.outputs.length) : 0;
      if (rows) {
        card.style.minHeight = `${ROW_TOP + rows * ROW_H + 24}px`;
        const row = (names, side) => names.map((name, i) => `<span class="sub-port ${side}" style="top:${ROW_TOP - 9 + i * ROW_H}px" title="${esc(side === "in" ? T.exit.takes(name) : T.exit.gives(name))}">${esc(name)}</span>`).join("");
        handlesHtml += row(given, "in") + row(node.outputs.map((o) => o.port), "out");
        handlesHtml += given.map((name, i) => `<div class="port-in-chip" style="top:${ROW_TOP - 6 + i * ROW_H}px" data-handle="in" data-node="${esc(node.id)}" data-alias="${esc(name)}" title="${esc(T.exit.takes(name))}"></div>`).join("");
        handlesHtml += node.outputs.map((o, i) => `<div class="port-out-chip" style="top:${ROW_TOP - 6 + i * ROW_H}px" data-handle="out" data-node="${esc(node.id)}" data-port="${esc(o.port)}" title="${esc(T.exit.gives(o.port))}"></div>`).join("");
      }
      if (showIn && !given.length) handlesHtml += `<div class="handle handle-in" data-handle="in" data-node="${esc(node.id)}" title="${tx`Drop a line here to connect`}"></div>`;
      if (hasMultiPorts && !rows) {
        card.style.minHeight = `${Math.max(118, 52 + node.outputs.length * 24)}px`;
        node.outputs.forEach((o, idx) => {
          const top = 34 + idx * 24;
          handlesHtml += `<div class="port-out-chip" style="top:${top}px" data-handle="out" data-node="${esc(node.id)}" data-port="${esc(o.port)}" title="${tx`Output ${esc(o.port)} (drag to connect)`}"></div>`;
        });
      } else if (showOut && !hasMultiPorts) {
        handlesHtml += `<div class="handle handle-out" data-handle="out" data-node="${esc(node.id)}" title="${tx`Drag to connect`}"></div>`;
      }

      card.innerHTML = `
        <div class="node-stripe"></div>
        <div class="node-head" data-drag="${esc(node.id)}">
          <span class="node-icon" title="${esc(window.ICONS.NODE[node.stage_type]?.text || "")}">${window.ICONS.icon(node.stage_type)}</span>
          <div class="node-title" title="${esc(node.name || node.id)}">${esc(node.name || node.id)}</div>
          <div class="node-badges">${badges.join("")}</div>
        </div>
        <div class="node-type" title="${esc(node.stage_type)}">${esc(isExit(node) ? T.exit.kind : kindName(node.stage_type))}</div>
        <div class="node-summary" title="${esc(node.summary)}">${esc(node.summary)}</div>
        <div class="node-actions"${isExit(node) ? " hidden" : ""}>
          <button class="node-btn" data-act="inspect" data-node="${esc(node.id)}">${tx`Inspect`}</button>
          ${isMap ? `<button class="node-btn map-btn" data-act="map" data-node="${esc(node.id)}">${tx`Mapper`}</button>` : ""}
          ${isFsm ? `<button class="node-btn fsm-btn" data-act="fsm" data-node="${esc(node.id)}">FSM</button>` : ""}
          ${node.stage_type === "subflow" ? `<button class="node-btn" data-act="inside" data-node="${esc(node.id)}">${window.TEXT.showInside}</button>` : ""}
          ${canPeek(node) ? `<button class="node-btn" data-act="peek" data-node="${esc(node.id)}">${tx`Peek`}</button><button class="node-btn" data-act="all" data-node="${esc(node.id)}">${window.TEXT.allData.open}</button>` : ""}
        </div>
        ${handlesHtml}
      `;

      card.addEventListener("mousedown", (e) => {
        if (e.target.closest("[data-act]") || e.target.closest("[data-handle]") || e.target.closest("[data-lint-node]")) return;
        selectNode(node.id, { scrollPreview: true });
        if (e.target.closest("[data-drag]")) {
          e.stopPropagation();
          state.draggingNode = {
            node,
            el: card,
            startX: e.clientX,
            startY: e.clientY,
            origX: node.x,
            origY: node.y,
          };
        }
      });

      card.querySelectorAll("[data-lint-node]").forEach((btn) => {
        btn.addEventListener("click", (e) => {
          e.stopPropagation();
          focusLintIssue(btn.dataset.lintNode, btn.dataset.lintStage);
        });
      });

      card.querySelectorAll("[data-act]").forEach((btn) => {
        btn.addEventListener("click", (e) => {
          e.stopPropagation();
          const act = btn.dataset.act;
          if (act === "inside") {
            toggleSubflow(node);
          } else if (act === "inspect") {
            selectNode(node.id, { openTab: "edit", focusName: true });
          } else if (act === "map") {
            state.selectedNodeId = node.id;
            applyMainFocusClasses();
            openMapper(node.id);
          } else if (act === "fsm") {
            state.selectedNodeId = node.id;
            applyMainFocusClasses();
            openFsmModal(node.id);
          } else if (act === "all") {
            state.selectedNodeId = node.id;
            applyMainFocusClasses();
            allDataOf(isMap && node.outputs[0] ? `${node.id}.${node.outputs[0].port}` : node.id);
          } else if (act === "peek") {
            state.selectedNodeId = node.id;
            applyMainFocusClasses();
            const target = isMap && node.outputs[0] ? `${node.id}.${node.outputs[0].port}` : node.id;
            peekStage(target);
          }
        });
      });

      card.querySelectorAll('[data-handle="out"]').forEach((h) => {
        h.addEventListener("mousedown", (e) => {
          e.stopPropagation();
          const port = h.dataset.port || null;
          const pt = worldPoint(e.clientX, e.clientY);
          state.wiring = {
            source: node.id,
            sourcePort: port,
            startX: right(node),
            startY: top(node) + parseInt(h.style.top || "46", 10) + 6,
            curX: pt.x,
            curY: pt.y,
          };
          renderEdges(byId);
        });
      });

      card.querySelectorAll('[data-handle="in"]').forEach((h) => {
        h.addEventListener("mouseup", async (e) => {
          if (!state.wiring) return;
          e.stopPropagation();
          const w = state.wiring;
          state.wiring = null;
          const from = byId.get(w.source);
          if (w.source === node.id || !from || !mayConnect(from, node)) {
            if (from && w.source !== node.id) toast(isExit(node) ? window.TEXT.exit.notFrom :tx`These two steps cannot be connected this way: nothing comes after a file output, and exec.db goes after a sink.db or before a source.db`, true);
            renderEdges(byId);
            return;
          }
          await connectEdge(w.source, w.sourcePort, node.id, h.dataset.alias || null);
        });
      });

      nodesLayer.appendChild(card);
    }

    if (g.exits) {
      const T = window.TEXT.exit, add = document.createElement("div");
      const beside = g.nodes.filter(isExit).pop();
      add.className = `add-exit${g.exits.length ? "" : " none"}`;
      add.style.cssText = `left:${g.addExit.x + (beside?.dx || 0)}px;top:${g.addExit.y + (beside?.dy || 0)}px`;
      add.innerHTML = `${g.exits.length ? "" : `<p><b>${T.none}</b><br>${T.noneWhy}</p>`}<button type="button" class="node-btn">${T.add}</button>`;
      add.querySelector("button").addEventListener("click", addExit);
      add.addEventListener("mousedown", (e) => e.stopPropagation());
      nodesLayer.appendChild(add);
    }

    $("canvasHint").hidden = !!g.nodes.length || !!g.parse_error;
    renderEdges(byId);
  }

  function renderEdges(byId) {
    const svg = $("edgesSvg");
    const defs = svg.querySelector("defs").outerHTML;
    let html = defs;
    const g = state.graph;
    if (!g) return;

    const focusActive = state.mainFocusMode && Boolean(state.selectedNodeId);

    for (const edge of g.edges) {
      const src = byId.get(edge.source);
      const dst = byId.get(edge.target);
      if (!src || !dst) continue;

      const { x: sx, y: sy } = startOf(src, edge.source_port);
      const { x: tx, y: ty } = endOf(dst, edge.target_alias);
      const dx = Math.max(55, Math.abs(tx - sx) * 0.45);
      const pii = state.showPii && edge.carries_pii;
      const touches = focusActive && (edge.source === state.selectedNodeId || edge.target === state.selectedNodeId);
      const dim = focusActive && !touches;
      const marker = pii ? "url(#arrow-pii)" : touches ? "url(#arrow-wire)" : "url(#arrow)";
      const cls = `edge-path${pii ? " pii-edge" : ""}${touches && !pii ? " edge-focus" : ""}${dim ? " edge-dim" : ""}`;
      html += `<path class="${cls}" d="M ${sx} ${sy} C ${sx + dx} ${sy}, ${tx - dx} ${ty}, ${tx} ${ty}" marker-end="${marker}" />`;

      if (edge.label) {
        const mx = (sx + tx) / 2;
        const my = (sy + ty) / 2 - 6;
        const w = Math.max(36, edge.label.length * 6.5 + 10);
        html += `<g class="edge-lbl-group${dim ? " edge-dim" : ""}">`;
        html += `<rect class="edge-label-bg" x="${mx - w / 2}" y="${my - 10}" width="${w}" height="16" rx="4" />`;
        html += `<text class="edge-label" x="${mx}" y="${my + 2}" text-anchor="middle">${esc(edge.label)}</text>`;
        html += `</g>`;
      }
    }

    html += g.nodes.filter((n) => n.frame).map(innerEdges).join("");

    if (state.wiring) {
      const w = state.wiring;
      const dx = Math.max(40, Math.abs(w.curX - w.startX) * 0.4);
      html += `<path class="temp-wire" d="M ${w.startX} ${w.startY} C ${w.startX + dx} ${w.startY}, ${w.curX - dx} ${w.curY}, ${w.curX} ${w.curY}" marker-end="url(#arrow-wire)" />`;
    }

    svg.innerHTML = html;
  }

  function worldPoint(clientX, clientY) {
    const rect = $("canvasViewport").getBoundingClientRect();
    return {
      x: (clientX - rect.left - state.panX) / state.zoom,
      y: (clientY - rect.top - state.panY) / state.zoom,
    };
  }

  function bindCanvasInteractions() {
    const vp = $("canvasViewport");
    vp.addEventListener("mousedown", (e) => {
      if (e.target === vp || e.target === $("canvasWorld") || e.target === $("nodesLayer")) {
        state.panMoved = false;
        state.panning = {
          startX: e.clientX,
          startY: e.clientY,
          origX: state.panX,
          origY: state.panY,
        };
      }
    });

    window.addEventListener("mousemove", (e) => {
      if (state.draggingNode) {
        const d = state.draggingNode;
        d.node.x = Math.max(10, Math.round(d.origX + (e.clientX - d.startX) / state.zoom));
        d.node.y = Math.max(10, Math.round(d.origY + (e.clientY - d.startY) / state.zoom));
        d.el.style.left = `${left(d.node)}px`;
        d.el.style.top = `${top(d.node)}px`;
        renderEdges(new Map(state.graph.nodes.map((n) => [n.id, n])));
      } else if (state.panning) {
        const dx = e.clientX - state.panning.startX;
        const dy = e.clientY - state.panning.startY;
        if (Math.hypot(dx, dy) > 4) state.panMoved = true;
        state.panX = state.panning.origX + dx;
        state.panY = state.panning.origY + dy;
        updateWorldTransform();
      } else if (state.wiring) {
        const pt = worldPoint(e.clientX, e.clientY);
        state.wiring.curX = pt.x;
        state.wiring.curY = pt.y;
        renderEdges(new Map(state.graph.nodes.map((n) => [n.id, n])));
      }
    });

    window.addEventListener("mouseup", async () => {
      if (state.draggingNode) {
        const { node, origX, origY } = state.draggingNode, moved = node.x !== origX || node.y !== origY;
        state.draggingNode = null;
        if (state.opened.size) renderCanvas();
        placePane();
        if (moved) await saveLayout();
      }
      if (state.panning) {
        const wasClick = !state.panMoved;
        state.panning = null;
        if (wasClick && state.selectedNodeId !== null) {
          selectNode(null);
        }
      }
      if (state.wiring) {
        state.wiring = null;
        if (state.graph) renderEdges(new Map(state.graph.nodes.map((n) => [n.id, n])));
      }
    });

    vp.addEventListener("wheel", (e) => {
      e.preventDefault();
      const delta = e.deltaY < 0 ? 1.08 : 0.92;
      state.zoom = Math.min(2.0, Math.max(0.25, state.zoom * delta));
      updateWorldTransform();
    }, { passive: false });

    vp.addEventListener("dragover", (e) => e.preventDefault());
    vp.addEventListener("drop", (e) => {
      e.preventDefault();
      const stageType = e.dataTransfer.getData("text/stage-type"), file = e.dataTransfer.files[0];
      if ((!stageType && !file) || !state.currentFile) return;
      const pt = savedPoint(worldPoint(e.clientX, e.clientY));
      if (file) return addFile(file, Math.round(pt.x), Math.round(pt.y));
      openAddStageModal(stageType, Math.round(pt.x), Math.round(pt.y));
    });
  }

  async function saveLayout() {
    if (!state.graph) return;
    const positions = {};
    for (const n of state.graph.nodes) {
      positions[n.id] = { x: n.x, y: n.y };
    }
    try {
      await api("/api/pipeline/layout", {
        method: "POST",
        body: JSON.stringify({ file: state.currentFile, positions }),
      });
      setStatus(tx`Layout saved`, "ok");
    } catch (e) {
      toast(e.message, true);
    }
  }

  async function connectEdge(source, sourcePort, target, targetAlias = null) {
    const type = (id) => state.graph.nodes.find((x) => x.id === id)?.stage_type;
    if (type(target) === "output") {
      const { name } = state.graph.nodes.find((x) => x.id === target);
      const from = type(source) === "sink.db" ? `${source}.reject` : sourcePort ? `${source}.${sourcePort}` : source;
      return saveExits((l) => { l.find((o) => o.name === name).from = from; }, name);
    }
    if (type(source) === "sink.db" && type(target) !== "exec.db") sourcePort = "reject";
    if (type(target) === "subflow" && !targetAlias) {
      const t = state.graph.nodes.find((x) => x.id === target);
      targetAlias = t.subflow?.inputs.find((a) => !t.inputs[a]) || null;
      if (!targetAlias) return toast(t.subflow ? tx`Every input of this subflow is already connected` : tx`Choose the file of the subflow on the right first`, true);
    }
    setStatus("Connecting...", "busy");
    try {
      const g = await api("/api/pipeline/connect", {
        method: "POST",
        body: JSON.stringify({
          file: state.currentFile,
          source,
          source_port: sourcePort,
          target,
          target_alias: targetAlias,
        }),
      });
      applyGraph(g, true);
      setStatus(tx`Connected`, "ok");
      toast(tx`Connected ${source}${sourcePort ? "." + sourcePort : ""} → ${target}`);
    } catch (e) {
      setStatus(tx`Error`, "err");
      toast(e.message, true);
    }
  }

  async function renameStage(oldId, rawNewId) {
    const newId = String(rawNewId || "").trim();
    if (!newId) {
      toast(tx`A step needs a name`, true);
      return;
    }
    if (!/^[A-Za-z0-9_]+$/.test(newId)) {
      toast(tx`Only letters, digits and _ in the name of a step`, true);
      return;
    }
    if (newId === oldId) {
      toast(tx`The name is the same`);
      return;
    }
    setStatus("Renaming...", "busy");
    try {
      const g = await api("/api/pipeline/rename-node", {
        method: "POST",
        body: JSON.stringify({ file: state.currentFile, old_id: oldId, new_id: newId }),
      });
      state.selectedNodeId = newId;
      applyGraph(g, true);
      setStatus(g.parse_error ? tx`Draft` : tx`Saved`, g.parse_error ? "busy" : "ok");
      toast(tx`Renamed: ${oldId} → ${newId}`);
    } catch (e) {
      setStatus(tx`Error`, "err");
      toast(e.message, true);
    }
  }

  // The panel at the right comes with a chosen step, which leaves the picture more room. The button
  // keeps it open, for the settings of the pipeline itself.
  let paneOnCall = localStorage.getItem("clearpipe.pane") !== "open";
  // In a small window it lies over the picture, so it has to be so.
  const small = matchMedia("(max-width: 900px)");
  function placePane() {
    const reads = state.rightTab === "preview" && !small.matches;
    const away = (paneOnCall || small.matches) && !!state.graph?.nodes.length && !state.selectedNodeId && !reads, box = document.querySelector(".workspace");
    const button = $("paneBtn");
    button.innerHTML = `${window.ICONS.icon("pane", 15)}<span>${tx`Pipeline settings`}</span>`;
    button.title = paneOnCall ? tx`Show the settings of the pipeline and keep the panel at the right open` : tx`Show the panel at the right only for a chosen step`;
    button.setAttribute("aria-pressed", String(!paneOnCall));
    box.classList.toggle("pane-away", away);
    if (!away && !state.draggingNode) keepInSight();
  }
  function keepFocusInSight(card) {
    const c = card.getBoundingClientRect(), seen = $("canvasViewport").getBoundingClientRect();
    // The browser may have scrolled the picture itself, which moves everything that is drawn on it.
    $("canvasViewport").scrollTo(0, 0);
    if (c.left < seen.left || c.right > seen.right) state.panX += Math.round(seen.left + seen.width / 2 - (c.left + c.right) / 2);
    if (c.top < seen.top + 40 || c.bottom > seen.bottom) state.panY += Math.round(seen.top + seen.height / 2 - (c.top + c.bottom) / 2);
    updateWorldTransform();
  }
  /** The chosen card must not lie under the panel that has just come. */
  function keepInSight() {
    const card = document.querySelector(".node-card.selected")?.getBoundingClientRect(), seen = $("canvasViewport").getBoundingClientRect();
    if (!card || !seen.width) return;
    const over = card.right > seen.right - 12 ? seen.right - 12 - card.right : card.left < seen.left + 12 ? seen.left + 12 - card.left : 0;
    if (!over) return;
    state.panX += Math.round(card.width > seen.width - 24 ? seen.left + 12 - card.left : over);
    updateWorldTransform();
  }

  // Unified Node Selection (syncs Canvas Focus + Inspector + Preview MD)
  function selectNode(nodeId, { scrollPreview = true, openTab = null, focusName = false } = {}) {
    state.selectedNodeId = nodeId || null;
    applyMainFocusClasses();
    renderInspector();
    if (openTab) {
      setRightTab(openTab, false);
    }
    if (state.rightTab === "preview") {
      requestAnimationFrame(() => syncPreviewToNode(state.selectedNodeId, scrollPreview));
    } else {
      syncPreviewToNode(state.selectedNodeId, false);
    }
    if (focusName && state.rightTab === "edit") {
      const nameInp = $("inspStageName");
      if (nameInp) nameInp.focus();
    }
  }

  function selectInspectorStage(stageId) {
    selectNode(stageId, { scrollPreview: true });
  }

  function renderStagePillHtml(s) {
    const isReject = s.id.includes("reject") && s.stage_type.startsWith("sink.");
    return `
      <button class="insp-stage-pill g-${window.ICONS.NODE[s.stage_type]?.group || "Shape"}" data-pick-stage="${esc(s.id)}">
        <span class="insp-stage-pill-left">
          <span class="insp-stage-icon${isReject ? " reject" : ""}">${window.ICONS.icon(s.stage_type, 16)}</span>
          <strong>${esc(s.name || s.id)}</strong>
        </span>
        <span class="insp-stage-type">${esc(isExit(s) ? s.from : s.stage_type)}</span>
      </button>`;
  }

  // Diagnostic & Warning Location Helpers
  function parseDiagLocation(stageRef) {
    const raw = String(stageRef || "");
    const dot = raw.indexOf(".");
    if (dot >= 0) {
      return { nodeId: raw.slice(0, dot), sub: raw.slice(dot + 1) };
    }
    return { nodeId: raw, sub: null };
  }

  function formatDiagLocation(stageRef) {
    const { nodeId, sub } = parseDiagLocation(stageRef);
    return sub ? tx`Step <code>${esc(nodeId)}</code> → <code>${esc(sub)}</code>` : tx`Step <code>${esc(nodeId)}</code>`;
  }

  function pulseElement(el) {
    if (!el) return;
    el.classList.remove("lint-pulse");
    void el.offsetWidth;
    el.classList.add("lint-pulse");
    setTimeout(() => el.classList.remove("lint-pulse"), 2400);
  }

  function renderDiagCardHtml(d, { highlight = false } = {}) {
    const loc = parseDiagLocation(d.stage);
    const isErr = d.severity === "ERROR";
    const nodeObj = state.graph?.nodes.find((x) => x.id === loc.nodeId);
    const isMap = nodeObj?.stage_type === "transform.map";
    const isFsm = nodeObj?.stage_type === "transform.fsm";
    const hlCls = highlight ? " diag-highlight" : "";
    return `
      <div class="diag-card${isErr ? " is-err" : ""}${hlCls}" data-diag-stage="${esc(d.stage)}">
        <div class="diag-card-head">
          <div class="diag-card-title">
            <span class="badge ${isErr ? "badge-err" : "badge-warn"}">${esc(d.code)}</span>
            <span class="diag-loc">${formatDiagLocation(d.stage)}</span>
          </div>
        </div>
        <div class="diag-msg">${esc(d.message)}</div>
        ${d.suggestion ? `<div class="diag-suggestion">${tx`💡 Suggestion: ${esc(d.suggestion)}`}</div>` : ""}
        <div class="diag-actions">
          ${nodeObj ? `<button type="button" class="preview-mini-btn" data-lint-jump-node="${esc(loc.nodeId)}" data-lint-stage="${esc(d.stage)}">${tx`Go to the step`}</button>` : ""}
          ${nodeObj ? `<button type="button" class="preview-mini-btn edit-btn" data-lint-edit-md="${esc(loc.nodeId)}" data-lint-stage="${esc(d.stage)}">${tx`Change in Markdown`}</button>` : ""}
          ${isMap ? `<button type="button" class="preview-mini-btn" data-lint-open-mapper="${esc(loc.nodeId)}">${tx`Open Mapper`}</button>` : ""}
          ${isFsm ? `<button type="button" class="preview-mini-btn" data-lint-open-fsm="${esc(loc.nodeId)}">${tx`Open FSM`}</button>` : ""}
        </div>
      </div>`;
  }

  function bindDiagCardEvents(container) {
    if (!container) return;
    container.querySelectorAll("[data-lint-jump-node]").forEach((btn) => {
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        focusLintIssue(btn.dataset.lintJumpNode, btn.dataset.lintStage);
      });
    });
    container.querySelectorAll("[data-lint-edit-md]").forEach((btn) => {
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        state.highlightedLintStage = btn.dataset.lintStage || btn.dataset.lintEditMd;
        renderLintDrawer();
        openPreviewNodeEdit(btn.dataset.lintEditMd);
      });
    });
    container.querySelectorAll("[data-lint-open-mapper]").forEach((btn) => {
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        const nid = btn.dataset.lintOpenMapper;
        selectNode(nid, { scrollPreview: false });
        openMapper(nid);
      });
    });
    container.querySelectorAll("[data-lint-open-fsm]").forEach((btn) => {
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        const nid = btn.dataset.lintOpenFsm;
        selectNode(nid, { scrollPreview: false });
        openFsmModal(nid);
      });
    });
  }

  function focusLintIssue(nodeIdOrNull, stageRef = null) {
    const g = state.graph;
    if (!g) return;
    let targetNodeId = nodeIdOrNull || null;
    let targetStage = stageRef || null;

    if (!targetNodeId && g.lint.length > 0) {
      const uniqueNodes = [...new Set(g.lint.map((d) => parseDiagLocation(d.stage).nodeId))];
      if (uniqueNodes.length === 1) {
        targetNodeId = uniqueNodes[0];
        targetStage = targetStage || g.lint[0].stage;
      } else {
        targetStage = targetStage || g.lint[0].stage;
      }
    }

    state.highlightedLintStage = targetStage || targetNodeId || null;
    openDrawerTab("lint");
    renderLintDrawer();

    if (targetNodeId && g.nodes.some((x) => x.id === targetNodeId)) {
      selectNode(targetNodeId, { openTab: "edit", scrollPreview: false });
      const diag = g.lint.find((d) => d.stage === targetStage) || g.lint.find((d) => parseDiagLocation(d.stage).nodeId === targetNodeId);
      if (diag) {
        toast(tx`⚠ ${diag.stage}: ${diag.message}`);
      }
      requestAnimationFrame(() => {
        const sec = $("inspLintSection");
        if (sec) {
          sec.scrollIntoView({ behavior: "smooth", block: "nearest" });
          pulseElement(sec);
        }
      });
    } else if (g.lint.length > 0) {
      setRightTab("edit", false);
      requestAnimationFrame(() => {
        const box = $("overviewLintBox");
        if (box) {
          box.scrollIntoView({ behavior: "smooth", block: "nearest" });
          pulseElement(box);
        }
      });
      toast(tx`${g.lint.length} problems. The places and suggestions are on the right and under Lint & PII below`);
    }
  }

  // Nodes drawn with one point per output.
  const hasPorts = (n) => ["transform.map", "transform.waterfall", "subflow"].includes(n.stage_type);

  // Outputs that can be wired by name; an empty name is the node's main output.
  function outputPorts(n) {
    if (hasPorts(n)) return n.outputs.map((o) => o.port);
    return n.stage_type === "transform.lookup" && n.config?.on_miss === "reject" ? ["", "reject"] : [];
  }

  // Input names to choose from when wiring a node with several inputs.
  const INPUT_NAMES = {
    "transform.lookup": ["main", "ref"],
    "transform.join": ["left", "right"],
    "transform.change_capture": ["before", "after"],
    "transform.waterfall": ["supply", "demand", "links"],
  };

  // Further inputs of a join or lookup are called right2, right3 and so on; one more can be added.
  function inputNames(n) {
    if (n.stage_type === "subflow") return n.subflow?.inputs;
    const names = INPUT_NAMES[n.stage_type];
    if (!["transform.join", "transform.lookup"].includes(n.stage_type)) return names;
    const further = (n.config?.more || []).length + (n.config?.[names[0]] && n.config?.[names[1]] ? 1 : 0);
    return [...names, ...Array.from({ length: further }, (_, i) => `${names[1]}${i + 2}`)];
  }
  // Where rows begin: a source, or what this file is given when it is used as a subflow.
  const isEntry = (n) => n.stage_type.startsWith("source.") || n.stage_type === "input";
  // A source that asks a REST or SOAP service can ask about each row of an earlier step.
  const asksEach = (n) => n.stage_type === "source.file" && !!n.config?.connection;
  const canPeek = (n) => !n.stage_type.startsWith("sink.") && !["exec.db", "input", "output"].includes(n.stage_type);

  // Whether a line may be drawn from one node to another. Lines with exec.db carry no rows, only the order.
  // From a sink.db only the rows that do not fit the table come out.
  function mayConnect(from, to) {
    if (from.stage_type === "output" || (from.stage_type === "input" && to.stage_type === "output")) return false;
    if (to.stage_type === "exec.db") return ["sink.db", "exec.db"].includes(from.stage_type);
    if (from.stage_type === "exec.db") return to.stage_type === "source.db";
    return (from.stage_type === "sink.db" || !from.stage_type.startsWith("sink.")) && (!isEntry(to) || asksEach(to));
  }

  function renderExit(box, n) {
    const T = window.TEXT.exit, all = exitSources(), known = all.includes(n.from);
    box.innerHTML = `<div class="info-box"><div class="insp-head-row"><span class="pill">${T.kind}</span><button id="exitBack" class="btn btn-ghost btn-sm">${paneOnCall || small.matches ? tx`Close` : tx`← Overview`}</button></div>
      <form id="exitForm" class="exit-form"><label>${T.name}<input id="exitName" type="text" value="${esc(n.name)}" spellcheck="false" pattern="[A-Za-z0-9_]+" title="${T.nameRule}" required /></label>
      <label>${T.source}<select id="exitFrom">${known ? "" : `<option value="${esc(n.from)}">${esc(T.missing(n.from))}</option>`}${all.map((s) => `<option${s === n.from ? " selected" : ""}>${esc(s)}</option>`).join("")}</select></label>
      <div class="insp-quick-actions"><button class="btn btn-primary btn-sm">${window.TEXT.map.save}</button><button type="button" id="exitDelete" class="btn btn-danger btn-sm">${T.remove}</button></div></form>
      <p class="muted">${T.what}</p><p class="muted">${T.used}</p></div>`;
    $("exitBack").addEventListener("click", () => selectNode(null));
    $("exitForm").addEventListener("submit", (e) => {
      e.preventDefault();
      const name = $("exitName").value, from = $("exitFrom").value;
      saveExits((l) => Object.assign(l.find((o) => o.name === n.name), { name, from }), name);
    });
    $("exitDelete").addEventListener("click", () => saveExits((l) => l.splice(l.findIndex((o) => o.name === n.name), 1), null));
  }

  function renderInspector() {
    const box = $("inspectorContent");
    const g = state.graph;
    placePane();
    if (!g) {
      box.innerHTML = `<div class="empty-state">${tx`No pipeline is open.`}</div>`;
      return;
    }

    if (!state.selectedNodeId) {
      const sources = g.nodes.filter(isEntry);
      const transforms = g.nodes.filter((x) => !isEntry(x) && !isExit(x) && !x.stage_type.startsWith("sink."));
      const sinks = g.nodes.filter((x) => x.stage_type.startsWith("sink."));
      const lintErrs = g.lint.filter((d) => d.severity === "ERROR").length;
      const lintWarns = g.lint.length - lintErrs;
      const lintStatCls = lintErrs ? " clickable has-err" : lintWarns ? " clickable has-warn" : " clickable";

      let html = `
        <div class="info-box">
          <h4>${esc(g.id)} · v${esc(g.version)}</h4>
          <div class="pill-row">
            ${g.deterministic ? `<span class="pill">${tx`Same result every time`}</span>` : ""}
            ${lintErrs ? `<button type="button" id="overviewLintPill" class="badge badge-err badge-clickable" title="${tx`Click to see where the errors are and what to do`}">! ${tx`${lintErrs} errors`}</button>` : lintWarns ? `<button type="button" id="overviewLintPill" class="badge badge-warn badge-clickable" title="${tx`Click to see where the warnings are and what to do`}">▲ ${tx`${lintWarns} warnings`}</button>` : `<span class="badge badge-ok">${tx`Lint: no problems`}</span>`}
          </div>
          <div class="insp-stats-grid">
            <div class="insp-stat-box"><strong>${steps(g).length}</strong><span>${tx`Steps`}</span></div>
            <div class="insp-stat-box"><strong>${g.edges.length}</strong><span>${tx`Connections`}</span></div>
            <div id="overviewLintStat" class="insp-stat-box${lintStatCls}" title="${tx`Click to see where the problems are and what to do`}"><strong>${g.lint.length}</strong><span>Lint</span></div>
          </div>
        </div>
        ${g.lint.length > 0 ? `
          <div class="info-box" id="overviewLintBox">
            <h4>${tx`Errors and warnings (${g.lint.length})`}</h4>
            ${g.lint.map((d) => renderDiagCardHtml(d, { highlight: state.highlightedLintStage === d.stage })).join("")}
          </div>
        ` : ""}
        <div class="info-box">
          <h4>${tx`Go to a step`}</h4>
          ${sources.length ? `<div class="insp-stage-group-title">${tx`Sources (${sources.length})`}</div><div class="insp-stage-list">${sources.map(renderStagePillHtml).join("")}</div>` : ""}
          ${transforms.length ? `<div class="insp-stage-group-title">${tx`Work (${transforms.length})`}</div><div class="insp-stage-list">${transforms.map(renderStagePillHtml).join("")}</div>` : ""}
          ${sinks.length ? `<div class="insp-stage-group-title">${tx`Outputs (${sinks.length})`}</div><div class="insp-stage-list">${sinks.map(renderStagePillHtml).join("")}</div>` : ""}
        </div>
        ${g.exits ? `<div class="info-box">
          <h4>${window.TEXT.exit.title} (${g.exits.length})</h4>
          <p class="muted">${g.exits.length ? window.TEXT.exit.what : `${window.TEXT.exit.none} ${window.TEXT.exit.noneWhy}`}</p>
          <div class="insp-stage-list">${g.nodes.filter(isExit).map(renderStagePillHtml).join("")}</div>
          <button type="button" id="addExitBtn" class="btn btn-secondary btn-sm">${window.TEXT.exit.add}</button>
        </div>` : ""}
        <div class="info-box set-form" id="pipelineSettings" data-form="pipeline" data-title="${esc(window.TEXT.node.pipeline)}"></div>
        <div class="info-box">
          <h4>${tx`Tips`}</h4>
          <div class="muted" style="line-height:1.55">
            ${tx`• Click a card on the canvas or a name in the list above to <strong>rename</strong> a step, change its settings, or change <strong>what it is connected to</strong>.<br/>
            • In <strong>Preview MD</strong> on the right, double-click a part or press <strong>✎ Edit</strong> to change and save it in place.<br/>
            • Click a yellow <strong>▲ warning</strong> or a red <strong>! error</strong> to go to the column and see what to do.`}
          </div>
        </div>
      `;
      box.innerHTML = html;
      $("addExitBtn")?.addEventListener("click", addExit);
      if (g.config) {
        const node = { config: g.config, plainInputs: Array.isArray(g.config.inputs) };
        window.ClearPipeSettings.mount($("pipelineSettings"), node, g, (settings, problem) => (problem ? toast(problem, true) : saveSettings("", settings)));
      } else $("pipelineSettings").remove();
      const pill = $("overviewLintPill");
      if (pill) pill.addEventListener("click", () => focusLintIssue(null));
      const stat = $("overviewLintStat");
      if (stat) stat.addEventListener("click", () => focusLintIssue(null));
      bindDiagCardEvents(box);
      box.querySelectorAll("[data-pick-stage]").forEach((btn) => {
        btn.addEventListener("click", () => selectInspectorStage(btn.dataset.pickStage));
      });
      return;
    }

    const n = g.nodes.find((x) => x.id === state.selectedNodeId);
    if (!n) {
      state.selectedNodeId = null;
      renderInspector();
      return;
    }

    if (isExit(n)) {
      renderExit(box, n);
      return;
    }

    const isSource = isEntry(n);
    const isSink = n.stage_type.startsWith("sink.");
    const isMap = n.stage_type === "transform.map";
    const isFsm = n.stage_type === "transform.fsm";
    const stageLint = g.lint.filter((d) => d.stage === n.id || d.stage.startsWith(`${n.id}.`));

    // Section 1: Identity, Rename & Quick Actions
    let html = `
      <div class="info-box">
        <div class="insp-head-row">
          <span class="pill">${esc(n.stage_type)}</span>
          <button id="inspBackOverview" class="btn btn-ghost btn-sm">${paneOnCall || small.matches ? tx`Close` : tx`← Overview`}</button>
        </div>
        ${n.stage_type === "input" ? `<h4>${esc(n.id)}</h4>` : `<div class="insp-rename-row">
          <input id="inspStageName" type="text" aria-label="${tx`Name`}" value="${esc(n.id)}" spellcheck="false" />
          <button id="inspRenameBtn" class="btn btn-primary btn-sm">${tx`Rename`}</button>
        </div>`}
        <div class="insp-quick-actions">
          ${isMap ? `<button id="inspOpenMapper" class="btn btn-secondary btn-sm">${tx`Open Mapper`}</button>` : ""}
          ${isFsm ? `<button id="inspOpenFsm" class="btn btn-secondary btn-sm">${tx`Open FSM editor`}</button>` : ""}
          ${canPeek(n) ? `<button id="inspPeekBtn" class="btn btn-ghost btn-sm">${tx`Peek at the data`}</button> <button id="inspAllBtn" class="btn btn-ghost btn-sm">${window.TEXT.allData.open}</button>` : ""}
          ${canPeek(n) && isEntry(n) ? `<button id="inspOverviewBtn" class="btn btn-ghost btn-sm">${esc(window.TEXT.overview.open)}</button>` : ""}
          ${n.stage_type === "source.file" ? `<button id="inspFillBtn" class="btn btn-ghost btn-sm" title="${esc(window.TEXT.addStep.fillHint)}">${esc(window.TEXT.addStep.fill)}</button>` : ""}
          ${n.stage_type === "subflow" && n.subflow ? `<button id="inspOpenSub" class="btn btn-secondary btn-sm">${tx`Open this subflow`}</button>` : ""}
          <button id="inspJumpMdBtn" class="btn btn-ghost btn-sm" title="${tx`Go to this step in Preview MD`}">${tx`Markdown`}</button>
        </div>
        ${n.rules ? `<p class="muted">${esc(window.TEXT.addStep.rules)} <a href="/format#${encodeURIComponent(n.rules)}">${esc(n.rules)}</a></p>` : ""}
      </div>
    `;

    // Section 2: Core Attributes
    const hasForm = window.ClearPipeSettings.has(n.stage_type);
    if (hasForm) {
      html += `<div class="info-box set-form" id="inspSettings"></div>`;
    }
    if (n.uri !== null && !hasForm) {
      html += `
        <div class="info-box">
          <h4>${tx`Path`}</h4>
          <div class="form-field" style="margin-bottom:0">
            <input id="inspUri" type="text" value="${esc(n.uri)}" />
            <button id="inspSaveUri" class="btn btn-primary btn-sm" style="align-self:flex-start">${tx`Save path`}</button>
          </div>
        </div>
      `;
    }

    if (n.sql !== null && !hasForm) {
      html += `
        <div class="info-box">
          <h4>${tx`SQL`}</h4>
          <div class="form-field" style="margin-bottom:0">
            <textarea id="inspSql">${esc(n.sql)}</textarea>
            <button id="inspSaveSql" class="btn btn-primary btn-sm" style="align-self:flex-start">${tx`Save SQL`}</button>
          </div>
        </div>
      `;
    }

    if (n.stage_type === "input") {
      html += `<div class="info-box muted">${tx`This is an input from <code>inputs</code> at the start of the file. The pipeline that uses this file gives the data, so it cannot be run or previewed here.`}</div>`;
    }

    if (hasPorts(n)) {
      html += `
        <div class="info-box">
          <h4>${tx`Outputs (${n.outputs.length})`}</h4>
          <div class="pill-row">
            ${n.outputs.length ? n.outputs.map((o) => `<span class="insp-port-tag">${esc(o.port)}${isMap ? ` (${o.mapping.length})` : ""}</span>`).join("") : `<span class="muted">${tx`No outputs`}</span>`}
          </div>
        </div>
      `;
    }

    if (isFsm) {
      const pools = n.fsm_pools || [];
      html += `
        <div class="info-box">
          <h4>${tx`Decision FSM (${(n.fsm_transitions || []).length} rules)`}</h4>
          <div class="pill-row">
            ${pools.length ? pools.map((p) => `<span class="pill">${esc(p)}</span>`).join("") : `<span class="muted">${tx`No end pools yet`}</span>`}
          </div>
        </div>
      `;
    }

    // Section 3: Upstream Inputs Manager (for non-sources)
    if (!isSource || n.stage_type === "source.db" || asksEach(n)) {
      const inEntries = [];
      if (["transform.sql", "subflow"].includes(n.stage_type)) {
        Object.entries(n.inputs || {}).sort(([a], [b]) => a.localeCompare(b)).forEach(([alias, src]) => {
          inEntries.push({ alias, src });
        });
      } else if (INPUT_NAMES[n.stage_type] || ["transform.union", "exec.db", "source.db", "source.file"].includes(n.stage_type)) {
        g.edges.filter((e) => e.target === n.id).forEach((e) => {
          inEntries.push({ alias: e.target_alias || (n.stage_type === "source.file" ? "input" : "main"), src: e.source_port ? `${e.source}.${e.source_port}` : e.source });
        });
      } else if (n.input) {
        inEntries.push({ alias: "input", src: n.input });
      }

      const freeInput = (inputNames(n) || []).find((a) => !inEntries.some((it) => it.alias === a));
      const upOptions = [];
      for (const s of g.nodes) {
        if (s.id === n.id || !mayConnect(s, n)) continue;
        const ports = outputPorts(s);
        if (ports.length > 0) {
          for (const port of ports) {
            upOptions.push({ val: `${s.id}::${port}`, label: port ? `${s.id}.${port}` : s.id });
          }
        } else {
          upOptions.push({ val: `${s.id}::`, label: s.stage_type === "sink.db" && n.stage_type !== "exec.db" ? tx`${s.id}.reject (rows that do not fit the table)` : s.id });
        }
      }

      html += `<div class="info-box"><h4>${["exec.db", "source.db"].includes(n.stage_type) ? tx`Run after these` : isSource ? tx`Asks about each row of` : tx`Takes its rows from`} (${inEntries.length})</h4>`;
      if (inEntries.length === 0) {
        html += `<div class="muted" style="margin-bottom:6px">${n.stage_type === "source.db" ? tx`Nothing. It reads directly.` : n.stage_type === "exec.db" ? tx`Nothing. It runs at the start.` : isSource ? tx`Nothing. It reads once. To ask a REST or SOAP service about each row of an earlier step, connect that step here` : tx`Not connected to an earlier step yet.`}</div>`;
      } else {
        for (const it of inEntries) {
          const srcNodeId = it.src.split(".")[0];
          html += `
            <div class="insp-link-row">
              <button class="insp-link-main" data-jump-stage="${esc(srcNodeId)}" title="${tx`Go to ${esc(srcNodeId)}`}">
                <span class="insp-alias-tag">${esc(it.alias)}</span>
                <span class="insp-link-label">← ${esc(it.src)}</span>
              </button>
              ${n.stage_type === "transform.sql" ? `<input class="insp-sql-name" data-sql-name="${esc(it.alias)}" data-src="${esc(it.src)}" value="${esc(it.alias)}" aria-label="${esc(window.TEXT.sqlName)}" title="${esc(window.TEXT.sqlName)}" spellcheck="false" />` : ""}
              <button class="btn-icon" data-disc-stage="${esc(n.id)}" data-disc-alias="${esc(it.alias)}" title="${tx`Disconnect`}">×</button>
            </div>`;
        }
      }
      if (upOptions.length > 0) {
        html += `
          <div class="insp-connect-row">
            <select id="inspAddUpSel" aria-label="${window.TEXT.addStep.from}">
              ${upOptions.map((opt) => `<option value="${esc(opt.val)}">${esc(opt.label)}</option>`).join("")}
            </select>
            ${inputNames(n) ? `<select id="inspAddUpAlias" aria-label="${tx`Input`}" class="insp-port-sel">${inputNames(n).map((a) => `<option value="${a}"${a === freeInput ? " selected" : ""}>${a}</option>`).join("")}</select>` : ""}
            <button id="inspAddUpBtn" class="btn btn-secondary btn-sm">${tx`+ Connect an earlier step`}</button>
          </div>`;
      }
      if (n.stage_type === "transform.sql") {
        html += `<div class="muted" style="margin-top:5px">${esc(window.TEXT.sqlNameWhat)}</div>`;
      }
      html += `</div>`;
    }

    // Section 4: Downstream Outputs Manager (for non-sinks)
    if (!isSink || n.stage_type === "sink.db") {
      const outEdges = g.edges.filter((e) => e.source === n.id);
      const downTargets = g.nodes.filter((x) => x.id !== n.id && mayConnect(n, x));

      html += `<div class="info-box"><h4>${tx`Gives its rows to (${outEdges.length})`}</h4>`;
      if (n.stage_type === "sink.db") {
        html += `<div class="muted" style="margin-bottom:6px">${tx`To an exec.db: runs after the write. To any other step: gives the rows that do not fit the table (reject), and the rest are written as usual.`}</div>`;
      }
      if (outEdges.length === 0) {
        html += `<div class="muted" style="margin-bottom:6px">${tx`Not connected to a later step yet.`}</div>`;
      } else {
        for (const e of outEdges) {
          html += `
            <div class="insp-link-row">
              <button class="insp-link-main" data-jump-stage="${esc(e.target)}" title="${tx`Go to ${esc(e.target)}`}">
                ${e.source_port ? `<span class="insp-port-tag">${esc(e.source_port)}</span>` : ""}
                <span class="insp-link-label">→ ${esc(e.target.startsWith("outputs.") ? window.TEXT.exit.gives(e.target.slice(8)) : e.target)}</span>
                ${e.target_alias ? `<span class="insp-alias-tag">${esc(e.target_alias)}</span>` : ""}
              </button>
              <button class="btn-icon"${e.target.startsWith("outputs.") ? " hidden" : ""} data-disc-stage="${esc(e.target)}" data-disc-alias="${esc(e.target_alias || "input")}" title="${tx`Disconnect`}">×</button>
            </div>`;
        }
      }
      if (downTargets.length > 0) {
        html += `
          <div class="insp-connect-row">
            ${outputPorts(n).length > 0 ? `<select id="inspAddDownPort" aria-label="${tx`Output`}" class="insp-port-sel">${outputPorts(n).map((p) => `<option value="${esc(p)}">${esc(p || tx`Main output`)}</option>`).join("")}</select>` : ""}
            <select id="inspAddDownTarget" aria-label="${tx`Gives its rows to (${outEdges.length})`}">
              ${downTargets.map((t) => `<option value="${esc(t.id)}">${esc(isExit(t) ? window.TEXT.exit.gives(t.name) : t.id)}</option>`).join("")}
            </select>
            <button id="inspAddDownBtn" class="btn btn-secondary btn-sm">${tx`+ Connect a later step`}</button>
          </div>`;
      }
      html += `</div>`;
    }

    // Section 5: PII & Compliance Lint
    html += `
      <div class="info-box" id="inspLintSection">
        <h4>${tx`Columns with PII ${stageLint.length > 0 ? `(${stageLint.length})` : ""}`}</h4>
        ${stageLint.length > 0 ? `<div style="margin-bottom:8px">${stageLint.map((d) => renderDiagCardHtml(d, { highlight: state.highlightedLintStage === d.stage })).join("")}</div>` : ""}
        <div class="pill-row">
          ${n.pii_columns.length ? n.pii_columns.map((c) => `<span class="pill pii">PII: ${esc(c)}</span>`).join("") : `<span class="pill">${tx`No PII`}</span>`}
          ${n.pii_role === "protected" ? `<span class="badge badge-pii-safe">✓ ${esc(n.pii_protection || "protected")}</span>` : ""}
        </div>
      </div>
    `;

    // Section 6: Danger Zone
    if (n.stage_type !== "input") html += `
      <div class="info-box">
        <h4>${tx`Delete`}</h4>
        <button id="inspDeleteStageBtn" class="btn btn-danger btn-sm">${tx`Delete this step`}</button>
      </div>
    `;

    box.innerHTML = html;

    if (hasForm) {
      window.ClearPipeSettings.mount($("inspSettings"), n, g, (settings, problem) =>
        problem ? toast(problem, true) : saveSettings(n.id, settings),
        () => readColumns(n.id)
      );
    }

    const backBtn = $("inspBackOverview");
    if (backBtn) backBtn.addEventListener("click", () => selectInspectorStage(null));
    bindDiagCardEvents(box);

    const nameInp = $("inspStageName");
    const renameBtn = $("inspRenameBtn");
    if (renameBtn && nameInp) {
      const doRename = () => renameStage(n.id, nameInp.value);
      renameBtn.addEventListener("click", doRename);
      nameInp.addEventListener("keydown", (e) => {
        if (e.key === "Enter") {
          e.preventDefault();
          doRename();
        }
      });
    }

    const delBtn = $("inspDeleteStageBtn");
    if (delBtn) delBtn.addEventListener("click", () => deleteStage(n.id));

    box.querySelectorAll("[data-jump-stage]").forEach((btn) => {
      btn.addEventListener("click", () => selectInspectorStage(btn.dataset.jumpStage));
    });

    box.querySelectorAll("[data-disc-stage]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        await disconnectInput(btn.dataset.discStage, btn.dataset.discAlias);
      });
    });

    box.querySelectorAll("[data-sql-name]").forEach((inp) => {
      inp.addEventListener("keydown", (e) => { if (e.key === "Enter") inp.blur(); });
      inp.addEventListener("change", async () => {
        const name = inp.value.trim(), was = inp.dataset.sqlName;
        if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name) || (name !== was && n.inputs[name])) {
          inp.value = was;
          return toast(window.TEXT.sqlNameBad(name), true);
        }
        if (name === was) return;
        const src = inp.dataset.src, dot = src.indexOf(".");
        await connectEdge(dot < 0 ? src : src.slice(0, dot), dot < 0 ? null : src.slice(dot + 1), n.id, name);
        await disconnectInput(n.id, was);
      });
    });

    const addUpBtn = $("inspAddUpBtn");
    if (addUpBtn) {
      addUpBtn.addEventListener("click", async () => {
        const val = $("inspAddUpSel")?.value || "";
        if (!val) return;
        const [srcId, srcPort] = val.split("::");
        const alias = $("inspAddUpAlias")?.value || null;
        await connectEdge(srcId, srcPort || null, n.id, alias);
      });
    }

    const addDownBtn = $("inspAddDownBtn");
    if (addDownBtn) {
      addDownBtn.addEventListener("click", async () => {
        const targetId = $("inspAddDownTarget")?.value || "";
        if (!targetId) return;
        const srcPort = $("inspAddDownPort")?.value || null;
        await connectEdge(n.id, srcPort, targetId, null);
      });
    }

    const saveUriBtn = $("inspSaveUri");
    if (saveUriBtn) saveUriBtn.addEventListener("click", () => patchStageField(n.id, "uri", $("inspUri").value));

    const saveSqlBtn = $("inspSaveSql");
    if (saveSqlBtn) saveSqlBtn.addEventListener("click", () => patchStageField(n.id, "sql", $("inspSql").value));

    $("inspOpenSub")?.addEventListener("click", () => {
      $("pipelineSelect").value = n.config.pipe;
      loadPipeline(n.config.pipe);
    });
    const openMapperBtn = $("inspOpenMapper");
    if (openMapperBtn) openMapperBtn.addEventListener("click", () => openMapper(n.id));

    const openFsmBtn = $("inspOpenFsm");
    if (openFsmBtn) openFsmBtn.addEventListener("click", () => openFsmModal(n.id));

    $("inspFillBtn")?.addEventListener("click", () => fillColumns(n.id, n.config?.uri, Object.keys(n.config?.schema || {}).length));

    const peekBtn = $("inspPeekBtn");
    if (peekBtn) {
      peekBtn.addEventListener("click", () => {
        const target = isMap && n.outputs[0] ? `${n.id}.${n.outputs[0].port}` : n.id;
        peekStage(target);
      });
    }

    $("inspAllBtn")?.addEventListener("click", () => allDataOf(isMap && n.outputs[0] ? `${n.id}.${n.outputs[0].port}` : n.id));

    $("inspOverviewBtn")?.addEventListener("click", () => overviewOf(n));

    const jumpMdBtn = $("inspJumpMdBtn");
    if (jumpMdBtn) {
      jumpMdBtn.addEventListener("click", () => {
        selectNode(n.id, { openTab: "preview", scrollPreview: true });
      });
    }
  }

  async function disconnectInput(stageId, alias) {
    setStatus("Disconnecting...", "busy");
    try {
      const g = await api("/api/pipeline/disconnect", {
        method: "POST",
        body: JSON.stringify({ file: state.currentFile, node_id: stageId, alias }),
      });
      applyGraph(g, true);
      setStatus(g.parse_error ? tx`Draft` : tx`Saved`, g.parse_error ? "busy" : "ok");
      toast(tx`Disconnected ${stageId}.${alias}`);
    } catch (e) {
      setStatus(tx`Error`, "err");
      toast(e.message, true);
    }
  }

  async function deleteStage(stageId) {
    setStatus("Deleting...", "busy");
    try {
      const g = await api("/api/pipeline/delete-node", {
        method: "POST",
        body: JSON.stringify({ file: state.currentFile, node_id: stageId }),
      });
      state.selectedNodeId = null;
      applyGraph(g, false);
      setStatus(g.parse_error ? tx`Draft` : tx`Saved`, g.parse_error ? "busy" : "ok");
      toast(tx`Deleted ${stageId}`);
    } catch (e) {
      setStatus(tx`Error`, "err");
      toast(e.message, true);
    }
  }

  async function patchStageField(stageId, field, value) {
    setStatus("Patching...", "busy");
    try {
      const g = await api("/api/pipeline/patch-node", {
        method: "POST",
        body: JSON.stringify({ file: state.currentFile, node_id: stageId, field, value }),
      });
      applyGraph(g, true);
      setStatus(tx`Saved`, "ok");
      toast(tx`Saved ${stageId}.${field}`);
    } catch (e) {
      setStatus(tx`Error`, "err");
      toast(e.message, true);
    }
  }

  async function readColumns(stageId) {
    try {
      const res = await api("/api/pipeline/columns", {
        method: "POST",
        body: JSON.stringify({ file: state.currentFile, env: $("envInput").value.trim() || "dev", params: getRuntimeParams() }),
      });
      return { columns: res.input_columns[stageId] || {}, problem: res.problems.join(tx`; `) };
    } catch (e) {
      return { columns: {}, problem: e.message };
    }
  }

  async function saveSettings(stageId, settings) {
    setStatus("Patching...", "busy");
    try {
      const g = await api("/api/pipeline/patch-settings", {
        method: "POST",
        body: JSON.stringify({ file: state.currentFile, node_id: stageId, settings }),
      });
      applyGraph(g, true);
      setStatus(g.parse_error ? tx`Draft` : tx`Saved`, g.parse_error ? "busy" : "ok");
      toast(g.parse_error ? tx`Saved, but not complete yet: ${g.parse_error}` : tx`Saved the settings of ${stageId || g.id}`, Boolean(g.parse_error));
    } catch (e) {
      setStatus(tx`Error`, "err");
      toast(e.message, true);
    }
  }

  // 3-Column Transformer Mapper
  async function openMapper(nodeId) {
    const n = state.graph?.nodes.find((x) => x.id === nodeId);
    if (!n || n.stage_type !== "transform.map") return;
    // A file without a list of columns is looked into the first time.
    if (!n.upstream_columns.length && n.input) {
      const { columns } = await readColumns(nodeId);
      n.upstream_columns = (columns.input || []).map((name) => ({ name, is_pii: false }));
    }
    state.mapperNodeId = nodeId;
    state.mapperPortIdx = 0;
    $("mapperTitle").textContent = tx`Mapper · ${n.id}`;
    renderMapperModal(n);
    $("mapperModal").classList.remove("hidden");
  }

  function renderMapperModal(n) {
    const upEl = $("mapperUpstream");
    upEl.innerHTML = n.upstream_columns.length
      ? n.upstream_columns
          .map(
            (c) => `<div class="col-chip" data-insert="${esc(c.name)}"><span>${esc(c.name)}</span>${c.is_pii ? `<span class="badge badge-pii">PII</span>` : ""}</div>`
          )
          .join("")
      : `<div class="empty-state">${tx`The earlier step names no columns`}</div>`;

    const svEl = $("mapperVars");
    svEl.innerHTML = n.stage_vars.length
      ? n.stage_vars
          .map(
            ([name, expr]) => `<div class="sv-chip" data-insert="${esc(name)}"><strong>${esc(name)}</strong><span>${esc(expr)}</span></div>`
          )
          .join("")
      : `<div class="empty-state">${tx`(no stage_vars)`}</div>`;

    const tabsEl = $("mapperPortTabs");
    tabsEl.innerHTML = n.outputs
      .map(
        (o, idx) => `<button class="port-tab${idx === state.mapperPortIdx ? " active" : ""}" data-pidx="${idx}">${esc(o.port)}</button>`
      )
      .join("");
    tabsEl.querySelectorAll("[data-pidx]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.mapperPortIdx = parseInt(btn.dataset.pidx, 10);
        renderMapperModal(n);
      });
    });

    const out = n.outputs[state.mapperPortIdx];
    if (!out) return;
    state.mapperRows = out.mapping.map((r) => ({ ...r }));

    const metaParts = [];
    if (out.otherwise) metaParts.push(`<span class="pill">otherwise = true</span>`);
    else if (out.when) metaParts.push(`<span class="pill">when: ${esc(out.when)}</span>`);
    metaParts.push(`<span class="pill">${esc(TEXT.node.otherColumns[out.unmapped] || out.unmapped)}</span>`);
    if (out.pii_policy) metaParts.push(`<span class="pill pii">pii_policy: ${esc(out.pii_policy)}</span>`);
    $("mapperPortMeta").innerHTML = metaParts.join("");

    renderMapperRows();

    $("mapperModal").querySelectorAll("[data-insert]").forEach((el) => {
      el.addEventListener("click", () => {
        const token = el.dataset.insert;
        if (state.activeExprInput) {
          const inp = state.activeExprInput;
          const start = inp.selectionStart ?? inp.value.length;
          const end = inp.selectionEnd ?? inp.value.length;
          inp.value = inp.value.slice(0, start) + token + inp.value.slice(end);
          inp.focus();
          inp.dispatchEvent(new Event("input"));
        }
      });
    });
  }

  function renderMapperRows() {
    const tbody = $("mapperTableBody");
    tbody.innerHTML = state.mapperRows
      .map(
        (r, i) => `
      <tr>
        <td><input data-r="${i}" data-f="target" value="${esc(r.target)}" /></td>
        <td><input data-r="${i}" data-f="col_type" value="${esc(r.col_type)}" /></td>
        <td><input data-r="${i}" data-f="expr" value="${esc(r.expr)}" /></td>
        <td><input data-r="${i}" data-f="note" value="${esc(r.note)}" /></td>
        <td><button class="btn-icon" data-del="${i}" title="${tx`Delete row`}">×</button></td>
      </tr>`
      )
      .join("");

    tbody.querySelectorAll("input").forEach((inp) => {
      inp.addEventListener("focus", () => {
        if (inp.dataset.f === "expr") state.activeExprInput = inp;
      });
      inp.addEventListener("input", () => {
        state.mapperRows[parseInt(inp.dataset.r, 10)][inp.dataset.f] = inp.value;
      });
    });
    tbody.querySelectorAll("[data-del]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.mapperRows.splice(parseInt(btn.dataset.del, 10), 1);
        renderMapperRows();
      });
    });
  }

  function bindMapperModal() {
    $("mapperCloseBtn").addEventListener("click", () => $("mapperModal").classList.add("hidden"));
    $("mapperAddRowBtn").addEventListener("click", () => {
      state.mapperRows.push({ target: "new_col", col_type: "string", expr: "NULL", note: "" });
      renderMapperRows();
    });
    $("mapperSaveBtn").addEventListener("click", async () => {
      const n = state.graph?.nodes.find((x) => x.id === state.mapperNodeId);
      const out = n?.outputs[state.mapperPortIdx];
      if (!n || !out) return;
      try {
        const g = await api("/api/pipeline/patch-mapping", {
          method: "POST",
          body: JSON.stringify({
            file: state.currentFile,
            node_id: n.id,
            port: out.port,
            rows: state.mapperRows.map((r) => [r.target, r.col_type, r.expr, r.note || ""]),
          }),
        });
        applyGraph(g, true);
        $("mapperModal").classList.add("hidden");
        toast(tx`Saved the mapping ${n.id}.${out.port}`);
      } catch (e) {
        toast(e.message, true);
      }
    });
  }

  // Dual-View Decision FSM Editor (Flow View <-> Table View)
  function openFsmModal(nodeId) {
    const n = state.graph?.nodes.find((x) => x.id === nodeId);
    if (!n || n.stage_type !== "transform.fsm") return;
    state.fsmNodeId = nodeId;
    state.fsmRows = (n.fsm_transitions || []).map((t) => ({
      state: t.state,
      when: t.when,
      target: t.target,
      score_delta: String(t.score_delta ?? 0),
    }));
    const init = n.fsm_initial_state || "START";
    const declaredPools = Array.isArray(n.fsm_pools) ? n.fsm_pools.filter(Boolean) : [];
    if (declaredPools.length > 0) {
      state.fsmPools = [...new Set(declaredPools)];
    } else {
      // Legacy pipeline without explicit `pools`: seed whitelist once from leaf targets.
      const stSet = new Set([init, ...state.fsmRows.map((r) => r.state).filter(Boolean)]);
      state.fsmPools = [
        ...new Set(state.fsmRows.map((r) => r.target).filter((t) => t && !stSet.has(t))),
      ];
    }
    state.fsmExtraStates = [];
    state.fsmStateColMap = {};
    state.fsmSelectedNode = null;
    state.fsmFocusNameInput = false;
    state.fsmTableLocked = true;
    state.fsmFocusMode = true;
    if ($("fsmFocusToggle")) $("fsmFocusToggle").checked = true;
    state.fsmSelectedRuleIdx = null;
    $("fsmTitle").textContent = tx`Decision FSM · ${n.id} (base_score=${n.fsm_base_score ?? 0})`;
    setFsmView(state.fsmView);
    $("fsmModal").classList.remove("hidden");
    requestAnimationFrame(() => fitFsmCanvas());
  }

  function applyFsmZoom() {
    const world = $("fsmWorld");
    const lbl = $("fsmZoomLabel");
    if (world) {
      world.style.width = `${state.fsmCanvasBounds.w}px`;
      world.style.height = `${state.fsmCanvasBounds.h}px`;
      world.style.transform = `scale(${state.fsmZoom})`;
    }
    if (lbl) lbl.textContent = `${Math.round(state.fsmZoom * 100)}%`;
  }

  function fitFsmCanvas() {
    const canvas = $("fsmCanvas");
    if (!canvas) return;
    const vw = Math.max(320, canvas.clientWidth - 28);
    const vh = Math.max(260, canvas.clientHeight - 40);
    const bw = Math.max(100, state.fsmCanvasBounds.w);
    const bh = Math.max(100, state.fsmCanvasBounds.h);
    const scale = Math.min(1.0, vw / bw, vh / bh);
    state.fsmZoom = Math.max(0.35, Math.round(scale * 100) / 100);
    applyFsmZoom();
    canvas.scrollLeft = 0;
    canvas.scrollTop = 0;
  }

  function formatFsmEdgeLabel(r, primaryCol, isLongSkip) {
    const deltaRaw = String(r.score_delta ?? "").trim();
    const deltaNum = Number(deltaRaw);
    const deltaSuffix = deltaRaw && !Number.isNaN(deltaNum) && deltaNum !== 0
      ? ` (${deltaNum > 0 ? "+" : ""}${deltaRaw})`
      : "";
    const ast = parseFsmWhen(r.when);
    if (ast.kind === "otherwise") {
      return `OTHERWISE${deltaSuffix}`;
    }
    let body = String(r.when || "").trim();
    if (ast.kind === "clauses") {
      const parts = ast.clauses.map((c) => {
        const omitCol = c.col === primaryCol;
        const prefix = omitCol ? "" : `${c.col} `;
        if (c.op === "IS NULL" || c.op === "IS NOT NULL") return `${prefix}${c.op}`;
        if (c.op === "IN" || c.op === "NOT IN") return `${prefix}${c.op} (${c.val})`;
        return `${prefix}${c.op} ${c.val}`;
      });
      if (parts.length === 1) {
        body = parts[0];
      } else {
        body = parts[0];
        for (let i = 1; i < parts.length; i++) {
          const j = ast.joins[i - 1] === "AND" ? "&" : "OR";
          body += ` ${j} ${parts[i]}`;
        }
      }
    }
    const maxLen = isLongSkip ? 34 : 26;
    if (body.length > maxLen) body = `${body.slice(0, maxLen)}…`;
    return `${body}${deltaSuffix}`;
  }

  function syncFsmToolbar() {
    const isFlow = state.fsmView === "flow";
    $("fsmAddStateBtn").classList.toggle("hidden", !isFlow);
    $("fsmAddPoolBtn").classList.toggle("hidden", !isFlow);
    $("fsmAddRuleBtn").classList.toggle("hidden", !isFlow && state.fsmTableLocked);
  }

  function setFsmView(mode) {
    state.fsmView = mode;
    $("fsmTabFlow").classList.toggle("active", mode === "flow");
    $("fsmTabTable").classList.toggle("active", mode === "table");
    $("fsmFlowView").classList.toggle("hidden", mode !== "flow");
    $("fsmTableView").classList.toggle("hidden", mode !== "table");
    syncFsmToolbar();
    if (mode === "flow") renderFsmFlow();
    else renderFsmTable();
  }

  function classifyPoolKind(poolName) {
    const u = String(poolName || "").toUpperCase();
    if (/DECLINE|REJECT|KNOCKOUT|DENY|BLOCK|FAIL/.test(u)) return "decline";
    if (/REVIEW|MANUAL|HOLD|REFER|WARN/.test(u)) return "review";
    if (/PLATINUM|STANDARD|APPROVE|VIP|OK|GOLD|PASS|PRIME/.test(u)) return "ok";
    return "other";
  }

  function poolKindRank(poolName) {
    const k = classifyPoolKind(poolName);
    return k === "ok" ? 0 : k === "review" ? 1 : k === "decline" ? 2 : 3;
  }

  function fsmTargetNodeKey(r, poolSet) {
    if (poolSet.has(r.target)) {
      return `POOL::${r.target}`;
    }
    return r.target;
  }

  function getFsmStates() {
    const n = state.graph?.nodes.find((x) => x.id === state.fsmNodeId);
    const init = n?.fsm_initial_state || "START";
    const stateSet = new Set([init]);
    for (const r of state.fsmRows) {
      if (r.state) stateSet.add(r.state);
    }
    for (const s of state.fsmExtraStates) {
      if (s) stateSet.add(s);
    }
    // Strict whitelist: only Flow View's `state.fsmPools` defines terminal Pools.
    const poolSet = new Set(state.fsmPools.filter((p) => p && !stateSet.has(p)));

    const intermediates = Array.from(stateSet).filter((s) => s !== init);
    const pools = Array.from(poolSet).sort((a, b) => {
      const dr = poolKindRank(a) - poolKindRank(b);
      return dr !== 0 ? dr : a.localeCompare(b);
    });
    return { init, intermediates, pools, poolSet, stateSet };
  }

  function renameFsmPool(oldName, rawNew) {
    const newName = String(rawNew || "").trim();
    if (!newName || newName === oldName) {
      renderFsmFlow();
      return false;
    }
    if (/\s/.test(newName)) {
      toast(tx`No spaces in the name of a pool`, true);
      return false;
    }
    const { stateSet, poolSet } = getFsmStates();
    if (stateSet.has(newName) || poolSet.has(newName)) {
      toast(tx`“${newName}” is already used. Choose another name`, true);
      return false;
    }
    state.fsmPools = state.fsmPools.map((p) => (p === oldName ? newName : p));
    let updated = 0;
    for (const r of state.fsmRows) {
      if (r.target === oldName) {
        r.target = newName;
        updated += 1;
      }
    }
    state.fsmSelectedNode = { kind: "pool", name: newName };
    renderFsmFlow();
    toast(tx`The pool is now ${newName} (and ${updated} rules with it)`);
    return true;
  }

  function deleteFsmPool(poolName) {
    const { init } = getFsmStates();
    const inCnt = state.fsmRows.filter((r) => r.target === poolName).length;
    if (inCnt > 0) {
      toast(tx`${inCnt} rules still lead to ${poolName}. Delete or reconnect them first`, true);
      return;
    }
    state.fsmPools = state.fsmPools.filter((p) => p !== poolName);
    state.fsmSelectedNode = null;
    state.fsmSelectedRuleIdx = null;
    renderFsmFlow();
    toast(tx`Removed the pool ${poolName}`);
  }

  function renameFsmState(oldName, rawNew) {
    const { init, stateSet, poolSet } = getFsmStates();
    const newName = String(rawNew || "").trim();
    if (oldName === init || !newName || newName === oldName) {
      renderFsmFlow();
      return false;
    }
    if (/\s/.test(newName)) {
      toast(tx`No spaces in the name of a state`, true);
      return false;
    }
    if (stateSet.has(newName) || poolSet.has(newName)) {
      toast(tx`“${newName}” is already used. Choose another name`, true);
      return false;
    }
    state.fsmExtraStates = state.fsmExtraStates.map((s) => (s === oldName ? newName : s));
    if (state.fsmStateColMap[oldName]) {
      state.fsmStateColMap[newName] = state.fsmStateColMap[oldName];
      delete state.fsmStateColMap[oldName];
    }
    let updated = 0;
    for (const r of state.fsmRows) {
      if (r.state === oldName) {
        r.state = newName;
        updated += 1;
      }
      if (r.target === oldName) {
        r.target = newName;
        updated += 1;
      }
    }
    state.fsmSelectedNode = { kind: "state", name: newName };
    renderFsmFlow();
    toast(tx`The state is now ${newName} (and ${updated} places that use it)`);
    return true;
  }

  function deleteFsmState(stateName) {
    const { init } = getFsmStates();
    if (stateName === init) return;
    const usedCnt = state.fsmRows.filter((r) => r.state === stateName || r.target === stateName).length;
    if (usedCnt > 0) {
      toast(tx`${usedCnt} rules still use ${stateName}. Delete or reconnect them first`, true);
      return;
    }
    state.fsmExtraStates = state.fsmExtraStates.filter((s) => s !== stateName);
    state.fsmSelectedNode = null;
    state.fsmSelectedRuleIdx = null;
    renderFsmFlow();
    toast(tx`Removed the state ${stateName}`);
  }

  function getFsmColumns() {
    const n = state.graph?.nodes.find((x) => x.id === state.fsmNodeId);
    const cols = (n?.upstream_columns || []).map((c) => c.name);
    return { cols, allValid: new Set([...cols, "$score"]) };
  }

  function splitTopLevelWhen(raw) {
    const tokens = [];
    const joins = [];
    let buf = "";
    let inQuote = false;
    let quoteChar = "";
    let parenDepth = 0;
    let i = 0;
    while (i < raw.length) {
      const ch = raw[i];
      if (inQuote) {
        buf += ch;
        if (ch === quoteChar && raw[i - 1] !== "\\") inQuote = false;
        i += 1;
        continue;
      }
      if (ch === "'" || ch === '"') {
        inQuote = true;
        quoteChar = ch;
        buf += ch;
        i += 1;
        continue;
      }
      if (ch === "(") {
        parenDepth += 1;
        buf += ch;
        i += 1;
        continue;
      }
      if (ch === ")") {
        parenDepth = Math.max(0, parenDepth - 1);
        buf += ch;
        i += 1;
        continue;
      }
      if (parenDepth === 0) {
        const rest = raw.slice(i);
        const m = rest.match(/^\s+(AND|OR)\s+/i);
        if (m) {
          tokens.push(buf.trim());
          joins.push(m[1].toUpperCase());
          buf = "";
          i += m[0].length;
          continue;
        }
      }
      buf += ch;
      i += 1;
    }
    tokens.push(buf.trim());
    return { tokens, joins };
  }

  function parseFsmWhen(raw) {
    const s = String(raw ?? "").trim();
    if (!s || /^(OTHERWISE|TRUE)$/i.test(s)) {
      return { kind: "otherwise" };
    }
    const { tokens, joins } = splitTopLevelWhen(s);
    const clauses = [];
    for (const seg of tokens) {
      if (!seg || /^NOT\s+/i.test(seg)) {
        return { kind: "raw", text: s };
      }
      let m = seg.match(/^(\$?[A-Za-z_][A-Za-z0-9_]*)\s+IS\s+(NOT\s+)?NULL$/i);
      if (m) {
        clauses.push({ col: m[1], op: m[2] ? "IS NOT NULL" : "IS NULL", val: "" });
        continue;
      }
      m = seg.match(/^(\$?[A-Za-z_][A-Za-z0-9_]*)\s+(NOT\s+)?IN\s*\(([^()]*)\)$/i);
      if (m) {
        clauses.push({ col: m[1], op: m[2] ? "NOT IN" : "IN", val: m[3].trim() });
        continue;
      }
      if (seg.includes("(") || seg.includes(")")) {
        return { kind: "raw", text: s };
      }
      m = seg.match(/^(\$?[A-Za-z_][A-Za-z0-9_]*)\s*(<=|>=|!=|<>|<|>|=)\s*(.+)$/);
      if (m) {
        const op = m[2] === "<>" ? "!=" : m[2];
        clauses.push({ col: m[1], op, val: m[3].trim() });
        continue;
      }
      return { kind: "raw", text: s };
    }
    if (clauses.length === 0) return { kind: "raw", text: s };
    return { kind: "clauses", clauses, joins };
  }

  function serializeFsmWhen(ast) {
    if (!ast || ast.kind === "otherwise") return "OTHERWISE";
    if (ast.kind === "raw") return String(ast.text || "").trim() || "OTHERWISE";
    const parts = ast.clauses.map((c) => {
      if (c.op === "IS NULL" || c.op === "IS NOT NULL") {
        return `${c.col} ${c.op}`;
      }
      if (c.op === "IN" || c.op === "NOT IN") {
        return `${c.col} ${c.op} (${c.val})`;
      }
      return `${c.col} ${c.op} ${c.val}`;
    });
    let out = parts[0] || "OTHERWISE";
    for (let i = 1; i < parts.length; i++) {
      out += ` ${ast.joins[i - 1] || "AND"} ${parts[i]}`;
    }
    return out;
  }

  function getStatePrimaryCol(stateName) {
    if (state.fsmStateColMap[stateName]) return state.fsmStateColMap[stateName];
    const counts = new Map();
    const scoreCounts = new Map();
    for (const r of state.fsmRows) {
      if (r.state !== stateName) continue;
      const ast = parseFsmWhen(r.when);
      if (ast.kind !== "clauses") continue;
      for (const c of ast.clauses) {
        if (c.col === "$score") {
          scoreCounts.set(c.col, (scoreCounts.get(c.col) || 0) + 1);
        } else {
          counts.set(c.col, (counts.get(c.col) || 0) + 1);
        }
      }
    }
    const pick = (m) => {
      let best = null;
      let bestCnt = 0;
      for (const [k, v] of m.entries()) {
        if (v > bestCnt) {
          best = k;
          bestCnt = v;
        }
      }
      return best;
    };
    const detected = pick(counts) || pick(scoreCounts);
    if (detected) return detected;
    const { cols } = getFsmColumns();
    return cols[0] || "$score";
  }

  function buildColOptionsHtml(currentVal, cols) {
    const valid = new Set([...cols, "$score"]);
    let html = "";
    if (currentVal && !valid.has(currentVal)) {
      html += `<option value="${esc(currentVal)}" selected>${tx`⚠ ${esc(currentVal)} (unknown column)`}</option>`;
    }
    if (cols.length > 0) {
      html += `<optgroup label="${tx`Columns from the earlier step`}">${cols
        .map((c) => `<option value="${esc(c)}"${c === currentVal ? " selected" : ""}>${esc(c)}</option>`)
        .join("")}</optgroup>`;
    }
    html += `<optgroup label="${tx`Running score`}"><option value="$score"${currentVal === "$score" ? " selected" : ""}>$score</option></optgroup>`;
    return html;
  }

  function buildOpOptionsHtml(currentOp) {
    const ops = ["<", "<=", ">", ">=", "=", "!=", "IN", "NOT IN", "IS NULL", "IS NOT NULL"];
    return ops
      .map((op) => `<option value="${esc(op)}"${op === currentOp ? " selected" : ""}>${esc(op)}</option>`)
      .join("");
  }

  function insertFsmRuleForState(stateName, targetName) {
    const { init, pools, intermediates } = getFsmStates();
    const target = targetName || pools[0] || intermediates.find((s) => s !== stateName) || init;
    const primaryCol = getStatePrimaryCol(stateName);
    const outIndices = [];
    let firstOtherwiseIdx = -1;
    for (let i = 0; i < state.fsmRows.length; i++) {
      if (state.fsmRows[i].state === stateName) {
        outIndices.push(i);
        const w = String(state.fsmRows[i].when || "").trim().toUpperCase();
        if (firstOtherwiseIdx === -1 && (w === "OTHERWISE" || w === "TRUE")) {
          firstOtherwiseIdx = i;
        }
      }
    }
    let insertAt;
    let defaultWhen;
    if (firstOtherwiseIdx !== -1) {
      insertAt = firstOtherwiseIdx;
      defaultWhen = `${primaryCol} >= 0`;
    } else if (outIndices.length > 0) {
      insertAt = outIndices[outIndices.length - 1] + 1;
      defaultWhen = "OTHERWISE";
    } else {
      insertAt = state.fsmRows.length;
      defaultWhen = `${primaryCol} >= 0`;
    }
    const newRule = {
      state: stateName,
      when: defaultWhen,
      target,
      score_delta: "0",
    };
    state.fsmRows.splice(insertAt, 0, newRule);
    state.fsmSelectedRuleIdx = insertAt;
    return insertAt;
  }

  function moveFsmRule(globalIdx, dir) {
    const r = state.fsmRows[globalIdx];
    if (!r) return;
    const indices = [];
    for (let i = 0; i < state.fsmRows.length; i++) {
      if (state.fsmRows[i].state === r.state) indices.push(i);
    }
    const pos = indices.indexOf(globalIdx);
    const swapPos = pos + dir;
    if (pos < 0 || swapPos < 0 || swapPos >= indices.length) return;
    const a = indices[pos];
    const b = indices[swapPos];
    const tmp = state.fsmRows[a];
    state.fsmRows[a] = state.fsmRows[b];
    state.fsmRows[b] = tmp;
    state.fsmSelectedRuleIdx = b;
    renderFsmFlow();
  }

  function buildStateOptionsHtml(currentVal, init, intermediates) {
    const allStates = [init, ...intermediates];
    let html = allStates
      .map((s) => `<option value="${esc(s)}"${s === currentVal ? " selected" : ""}>${esc(s)}</option>`)
      .join("");
    if (currentVal && !allStates.includes(currentVal)) {
      html = `<option value="${esc(currentVal)}" selected>${tx`⚠ ${esc(currentVal)} (unknown)`}</option>` + html;
    }
    return html;
  }

  function buildTargetOptionsHtml(currentVal, pools, intermediates) {
    const known = new Set([...pools, ...intermediates]);
    let html = "";
    if (currentVal && !known.has(currentVal)) {
      html += `<option value="${esc(currentVal)}" selected>${tx`⚠ ${esc(currentVal)} (not in the list)`}</option>`;
    }
    if (pools.length > 0) {
      html += `<optgroup label="${tx`End pools`}">${pools
        .map((p) => `<option value="${esc(p)}"${p === currentVal ? " selected" : ""}>${esc(p)}</option>`)
        .join("")}</optgroup>`;
    }
    if (intermediates.length > 0) {
      html += `<optgroup label="${tx`States`}">${intermediates
        .map((s) => `<option value="${esc(s)}"${s === currentVal ? " selected" : ""}>${esc(s)}</option>`)
        .join("")}</optgroup>`;
    }
    return html;
  }

  function clearFsmWirePreview() {
    const tmp = document.getElementById("fsmTempWire");
    if (tmp) tmp.remove();
    document.querySelectorAll(".fsm-state-card.wire-target").forEach((el) => {
      el.classList.remove("wire-target");
    });
  }

  function renderFsmFlow() {
    renderFsmCanvas();
    renderFsmSidePanel();
  }

  function renderFsmCanvas() {
    const { init, intermediates, pools, poolSet } = getFsmStates();
    const poolKeys = pools.map((p) => `POOL::${p}`);
    const nonPoolNodes = [init, ...intermediates];
    const allNodes = [...nonPoolNodes, ...poolKeys];

    // Longest-path layering for non-terminal states (bounded to tolerate cycles).
    const depth = new Map([[init, 0]]);
    for (let pass = 0; pass < nonPoolNodes.length + 1; pass++) {
      let changed = false;
      for (const r of state.fsmRows) {
        if (!depth.has(r.state)) continue;
        if (!r.target || poolSet.has(r.target)) continue;
        const d = Math.min(nonPoolNodes.length, depth.get(r.state) + 1);
        if (!depth.has(r.target) || d > depth.get(r.target)) {
          depth.set(r.target, d);
          changed = true;
        }
      }
      if (!changed) break;
    }
    for (const s of intermediates) {
      if (!depth.has(s)) depth.set(s, 1);
    }

    // Enforce primary-column exclusivity per layer: states with different primary columns
    // must never share the same column layer. Keep topological order intact simultaneously.
    const statePrimary = new Map(nonPoolNodes.map((s) => [s, getStatePrimaryCol(s)]));
    for (let iter = 0; iter < nonPoolNodes.length * 3 + 2; iter++) {
      let changed = false;
      for (const r of state.fsmRows) {
        if (!depth.has(r.state) || !depth.has(r.target)) continue;
        if (poolSet.has(r.target)) continue;
        const minTargetD = depth.get(r.state) + 1;
        if ((depth.get(r.target) || 0) < minTargetD) {
          depth.set(r.target, minTargetD);
          changed = true;
        }
      }
      const byD = new Map();
      for (const s of nonPoolNodes) {
        const d = depth.get(s) || 0;
        if (!byD.has(d)) byD.set(d, []);
        byD.get(d).push(s);
      }
      const sortedDs = Array.from(byD.keys()).sort((a, b) => a - b);
      for (const d of sortedDs) {
        const group = byD.get(d);
        const colCounts = new Map();
        for (const s of group) {
          const col = statePrimary.get(s) || "";
          colCounts.set(col, (colCounts.get(col) || 0) + 1);
        }
        if (colCounts.size <= 1) continue;
        // Pick the column to keep at layer `d`: always keep `init`'s column if present,
        // else pick the most frequent primary column (alphabetical tie-break).
        let keepCol;
        if (group.includes(init)) {
          keepCol = statePrimary.get(init) || "";
        } else {
          keepCol = Array.from(colCounts.entries()).sort((a, b) => {
            if (b[1] !== a[1]) return b[1] - a[1];
            return a[0].localeCompare(b[0]);
          })[0][0];
        }
        for (const s of group) {
          if ((statePrimary.get(s) || "") !== keepCol) {
            depth.set(s, d + 1);
            changed = true;
          }
        }
      }
      if (!changed) break;
    }

    // Compact unique non-Pool depths into dense 0..maxInterD indices.
    const uniqueDs = Array.from(new Set(nonPoolNodes.map((s) => depth.get(s) || 0))).sort((a, b) => a - b);
    const dRemap = new Map(uniqueDs.map((oldD, i) => [oldD, i]));
    for (const s of nonPoolNodes) {
      depth.set(s, dRemap.get(depth.get(s) || 0) || 0);
    }
    const maxInterD = Math.max(0, uniqueDs.length - 1);
    const poolDepth = maxInterD + 1;
    for (const pk of poolKeys) {
      depth.set(pk, poolDepth);
    }

    const layers = new Map();
    for (let d = 0; d <= poolDepth; d++) layers.set(d, []);
    for (const k of allNodes) {
      const d = depth.get(k) || 0;
      if (!layers.has(d)) layers.set(d, []);
      layers.get(d).push(k);
    }

    // Build adjacency lists for barycenter crossing minimization.
    const incoming = new Map(allNodes.map((k) => [k, []]));
    const outgoing = new Map(allNodes.map((k) => [k, []]));
    for (const r of state.fsmRows) {
      const src = r.state;
      const dst = fsmTargetNodeKey(r, poolSet);
      if (!incoming.has(dst) || !outgoing.has(src)) continue;
      if ((depth.get(src) || 0) < (depth.get(dst) || 0)) {
        outgoing.get(src).push(dst);
        incoming.get(dst).push(src);
      }
    }

    // 4-pass forward/backward barycenter ordering across intermediate layers,
    // plus semantic lane ordering for terminal Pools:
    //   decline (top knockout lane) -> ok (middle approved lanes) -> other -> review (bottom fallback lane).
    const poolLaneRank = (poolName) => {
      const k = classifyPoolKind(poolName);
      return k === "decline" ? 0 : k === "ok" ? 1 : k === "other" ? 2 : 3;
    };
    const indexOf = () => {
      const m = new Map();
      for (const names of layers.values()) {
        names.forEach((k, i) => m.set(k, i));
      }
      return m;
    };
    const sortLayer = (d, adjMap) => {
      const names = layers.get(d);
      if (!names || names.length <= 1) return;
      const order = indexOf();
      const prevIdx = new Map(names.map((k, i) => [k, i]));
      names.sort((a, b) => {
        if (d === poolDepth) {
          const ra = poolLaneRank(a.slice(6));
          const rb = poolLaneRank(b.slice(6));
          if (ra !== rb) return ra - rb;
        }
        // Only average direct-neighbor (adjacent-layer) edges for cleaner alignment.
        const na = (adjMap.get(a) || []).filter((x) => Math.abs((depth.get(x) || 0) - d) === 1);
        const nb = (adjMap.get(b) || []).filter((x) => Math.abs((depth.get(x) || 0) - d) === 1);
        const ba = na.length ? na.reduce((sum, x) => sum + (order.get(x) ?? 0), 0) / na.length : (prevIdx.get(a) ?? 0);
        const bb = nb.length ? nb.reduce((sum, x) => sum + (order.get(x) ?? 0), 0) / nb.length : (prevIdx.get(b) ?? 0);
        if (Math.abs(ba - bb) > 1e-6) return ba - bb;
        return a.localeCompare(b);
      });
    };
    for (let pass = 0; pass < 4; pass++) {
      if (pass % 2 === 0) {
        for (let d = 1; d <= poolDepth; d++) sortLayer(d, incoming);
      } else {
        for (let d = poolDepth - 1; d >= 1; d--) sortLayer(d, outgoing);
      }
    }

    const colStep = 316;
    const gapY = 66;
    const cardW = 186;
    const topPad = 94; // Room for column header pills + top knockout skip-edge arc.
    const bottomPad = 116; // Room for bottom fallback skip-edge arc.

    // Dynamic port-scaled card heights at 24px pitch (matches main canvas `tr_route_pool` rings).
    const portPitch = 24;
    const portPad = 20;
    const heightMap = new Map();
    for (const k of allNodes) {
      const isPool = k.startsWith("POOL::");
      const outCnt = isPool ? 0 : state.fsmRows.filter((r) => r.state === k).length;
      const inCnt = state.fsmRows.filter((r) => fsmTargetNodeKey(r, poolSet) === k).length;
      const maxPorts = Math.max(outCnt, inCnt, 1);
      heightMap.set(k, Math.max(68, portPad * 2 + Math.max(0, maxPorts - 1) * portPitch));
    }

    const layerHeights = new Map();
    let totalH = 68;
    for (const [d, names] of layers.entries()) {
      const lh =
        names.reduce((sum, nm) => sum + (heightMap.get(nm) || 68), 0) +
        Math.max(0, names.length - 1) * gapY;
      layerHeights.set(d, lh);
      if (lh > totalH) totalH = lh;
    }

    const pos = new Map();
    for (const [d, names] of layers.entries()) {
      const lh = layerHeights.get(d) || 0;
      let curY = topPad + Math.round((totalH - lh) / 2);
      names.forEach((name) => {
        pos.set(name, { x: 36 + d * colStep, y: curY });
        curY += (heightMap.get(name) || 68) + gapY;
      });
    }

    // Track bounding box of intermediate columns so skip edges arc cleanly around cards.
    const topArcY = 48;
    const botArcY = topPad + totalH + 26;

    // Focus dimming calculation.
    const focusKey =
      state.fsmFocusMode && state.fsmSelectedNode
        ? state.fsmSelectedNode.kind === "pool"
          ? `POOL::${state.fsmSelectedNode.name}`
          : state.fsmSelectedNode.name
        : null;
    const connectedKeys = new Set();
    if (focusKey) {
      connectedKeys.add(focusKey);
      for (const r of state.fsmRows) {
        const tk = fsmTargetNodeKey(r, poolSet);
        if (r.state === focusKey || tk === focusKey) {
          connectedKeys.add(r.state);
          connectedKeys.add(tk);
        }
      }
    }

    const svg = $("fsmSvg");
    const layerEl = $("fsmNodesLayer");

    // --- Obstruction-Aware Direct Bezier + Nearest Clear Corridor Router ---
    const cardRects = allNodes.map((k) => {
      const p = pos.get(k);
      return { k, d: depth.get(k) || 0, x: p.x, y: p.y, w: cardW, h: heightMap.get(k) || 68 };
    });
    const sampleCubic = (sx, sy, c1x, c1y, c2x, c2y, tx, ty, steps = 22) => {
      const pts = [];
      for (let i = 1; i < steps; i++) {
        const t = i / steps;
        const u = 1 - t;
        pts.push({
          x: u*u*u*sx + 3*u*u*t*c1x + 3*u*t*t*c2x + t*t*t*tx,
          y: u*u*u*sy + 3*u*u*t*c1y + 3*u*t*t*c2y + t*t*t*ty,
        });
      }
      return pts;
    };
    const hitsBoxes = (pts, boxes, padX = 12, padY = 14) =>
      pts.some((pt) =>
        boxes.some(
          (b) =>
            pt.x >= b.x - padX &&
            pt.x <= b.x + b.w + padX &&
            pt.y >= b.y - padY &&
            pt.y <= b.y + b.h + padY
        )
      );
    const buildCorridorGeom = (sx, sy, tx, ty, cy) => {
      const lead = Math.min(72, Math.max(32, (tx - sx) * 0.22));
      const railX1 = sx + lead;
      const railX2 = tx - lead;
      const c1x = sx + lead * 0.58;
      const c2x = tx - lead * 0.58;
      const dPath =
        `M ${sx} ${sy} C ${c1x} ${sy}, ${c1x} ${cy}, ${railX1} ${cy} ` +
        `L ${railX2} ${cy} ` +
        `C ${c2x} ${cy}, ${c2x} ${ty}, ${tx} ${ty}`;
      return { dPath, railX1, railX2, midX: (railX1 + railX2) / 2, midY: cy };
    };
    const usedCorridors = [];
    const corridorBusy = (cy, x1, x2) =>
      usedCorridors.some((c) => Math.abs(c.y - cy) < 20 && x1 < c.x2 && x2 > c.x1);
    const planEdgeRoute = (sx, sy, tx, ty, dSrc, dDst) => {
      const midBoxes = cardRects.filter((b) => b.d > dSrc && b.d < dDst);
      const dx = Math.max(52, Math.abs(tx - sx) * 0.46);
      const directSamples = sampleCubic(sx, sy, sx + dx, sy, tx - dx, ty, tx, ty);
      if (midBoxes.length === 0 || !hitsBoxes(directSamples, midBoxes)) {
        return { kind: "direct", corridorY: null };
      }

      // Compute candidate clear horizontal corridors (gaps between cards, just above, just below).
      const candidates = [];
      const minTop = Math.min(...midBoxes.map((b) => b.y));
      const maxBot = Math.max(...midBoxes.map((b) => b.y + b.h));

      // Check internal gaps between merged vertical intervals of blocking intermediate cards.
      const intervals = midBoxes
        .map((b) => [b.y, b.y + b.h])
        .sort((a, b) => a[0] - b[0]);
      const merged = [];
      for (const iv of intervals) {
        if (!merged.length || iv[0] > merged[merged.length - 1][1]) {
          merged.push([iv[0], iv[1]]);
        } else {
          merged[merged.length - 1][1] = Math.max(merged[merged.length - 1][1], iv[1]);
        }
      }
      for (let i = 0; i < merged.length - 1; i++) {
        const gapTop = merged[i][1];
        const gapBot = merged[i + 1][0];
        if (gapBot - gapTop >= 42) {
          candidates.push((gapTop + gapBot) / 2);
        }
      }

      // Above & below tiers (clamped >= 46 so column headers at y=8..30 stay 100% clear).
      const topBase = Math.max(46, minTop - 28);
      candidates.push(topBase);
      candidates.push(maxBot + 28);
      candidates.push(maxBot + 54);
      candidates.push(maxBot + 80);

      // Prefer the closest corridor to the straight-line midpoint so detours stay compact.
      const targetMidY = (sy + ty) / 2;
      candidates.sort((a, b) => Math.abs(a - targetMidY) - Math.abs(b - targetMidY));

      for (const baseCy of candidates) {
        const cy = Math.max(46, Math.round(baseCy));
        const geom = buildCorridorGeom(sx, sy, tx, ty, cy);
        const testPts = [
          ...sampleCubic(sx, sy, sx + (geom.railX1 - sx) * 0.58, sy, sx + (geom.railX1 - sx) * 0.58, cy, geom.railX1, cy, 10),
          ...sampleCubic(geom.railX2, cy, tx - (tx - geom.railX2) * 0.58, cy, tx - (tx - geom.railX2) * 0.58, ty, tx, ty, 10),
        ];
        if (!corridorBusy(cy, sx, tx) && !hitsBoxes(testPts, midBoxes, 6, 8)) {
          usedCorridors.push({ y: cy, x1: sx, x2: tx });
          return { kind: "corridor", corridorY: cy };
        }
      }

      // Final fallback below all intermediate cards with stacking offset.
      let fallbackY = Math.round(maxBot + 30);
      while (corridorBusy(fallbackY, sx, tx)) fallbackY += 24;
      usedCorridors.push({ y: fallbackY, x1: sx, x2: tx });
      return { kind: "corridor", corridorY: fallbackY };
    };

    // Pass 1: Plan every edge route using card centers so port sorting matches real detour direction.
    const plannedRoutes = new Map();
    state.fsmRows.forEach((r, idx) => {
      const tk = fsmTargetNodeKey(r, poolSet);
      const sp = pos.get(r.state);
      const tp = pos.get(tk);
      if (!sp || !tp) return;
      const sx = sp.x + cardW;
      const sy = sp.y + (heightMap.get(r.state) || 68) / 2;
      const tx = tp.x - 5;
      const ty = tp.y + (heightMap.get(tk) || 68) / 2;
      const dSrc = depth.get(r.state) || 0;
      const dDst = depth.get(tk) || 0;
      plannedRoutes.set(idx, planEdgeRoute(sx, sy, tx, ty, dSrc, dDst));
    });

    const maxCardY = Math.max(...cardRects.map((b) => b.y + b.h), 420);
    const maxCorridorY = usedCorridors.length > 0 ? Math.max(...usedCorridors.map((c) => c.y)) : 0;
    const canvasW = Math.max(1200, (poolDepth + 1) * colStep - 38);
    const canvasH = Math.max(520, Math.max(maxCardY, maxCorridorY) + 52);
    state.fsmCanvasBounds = { w: canvasW, h: canvasH };
    svg.style.width = `${canvasW}px`;
    svg.style.height = `${canvasH}px`;
    layerEl.style.width = `${canvasW}px`;
    layerEl.style.height = `${canvasH}px`;
    applyFsmZoom();

    const finishWire = (toKey, isPool) => {
      if (!state.fsmWiring) return;
      const from = state.fsmWiring.from;
      state.fsmWiring = null;
      clearFsmWirePreview();
      if (from === toKey) return;
      const targetName = isPool ? toKey.slice(6) : toKey;
      insertFsmRuleForState(from, targetName);
      state.fsmSelectedNode = { kind: "state", name: from };
      renderFsmFlow();
    };

    layerEl.innerHTML = "";
    const headerBoxes = [];
    for (let d = 0; d <= poolDepth; d++) {
      const names = layers.get(d) || [];
      if (names.length === 0) continue;
      const hx = 36 + d * colStep;
      const hdr = document.createElement("div");
      if (d === poolDepth) {
        hdr.className = "fsm-col-header pool";
        hdr.textContent = tx`End pools`;
        hdr.title = tx`Columns allowed in the end pools`;
      } else {
        const colName = statePrimary.get(names[0]) || "";
        hdr.className = "fsm-col-header";
        hdr.textContent = colName || `LAYER ${d + 1}`;
        hdr.title = tx`Column checked at this level: ${colName}`;
      }
      hdr.style.left = `${hx}px`;
      hdr.style.top = "8px";
      layerEl.appendChild(hdr);
      headerBoxes.push({ x: hx - 4, y: 4, w: cardW + 8, h: 28 });
    }
    // Compute exact sorted port Y coordinates BEFORE rendering cards so DOM `.fsm-port-ring`
    // handles sit at the exact pixel coordinates where SVG Bezier curves attach.
    const outIndicesByState = new Map();
    const inIndicesByTarget = new Map();
    state.fsmRows.forEach((r, idx) => {
      const tk = fsmTargetNodeKey(r, poolSet);
      if (!pos.has(r.state) || !pos.has(tk)) return;
      if (!outIndicesByState.has(r.state)) outIndicesByState.set(r.state, []);
      outIndicesByState.get(r.state).push(idx);
      if (!inIndicesByTarget.has(tk)) inIndicesByTarget.set(tk, []);
      inIndicesByTarget.get(tk).push(idx);
    });
    const outPortY = new Map();
    const inPortY = new Map();
    const edgeOutRank = (idx) => {
      const route = plannedRoutes.get(idx);
      if (route && route.kind === "corridor") return route.corridorY;
      const r = state.fsmRows[idx];
      const tk = fsmTargetNodeKey(r, poolSet);
      return (pos.get(tk)?.y || 0) + (heightMap.get(tk) || 68) / 2;
    };
    const edgeInRank = (idx) => {
      const route = plannedRoutes.get(idx);
      if (route && route.kind === "corridor") return route.corridorY;
      const r = state.fsmRows[idx];
      return (pos.get(r.state)?.y || 0) + (heightMap.get(r.state) || 68) / 2;
    };
    for (const [st, list] of outIndicesByState.entries()) {
      const p = pos.get(st);
      const h = heightMap.get(st) || 68;
      const span = Math.max(0, h - portPad * 2);
      list.sort((a, b) => {
        const dy = edgeOutRank(a) - edgeOutRank(b);
        return dy !== 0 ? dy : a - b;
      });
      list.forEach((ei, i) => {
        outPortY.set(ei, list.length === 1 ? p.y + h / 2 : p.y + portPad + (span * i) / (list.length - 1));
      });
    }
    for (const [tk, list] of inIndicesByTarget.entries()) {
      const p = pos.get(tk);
      const h = heightMap.get(tk) || 68;
      const span = Math.max(0, h - portPad * 2);
      list.sort((a, b) => {
        const dy = edgeInRank(a) - edgeInRank(b);
        return dy !== 0 ? dy : a - b;
      });
      list.forEach((ei, i) => {
        inPortY.set(ei, list.length === 1 ? p.y + h / 2 : p.y + portPad + (span * i) / (list.length - 1));
      });
    }

    const edgeKindFor = (targetKey) => {
      if (!targetKey.startsWith("POOL::")) return "state";
      return classifyPoolKind(targetKey.slice(6));
    };

    const renderOutRingsHtml = (stateKey, p) => {
      const list = outIndicesByState.get(stateKey) || [];
      if (list.length === 0) {
        return `<div class="fsm-handle out" data-fsm-out="${esc(stateKey)}" title="${tx`Drag to add a rule`}"></div>`;
      }
      return list
        .map((ei) => {
          const r = state.fsmRows[ei];
          const tk = fsmTargetNodeKey(r, poolSet);
          const ek = edgeKindFor(tk);
          const sel = ei === state.fsmSelectedRuleIdx;
          const focused = !focusKey || r.state === focusKey || tk === focusKey;
          const dimCls = !focused ? " fsm-dim" : "";
          const topPx = Math.round((outPortY.get(ei) ?? p.y + 34) - p.y);
          return `<div class="fsm-port-ring out kind-${ek}${sel ? " selected" : ""}${dimCls}" style="top:${topPx}px" data-fsm-out="${esc(stateKey)}" data-fsm-port-out="${ei}" data-port-y="${outPortY.get(ei) ?? p.y + 34}" title="${tx`${esc(r.when)} → ${esc(r.target)} (click to edit, drag to add a connection)`}"></div>`;
        })
        .join("");
    };

    const renderInRingsHtml = (nodeKey, p, isInit) => {
      if (isInit) return "";
      const list = inIndicesByTarget.get(nodeKey) || [];
      if (list.length === 0) {
        return `<div class="fsm-handle in" data-fsm-in="${esc(nodeKey)}" title="${tx`Drop a line here`}"></div>`;
      }
      return list
        .map((ei) => {
          const r = state.fsmRows[ei];
          const ek = edgeKindFor(nodeKey);
          const sel = ei === state.fsmSelectedRuleIdx;
          const focused = !focusKey || r.state === focusKey || nodeKey === focusKey;
          const dimCls = !focused ? " fsm-dim" : "";
          const topPx = Math.round((inPortY.get(ei) ?? p.y + 34) - p.y);
          return `<div class="fsm-port-ring in kind-${ek}${sel ? " selected" : ""}${dimCls}" style="top:${topPx}px" data-fsm-in="${esc(nodeKey)}" data-fsm-port-in="${ei}" title="${tx`${esc(r.state)}: ${esc(r.when)} (click to go to the rule it comes from)`}"></div>`;
        })
        .join("");
    };

    for (const k of allNodes) {
      const p = pos.get(k);
      const h = heightMap.get(k) || 68;
      const isPool = k.startsWith("POOL::");
      const cardDimCls = focusKey && !connectedKeys.has(k) ? " fsm-node-dim" : "";
      const card = document.createElement("div");
      card.style.left = `${p.x}px`;
      card.style.top = `${p.y}px`;
      card.style.height = `${h}px`;

      if (isPool) {
        const poolName = k.slice(6);
        const kind = classifyPoolKind(poolName);
        const inCnt = (inIndicesByTarget.get(k) || []).length;
        const isSelected =
          state.fsmSelectedNode?.kind === "pool" && state.fsmSelectedNode.name === poolName;
        card.className = `fsm-state-card end pool-${kind}${isSelected ? " selected" : ""}${cardDimCls}`;
        card.dataset.fsmPool = poolName;
        card.innerHTML = `
          <div class="fsm-card-head">
            <div class="fsm-state-title" title="${esc(poolName)}">${esc(poolName)}</div>
          </div>
          <div class="fsm-state-meta"><span class="fsm-pool-tag">${tx`End pool`}</span><span>${tx`Rules (${inCnt})`}</span></div>
          ${renderInRingsHtml(k, p, false)}
        `;
        card.addEventListener("click", (e) => {
          if (e.target.closest("[data-fsm-port-in]")) return;
          e.stopPropagation();
          state.fsmSelectedNode = { kind: "pool", name: poolName };
          state.fsmSelectedRuleIdx = null;
          renderFsmFlow();
        });
        card.addEventListener("mouseenter", () => {
          if (state.fsmWiring) card.classList.add("wire-target");
        });
        card.addEventListener("mouseleave", () => card.classList.remove("wire-target"));
        card.addEventListener("mouseup", (e) => {
          if (!state.fsmWiring) return;
          e.stopPropagation();
          finishWire(k, true);
        });
      } else {
        const isInit = k === init;
        const outCnt = (outIndicesByState.get(k) || []).length;
        const primaryCol = getStatePrimaryCol(k);
        const colTag = primaryCol ? `<span class="fsm-col-chip">${esc(primaryCol)}</span> · ` : "";
        const isSelected =
          state.fsmSelectedNode?.kind === "state" && state.fsmSelectedNode.name === k;
        card.className = `fsm-state-card${isInit ? " start" : ""}${isSelected ? " selected" : ""}${cardDimCls}`;
        card.innerHTML = `
          <div class="fsm-card-head">
            <div class="fsm-state-title" title="${esc(k)}">${esc(k)}</div>
          </div>
          <div class="fsm-state-meta">${isInit ? tx`Start · ` : ""}${colTag}${tx`Rules (${outCnt})`}</div>
          ${renderInRingsHtml(k, p, isInit)}
          ${renderOutRingsHtml(k, p)}
        `;
        card.addEventListener("click", (e) => {
          if (e.target.closest("[data-fsm-out]") || e.target.closest("[data-fsm-in]")) return;
          e.stopPropagation();
          state.fsmSelectedNode = { kind: "state", name: k };
          state.fsmSelectedRuleIdx = null;
          renderFsmFlow();
        });
        card.querySelectorAll("[data-fsm-out]").forEach((ring) => {
          let downX = 0;
          let downY = 0;
          let didDrag = false;
          ring.addEventListener("mousedown", (e) => {
            e.stopPropagation();
            e.preventDefault();
            downX = e.clientX;
            downY = e.clientY;
            didDrag = false;
            const startY = ring.dataset.portY ? Number(ring.dataset.portY) : p.y + h / 2;
            state.fsmWiring = { from: k, startX: p.x + cardW, startY };
          });
          ring.addEventListener("mousemove", (e) => {
            if (state.fsmWiring && Math.hypot(e.clientX - downX, e.clientY - downY) >= 5) {
              didDrag = true;
            }
          });
          ring.addEventListener("click", (e) => {
            e.stopPropagation();
            if (didDrag || !ring.dataset.fsmPortOut) return;
            const ei = parseInt(ring.dataset.fsmPortOut, 10);
            state.fsmSelectedRuleIdx = ei;
            state.fsmSelectedNode = { kind: "state", name: k };
            renderFsmFlow();
            const activeCard = document.querySelector("#fsmSidePanel .fsm-rule-card.active");
            if (activeCard) activeCard.scrollIntoView({ block: "nearest" });
          });
        });
        if (!isInit) {
          card.addEventListener("mouseenter", () => {
            if (state.fsmWiring && state.fsmWiring.from !== k) card.classList.add("wire-target");
          });
          card.addEventListener("mouseleave", () => card.classList.remove("wire-target"));
          card.addEventListener("mouseup", (e) => {
            if (!state.fsmWiring) return;
            e.stopPropagation();
            finishWire(k, false);
          });
        }
      }
      card.querySelectorAll("[data-fsm-port-in]").forEach((ring) => {
        ring.addEventListener("click", (e) => {
          e.stopPropagation();
          const ei = parseInt(ring.dataset.fsmPortIn, 10);
          const r = state.fsmRows[ei];
          state.fsmSelectedRuleIdx = ei;
          if (r) state.fsmSelectedNode = { kind: "state", name: r.state };
          renderFsmFlow();
          const activeCard = document.querySelector("#fsmSidePanel .fsm-rule-card.active");
          if (activeCard) activeCard.scrollIntoView({ block: "nearest" });
        });
      });
      layerEl.appendChild(card);
    }

    let html = svg.querySelector("defs").outerHTML;
    let labelsHtml = "";
    const pairTotal = new Map();
    for (const r of state.fsmRows) {
      const pk = `${r.state}->${fsmTargetNodeKey(r, poolSet)}`;
      pairTotal.set(pk, (pairTotal.get(pk) || 0) + 1);
    }
    const pairOcc = new Map();
    let botSkipIdx = 0;
    let topSkipIdx = 0;

    // 2D bounding boxes for node cards, column headers, and already-placed label pills (prevents overlaps).
    const nodeBoxes = [
      ...headerBoxes,
      ...allNodes.map((k) => {
        const p = pos.get(k);
        const h = heightMap.get(k) || 68;
        return { x: p.x - 5, y: p.y - 5, w: cardW + 10, h: h + 10 };
      }),
    ];
    const placedLabels = [];
    const overlaps = (a, b) =>
      a.x < b.x + b.w && a.x + a.w > b.x && a.y < b.y + b.h && a.y + a.h > b.y;
    const resolveLabelPos = (cx, cy, w, h) => {
      const yOffsets = [0, -20, 20, -40, 40, -60, 60];
      const xOffsets = [0, -18, 18, -36, 36];
      for (const dy of yOffsets) {
        for (const dx of xOffsets) {
          const cand = { x: cx + dx - w / 2, y: cy + dy - h / 2, w, h };
          if (cand.x < 4 || cand.y < 4) continue;
          const hitLabel = placedLabels.some((b) => overlaps(cand, b));
          const hitNode = nodeBoxes.some((b) => overlaps(cand, b));
          if (!hitLabel && !hitNode) {
            placedLabels.push(cand);
            return { mx: cx + dx, my: cy + dy };
          }
        }
      }
      const fallback = { x: cx - w / 2, y: cy - h / 2, w, h };
      placedLabels.push(fallback);
      return { mx: cx, my: cy };
    };

    state.fsmRows.forEach((r, idx) => {
      const targetKey = fsmTargetNodeKey(r, poolSet);
      const sp = pos.get(r.state);
      const tp = pos.get(targetKey);
      if (!sp || !tp) return;
      const pk = `${r.state}->${targetKey}`;
      const occ = pairOcc.get(pk) || 0;
      const total = pairTotal.get(pk) || 1;
      pairOcc.set(pk, occ + 1);
      const curveOffset = (occ - (total - 1) / 2) * 26;

      const isPool = targetKey.startsWith("POOL::");
      const poolKind = isPool ? classifyPoolKind(targetKey.slice(6)) : null;
      const route = plannedRoutes.get(idx) || { kind: "direct", corridorY: null };
      const isCorridor = route.kind === "corridor";

      const sx = sp.x + cardW;
      const sy = outPortY.get(idx) ?? sp.y + (heightMap.get(r.state) || 68) / 2;
      // Stop arrow tip cleanly at the left rim of the 11px hollow input ring (matches tr_route_pool).
      const tx = tp.x - 5;
      const ty = inPortY.get(idx) ?? tp.y + (heightMap.get(targetKey) || 68) / 2;
      const sel = idx === state.fsmSelectedRuleIdx;
      const isFocusedEdge = !focusKey || r.state === focusKey || targetKey === focusKey;
      const dimCls = !isFocusedEdge ? " fsm-dim" : "";
      const focusEdgeCls = focusKey && isFocusedEdge && !sel ? " fsm-edge-focus" : "";

      const primaryCol = getStatePrimaryCol(r.state);
      const lbl = formatFsmEdgeLabel(r, primaryCol, isCorridor);
      const deltaRaw = String(r.score_delta ?? "").trim();
      const deltaNum = Number(deltaRaw);
      const deltaSuffix = deltaRaw && !Number.isNaN(deltaNum) && deltaNum !== 0
        ? ` (${deltaNum > 0 ? "+" : ""}${deltaRaw})`
        : "";
      const fullTip = `${r.state} → ${r.target}\nwhen: ${r.when}${deltaSuffix ? "\nΔscore: " + deltaRaw : ""}`;

      let dPath;
      let rawMx;
      let rawMy;
      if (isCorridor) {
        const geom = buildCorridorGeom(sx, sy, tx, ty, route.corridorY);
        dPath = geom.dPath;
        rawMx = geom.midX;
        rawMy = geom.midY;
      } else {
        const dx = Math.max(52, Math.abs(tx - sx) * 0.46);
        const c1x = sx + dx;
        const c2x = tx - dx;
        const cy1 = sy + curveOffset;
        const cy2 = ty + curveOffset;
        dPath = `M ${sx} ${sy} C ${c1x} ${cy1}, ${c2x} ${cy2}, ${tx} ${ty}`;
        let t = 0.5;
        if (ty > sy + 24) t = 0.30;
        else if (ty < sy - 24) t = 0.70;
        if (total > 1) t = Math.min(0.8, Math.max(0.2, t + (occ - (total - 1) / 2) * 0.14));
        const u = 1 - t;
        rawMx = u*u*u*sx + 3*u*u*t*c1x + 3*u*t*t*c2x + t*t*t*tx;
        rawMy = u*u*u*sy + 3*u*u*t*cy1 + 3*u*t*t*cy2 + t*t*t*ty;
      }

      const w = Math.max(42, lbl.length * 6.0 + 12);
      const { mx, my } = resolveLabelPos(rawMx, rawMy, w, 17);
      const poolCls = isPool ? ` pool-${poolKind}` : "";
      const marker = sel ? "fsm-arrow-sel" : isPool ? `fsm-arrow-${poolKind}` : "fsm-arrow";

      html += `<path class="fsm-edge${poolCls}${focusEdgeCls}${dimCls}${sel ? " selected" : ""}" data-ridx="${idx}" d="${dPath}" marker-end="url(#${marker})"><title>${esc(fullTip)}</title></path>`;
      labelsHtml += `<g class="fsm-lbl-group${dimCls}" data-ridx="${idx}" style="cursor:pointer"><title>${esc(fullTip)}</title><rect class="fsm-lbl-bg${poolCls}${sel ? " selected" : ""}" x="${mx - w / 2}" y="${my - 8}" width="${w}" height="16" rx="4" /><text class="fsm-lbl" x="${mx}" y="${my + 3}" text-anchor="middle">${esc(lbl)}</text></g>`;
    });
    // Render labels after all edges so edge strokes never cross through text pills.
    svg.innerHTML = html + labelsHtml;
    svg.querySelectorAll("[data-ridx]").forEach((el) => {
      el.addEventListener("click", (e) => {
        e.stopPropagation();
        const ridx = parseInt(el.dataset.ridx, 10);
        const r = state.fsmRows[ridx];
        state.fsmSelectedRuleIdx = ridx;
        if (r) state.fsmSelectedNode = { kind: "state", name: r.state };
        renderFsmFlow();
        const activeCard = document.querySelector("#fsmSidePanel .fsm-rule-card.active");
        if (activeCard) activeCard.scrollIntoView({ block: "nearest" });
      });
    });
  }

  function renderFsmSidePanel() {
    const panel = $("fsmSidePanel");
    if (!panel) return;
    const { init, intermediates, pools, poolSet, stateSet } = getFsmStates();

    let sel = state.fsmSelectedNode;
    if (
      sel &&
      ((sel.kind === "pool" && !poolSet.has(sel.name)) ||
        (sel.kind === "state" && !stateSet.has(sel.name)))
    ) {
      sel = null;
      state.fsmSelectedNode = null;
    }

    if (!sel) {
      const allStates = [init, ...intermediates];
      const statePills = allStates
        .map(
          (s) =>
            `<button class="fsm-ro-pill ${s === init ? "pool-ok" : "state-ref"}" data-pick-state="${esc(s)}" style="cursor:pointer">${esc(s)}</button>`
        )
        .join("");
      const poolPills = pools
        .map(
          (p) =>
            `<button class="fsm-ro-pill pool-${classifyPoolKind(p)}" data-pick-pool="${esc(p)}" style="cursor:pointer">${esc(p)}</button>`
        )
        .join("");
      panel.innerHTML = `
        <div class="fsm-panel-header">
          <span class="fsm-ro-pill state-ref">${tx`Overview`}</span>
          <div class="fsm-panel-title">${tx`${allStates.length} states · ${pools.length} pools`}</div>
        </div>
        <div class="fsm-panel-section">
          <div class="fsm-panel-note" style="margin-top:0">${tx`Click a card on the left or a name below to rename it, add or remove rules, and light up its connections. Click an empty part of the canvas to show all connections again.`}</div>
        </div>
        <div class="fsm-panel-section">
          <div class="fsm-panel-section-head"><span>${tx`States`}</span></div>
          <div class="pill-row">${statePills}</div>
        </div>
        <div class="fsm-panel-section">
          <div class="fsm-panel-section-head"><span>${tx`End pools`}</span></div>
          <div class="pill-row">${poolPills || `<span class="muted">${tx`No pools yet`}</span>`}</div>
        </div>
      `;
      panel.querySelectorAll("[data-pick-state]").forEach((btn) => {
        btn.addEventListener("click", () => {
          state.fsmSelectedNode = { kind: "state", name: btn.dataset.pickState };
          state.fsmSelectedRuleIdx = null;
          renderFsmFlow();
        });
      });
      panel.querySelectorAll("[data-pick-pool]").forEach((btn) => {
        btn.addEventListener("click", () => {
          state.fsmSelectedNode = { kind: "pool", name: btn.dataset.pickPool };
          state.fsmSelectedRuleIdx = null;
          renderFsmFlow();
        });
      });
      return;
    }

    if (sel.kind === "pool") {
      const poolName = sel.name;
      const kind = classifyPoolKind(poolName);
      const inRules = state.fsmRows
        .map((r, i) => ({ r, i }))
        .filter((x) => x.r.target === poolName);
      const allStates = [init, ...intermediates];
      const inHtml = inRules.length
        ? inRules
            .map(
              ({ r, i }) => `
              <div class="fsm-in-item" data-in-idx="${i}" title="${tx`Click to edit the state it comes from`}">
                <div class="fsm-in-item-top"><span>${esc(r.state)}</span><span class="muted">Δ ${esc(formatFsmDelta(r.score_delta))}</span></div>
                <div class="fsm-in-item-when">${esc(r.when)}</div>
              </div>`
            )
            .join("")
        : `<div class="muted" style="padding:6px 0">${tx`No rule leads to this pool yet.`}</div>`;

      panel.innerHTML = `
        <div class="fsm-panel-header">
          <span class="fsm-ro-pill pool-${kind}">${tx`End pool`}</span>
          <div class="fsm-panel-title" title="${esc(poolName)}">${esc(poolName)}</div>
        </div>
        <div class="fsm-panel-section">
          <div class="fsm-panel-section-head"><span>${tx`Name of the pool`}</span></div>
          <div class="fsm-inline-row">
            <input id="fsmPanelNameInput" value="${esc(poolName)}" aria-label="${tx`Pool name`}" />
            <button id="fsmPanelRenameBtn" class="btn btn-primary btn-sm">${tx`Rename`}</button>
          </div>
          <div class="fsm-panel-note">${tx`A rename or delete also changes the list of <code>pools</code> and every rule that leads here.`}</div>
          <div style="margin-top:8px">
            <button id="fsmPanelDeleteBtn" class="btn btn-danger btn-sm">${tx`Delete pool`}</button>
          </div>
        </div>
        <div class="fsm-panel-section">
          <div class="fsm-panel-section-head"><span>${tx`Rules that lead here (${inRules.length})`}</span></div>
          ${inHtml}
          <div style="margin-top:10px;padding-top:8px;border-top:1px solid var(--border)">
            <div class="fsm-mini-lbl" style="margin-bottom:4px">${tx`Connect a state to this pool`}</div>
            <div class="fsm-inline-row">
              <select id="fsmPoolConnectFrom">${allStates.map((s) => `<option value="${esc(s)}">${esc(s)}</option>`).join("")}</select>
              <button id="fsmPoolConnectBtn" class="btn btn-secondary btn-sm">${tx`+ Connect`}</button>
            </div>
          </div>
        </div>
      `;

      const doRename = () => renameFsmPool(poolName, $("fsmPanelNameInput").value);
      $("fsmPanelRenameBtn").addEventListener("click", doRename);
      $("fsmPanelNameInput").addEventListener("keydown", (e) => {
        if (e.key === "Enter") {
          e.preventDefault();
          doRename();
        }
      });
      $("fsmPanelDeleteBtn").addEventListener("click", () => deleteFsmPool(poolName));
      panel.querySelectorAll("[data-in-idx]").forEach((el) => {
        el.addEventListener("click", () => {
          const idx = parseInt(el.dataset.inIdx, 10);
          const r = state.fsmRows[idx];
          if (!r) return;
          state.fsmSelectedNode = { kind: "state", name: r.state };
          state.fsmSelectedRuleIdx = idx;
          renderFsmFlow();
        });
      });
      $("fsmPoolConnectBtn").addEventListener("click", () => {
        const from = $("fsmPoolConnectFrom").value;
        insertFsmRuleForState(from, poolName);
        state.fsmSelectedNode = { kind: "state", name: from };
        renderFsmFlow();
      });
    } else {
      const stateName = sel.name;
      const isInit = stateName === init;
      const { cols } = getFsmColumns();
      const primaryCol = getStatePrimaryCol(stateName);
      const outRules = state.fsmRows
        .map((r, i) => ({ r, i }))
        .filter((x) => x.r.state === stateName);
      const inRules = state.fsmRows
        .map((r, i) => ({ r, i }))
        .filter((x) => x.r.target === stateName);
      const hasOtherwise = outRules.some(({ r }) => {
        const w = String(r.when || "").trim().toUpperCase();
        return w === "OTHERWISE" || w === "TRUE";
      });

      const renderRuleConditionBody = (r, i) => {
        const ast = parseFsmWhen(r.when);
        if (ast.kind === "otherwise") {
          return `<div class="fsm-otherwise-pill">${tx`OTHERWISE (when nothing above holds)`}</div>`;
        }
        if (ast.kind === "raw") {
          return `
            <div class="fsm-panel-note" style="margin-top:0;margin-bottom:4px">${tx`Free expression (with brackets or NOT)`}</div>
            <div class="fsm-inline-row">
              <input data-live-field="when" data-ridx="${i}" value="${esc(r.when)}" placeholder="${tx`e.g. age < 25 or OTHERWISE`}" />
              <button class="btn btn-ghost btn-sm" data-to-struct="${i}" title="${tx`Turn it back into a condition from lists`}">${tx`Use lists`}</button>
            </div>`;
        }
        const rowsHtml = ast.clauses
          .map((c, ci) => {
            const noVal = c.op === "IS NULL" || c.op === "IS NOT NULL";
            const joinHtml =
              ci > 0
                ? `<div class="fsm-join-row">
                     <select class="fsm-join-select" data-clause-join="${i}:${ci - 1}">
                       <option value="AND"${ast.joins[ci - 1] === "AND" ? " selected" : ""}>AND</option>
                       <option value="OR"${ast.joins[ci - 1] === "OR" ? " selected" : ""}>OR</option>
                     </select>
                   </div>`
                : "";
            const delDisabled = ast.clauses.length <= 1 ? "disabled" : "";
            return `${joinHtml}
              <div class="fsm-clause-box">
                <div class="fsm-clause-top">
                  <select data-clause-col="${i}:${ci}">${buildColOptionsHtml(c.col, cols)}</select>
                  <button class="fsm-mini-btn del" data-clause-del="${i}:${ci}" title="${tx`Remove this part of the condition`}" ${delDisabled}>×</button>
                </div>
                <div class="fsm-clause-bottom${noVal ? " no-val" : ""}">
                  <select data-clause-op="${i}:${ci}">${buildOpOptionsHtml(c.op)}</select>
                  ${noVal ? "" : `<input data-clause-val="${i}:${ci}" value="${esc(c.val)}" placeholder="${tx`Value`}" />`}
                </div>
              </div>`;
          })
          .join("");
        return `
          <div class="fsm-clause-list">${rowsHtml}</div>
          <div class="fsm-clause-actions">
            <button class="btn btn-ghost btn-sm" data-clause-add="${i}:AND">+ AND</button>
            <button class="btn btn-ghost btn-sm" data-clause-add="${i}:OR">+ OR</button>
          </div>`;
      };

      const outHtml = outRules.length
        ? outRules
            .map(({ r, i }, localIdx) => {
              const isActive = i === state.fsmSelectedRuleIdx;
              const isOtherwise = parseFsmWhen(r.when).kind === "otherwise";
              const upDis = localIdx === 0 ? "disabled" : "";
              const dnDis = localIdx === outRules.length - 1 ? "disabled" : "";
              return `
                <div class="fsm-rule-card${isActive ? " active" : ""}" data-card-ridx="${i}">
                  <div class="fsm-rule-card-top">
                    <div class="fsm-cond-mode-row">
                      <span>#${localIdx + 1}</span>
                      <button class="fsm-mode-chip${!isOtherwise ? " active" : ""}" data-mode-rule="${i}:cond">${tx`Condition`}</button>
                      <button class="fsm-mode-chip${isOtherwise ? " active" : ""}" data-mode-rule="${i}:other">OTHERWISE</button>
                    </div>
                    <div class="fsm-rule-card-btns">
                      <button class="fsm-mini-btn" data-move="-1" data-ridx="${i}" title="${tx`Move up (checked earlier)`}" ${upDis}>↑</button>
                      <button class="fsm-mini-btn" data-move="1" data-ridx="${i}" title="${tx`Move down (checked later)`}" ${dnDis}>↓</button>
                      <button class="fsm-mini-btn del" data-del-ridx="${i}" title="${tx`Delete this rule`}">×</button>
                    </div>
                  </div>
                  ${renderRuleConditionBody(r, i)}
                  <div class="fsm-rule-card-grid">
                    <label class="fsm-mini-lbl">${tx`target`}
                      <select data-change-field="target" data-ridx="${i}">${buildTargetOptionsHtml(r.target, pools, intermediates)}</select>
                    </label>
                    <label class="fsm-mini-lbl">Δscore
                      <input data-live-field="score_delta" data-ridx="${i}" value="${esc(r.score_delta)}" style="text-align:right" />
                    </label>
                  </div>
                </div>`;
            })
            .join("")
        : `<div class="muted" style="padding:6px 0">${tx`This state has no rules yet. Press “+ Add rule” at the top right.`}</div>`;

      const inSection = inRules.length
        ? `<div class="fsm-panel-section">
             <div class="fsm-panel-section-head"><span>${tx`Comes from (${inRules.length})`}</span></div>
             ${inRules
               .map(
                 ({ r, i }) => `
                 <div class="fsm-in-item" data-in-idx="${i}" title="${tx`Click to go to the state it comes from`}">
                   <div class="fsm-in-item-top"><span>${esc(r.state)}</span><span class="muted">Δ ${esc(formatFsmDelta(r.score_delta))}</span></div>
                   <div class="fsm-in-item-when">${esc(r.when)}</div>
                 </div>`
               )
               .join("")}
           </div>`
        : "";

      const primaryColSection = `
        <div class="fsm-panel-section">
          <div class="fsm-panel-section-head"><span>${tx`Column checked at this level`}</span></div>
          <div class="fsm-inline-row">
            <select id="fsmStatePrimaryCol">${buildColOptionsHtml(primaryCol, cols)}</select>
            <button id="fsmApplyPrimaryColBtn" class="btn btn-ghost btn-sm" title="${tx`Use this column as the main condition of every rule at this level`}">${tx`Use for this level`}</button>
          </div>
          ${cols.length === 0 ? `<div class="fsm-panel-note">${tx`Connect an earlier step to get a list of columns.`}</div>` : `<div class="fsm-panel-note">${tx`New rules use this column. In each condition you can choose another column or <code>$score</code>.`}</div>`}
        </div>`;

      const renameSection = isInit
        ? `<div class="fsm-panel-note">${tx`The pipeline starts in this state (<code>initial_state</code>).`}</div>`
        : `<div class="fsm-panel-section">
             <div class="fsm-panel-section-head"><span>${tx`Name of the state`}</span></div>
             <div class="fsm-inline-row">
               <input id="fsmPanelNameInput" value="${esc(stateName)}" aria-label="${tx`State name`}" />
               <button id="fsmPanelRenameBtn" class="btn btn-primary btn-sm">${tx`Rename`}</button>
             </div>
             <div style="margin-top:8px">
               <button id="fsmPanelDeleteBtn" class="btn btn-danger btn-sm">${tx`Delete state`}</button>
             </div>
           </div>`;

      panel.innerHTML = `
        <div class="fsm-panel-header">
          <span class="fsm-ro-pill ${isInit ? "pool-ok" : "state-ref"}">${isInit ? tx`First state` : tx`State`}</span>
          <div class="fsm-panel-title" title="${esc(stateName)}">${esc(stateName)}</div>
        </div>
        ${renameSection}
        ${primaryColSection}
        <div class="fsm-panel-section">
          <div class="fsm-panel-section-head">
            <span>${tx`Rules (${outRules.length})`}</span>
            <button id="fsmPanelAddDownstreamBtn" class="btn btn-secondary btn-sm">${tx`+ Add rule`}</button>
          </div>
          ${outRules.length > 0 && !hasOtherwise ? `<div class="fsm-warn-note">${tx`▲ There is no <code>OTHERWISE</code> rule. Add one so that every row comes to an end.`}</div>` : ""}
          ${outHtml}
        </div>
        ${inSection}
      `;

      if (!isInit) {
        const doRename = () => renameFsmState(stateName, $("fsmPanelNameInput").value);
        $("fsmPanelRenameBtn").addEventListener("click", doRename);
        $("fsmPanelNameInput").addEventListener("keydown", (e) => {
          if (e.key === "Enter") {
            e.preventDefault();
            doRename();
          }
        });
        $("fsmPanelDeleteBtn").addEventListener("click", () => deleteFsmState(stateName));
      }

      $("fsmStatePrimaryCol").addEventListener("change", (e) => {
        state.fsmStateColMap[stateName] = e.target.value;
        renderFsmCanvas();
      });
      $("fsmApplyPrimaryColBtn").addEventListener("click", () => {
        const chosen = $("fsmStatePrimaryCol").value;
        state.fsmStateColMap[stateName] = chosen;
        let updated = 0;
        for (const r of state.fsmRows) {
          if (r.state !== stateName) continue;
          const ast = parseFsmWhen(r.when);
          if (ast.kind === "clauses" && ast.clauses.length > 0) {
            ast.clauses[0].col = chosen;
            r.when = serializeFsmWhen(ast);
            updated += 1;
          }
        }
        renderFsmFlow();
        toast(tx`${updated} rules at this level now use ${chosen}`);
      });

      $("fsmPanelAddDownstreamBtn").addEventListener("click", () => {
        insertFsmRuleForState(stateName);
        renderFsmFlow();
        const activeCard = panel.querySelector(".fsm-rule-card.active");
        if (activeCard) activeCard.scrollIntoView({ block: "nearest" });
      });

      panel.querySelectorAll("[data-mode-rule]").forEach((btn) => {
        btn.addEventListener("click", () => {
          const [idxStr, mode] = btn.dataset.modeRule.split(":");
          const idx = parseInt(idxStr, 10);
          const r = state.fsmRows[idx];
          if (!r) return;
          if (mode === "other") {
            r.when = "OTHERWISE";
          } else {
            const ast = parseFsmWhen(r.when);
            if (ast.kind === "otherwise") {
              r.when = `${getStatePrimaryCol(stateName)} >= 0`;
            }
          }
          state.fsmSelectedRuleIdx = idx;
          renderFsmFlow();
        });
      });

      panel.querySelectorAll("[data-to-struct]").forEach((btn) => {
        btn.addEventListener("click", () => {
          const idx = parseInt(btn.dataset.toStruct, 10);
          if (!state.fsmRows[idx]) return;
          state.fsmRows[idx].when = `${getStatePrimaryCol(stateName)} >= 0`;
          state.fsmSelectedRuleIdx = idx;
          renderFsmFlow();
        });
      });

      panel.querySelectorAll("[data-clause-col]").forEach((selEl) => {
        selEl.addEventListener("change", () => {
          const [idxStr, ciStr] = selEl.dataset.clauseCol.split(":");
          const idx = parseInt(idxStr, 10);
          const ci = parseInt(ciStr, 10);
          const ast = parseFsmWhen(state.fsmRows[idx]?.when);
          if (ast.kind !== "clauses" || !ast.clauses[ci]) return;
          ast.clauses[ci].col = selEl.value;
          state.fsmRows[idx].when = serializeFsmWhen(ast);
          state.fsmSelectedRuleIdx = idx;
          renderFsmFlow();
        });
      });

      panel.querySelectorAll("[data-clause-op]").forEach((selEl) => {
        selEl.addEventListener("change", () => {
          const [idxStr, ciStr] = selEl.dataset.clauseOp.split(":");
          const idx = parseInt(idxStr, 10);
          const ci = parseInt(ciStr, 10);
          const ast = parseFsmWhen(state.fsmRows[idx]?.when);
          if (ast.kind !== "clauses" || !ast.clauses[ci]) return;
          ast.clauses[ci].op = selEl.value;
          if (selEl.value === "IS NULL" || selEl.value === "IS NOT NULL") {
            ast.clauses[ci].val = "";
          } else if (!ast.clauses[ci].val) {
            ast.clauses[ci].val = "0";
          }
          state.fsmRows[idx].when = serializeFsmWhen(ast);
          state.fsmSelectedRuleIdx = idx;
          renderFsmFlow();
        });
      });

      panel.querySelectorAll("[data-clause-val]").forEach((inp) => {
        inp.addEventListener("focus", () => {
          const [idxStr] = inp.dataset.clauseVal.split(":");
          state.fsmSelectedRuleIdx = parseInt(idxStr, 10);
          renderFsmCanvas();
          panel.querySelectorAll(".fsm-rule-card").forEach((c) => {
            c.classList.toggle("active", parseInt(c.dataset.cardRidx, 10) === state.fsmSelectedRuleIdx);
          });
        });
        inp.addEventListener("input", () => {
          const [idxStr, ciStr] = inp.dataset.clauseVal.split(":");
          const idx = parseInt(idxStr, 10);
          const ci = parseInt(ciStr, 10);
          const ast = parseFsmWhen(state.fsmRows[idx]?.when);
          if (ast.kind !== "clauses" || !ast.clauses[ci]) return;
          ast.clauses[ci].val = inp.value;
          state.fsmRows[idx].when = serializeFsmWhen(ast);
          renderFsmCanvas();
        });
      });

      panel.querySelectorAll("[data-clause-join]").forEach((selEl) => {
        selEl.addEventListener("change", () => {
          const [idxStr, jiStr] = selEl.dataset.clauseJoin.split(":");
          const idx = parseInt(idxStr, 10);
          const ji = parseInt(jiStr, 10);
          const ast = parseFsmWhen(state.fsmRows[idx]?.when);
          if (ast.kind !== "clauses") return;
          ast.joins[ji] = selEl.value;
          state.fsmRows[idx].when = serializeFsmWhen(ast);
          state.fsmSelectedRuleIdx = idx;
          renderFsmFlow();
        });
      });

      panel.querySelectorAll("[data-clause-add]").forEach((btn) => {
        btn.addEventListener("click", () => {
          const [idxStr, joiner] = btn.dataset.clauseAdd.split(":");
          const idx = parseInt(idxStr, 10);
          const ast = parseFsmWhen(state.fsmRows[idx]?.when);
          if (ast.kind !== "clauses") return;
          ast.joins.push(joiner);
          ast.clauses.push({ col: "$score", op: ">=", val: "0" });
          state.fsmRows[idx].when = serializeFsmWhen(ast);
          state.fsmSelectedRuleIdx = idx;
          renderFsmFlow();
        });
      });

      panel.querySelectorAll("[data-clause-del]").forEach((btn) => {
        btn.addEventListener("click", () => {
          const [idxStr, ciStr] = btn.dataset.clauseDel.split(":");
          const idx = parseInt(idxStr, 10);
          const ci = parseInt(ciStr, 10);
          const ast = parseFsmWhen(state.fsmRows[idx]?.when);
          if (ast.kind !== "clauses" || ast.clauses.length <= 1) return;
          ast.clauses.splice(ci, 1);
          if (ci === 0) ast.joins.shift();
          else ast.joins.splice(ci - 1, 1);
          state.fsmRows[idx].when = serializeFsmWhen(ast);
          state.fsmSelectedRuleIdx = idx;
          renderFsmFlow();
        });
      });

      panel.querySelectorAll("[data-card-ridx]").forEach((card) => {
        card.addEventListener("click", (e) => {
          if (e.target.closest("button") || e.target.closest("input") || e.target.closest("select")) return;
          state.fsmSelectedRuleIdx = parseInt(card.dataset.cardRidx, 10);
          renderFsmCanvas();
          panel.querySelectorAll(".fsm-rule-card").forEach((c) => {
            c.classList.toggle("active", parseInt(c.dataset.cardRidx, 10) === state.fsmSelectedRuleIdx);
          });
        });
      });

      panel.querySelectorAll("[data-live-field]").forEach((inp) => {
        inp.addEventListener("focus", () => {
          state.fsmSelectedRuleIdx = parseInt(inp.dataset.ridx, 10);
          renderFsmCanvas();
          panel.querySelectorAll(".fsm-rule-card").forEach((c) => {
            c.classList.toggle("active", parseInt(c.dataset.cardRidx, 10) === state.fsmSelectedRuleIdx);
          });
        });
        inp.addEventListener("input", () => {
          const idx = parseInt(inp.dataset.ridx, 10);
          if (state.fsmRows[idx]) {
            state.fsmRows[idx][inp.dataset.liveField] = inp.value;
            renderFsmCanvas();
          }
        });
      });

      panel.querySelectorAll("[data-change-field]").forEach((selEl) => {
        selEl.addEventListener("change", () => {
          const idx = parseInt(selEl.dataset.ridx, 10);
          if (state.fsmRows[idx]) {
            state.fsmRows[idx][selEl.dataset.changeField] = selEl.value;
            state.fsmSelectedRuleIdx = idx;
            renderFsmFlow();
          }
        });
      });

      panel.querySelectorAll("[data-move]").forEach((btn) => {
        btn.addEventListener("click", () => {
          moveFsmRule(parseInt(btn.dataset.ridx, 10), parseInt(btn.dataset.move, 10));
        });
      });

      panel.querySelectorAll("[data-del-ridx]").forEach((btn) => {
        btn.addEventListener("click", () => {
          const idx = parseInt(btn.dataset.delRidx, 10);
          state.fsmRows.splice(idx, 1);
          state.fsmSelectedRuleIdx = null;
          renderFsmFlow();
        });
      });

      panel.querySelectorAll("[data-in-idx]").forEach((el) => {
        el.addEventListener("click", () => {
          const idx = parseInt(el.dataset.inIdx, 10);
          const r = state.fsmRows[idx];
          if (!r) return;
          state.fsmSelectedNode = { kind: "state", name: r.state };
          state.fsmSelectedRuleIdx = idx;
          renderFsmFlow();
        });
      });
    }

    if (state.fsmFocusNameInput) {
      state.fsmFocusNameInput = false;
      const nameInp = $("fsmPanelNameInput");
      if (nameInp) {
        nameInp.focus();
        nameInp.select();
      }
    }
  }

  function formatFsmDelta(raw) {
    const s = String(raw ?? "").trim();
    const num = Number(s);
    if (!s || Number.isNaN(num) || num === 0) return "0";
    return num > 0 ? `+${num}` : `${num}`;
  }

  function renderFsmTable() {
    const locked = state.fsmTableLocked;
    const { init, intermediates, pools, poolSet } = getFsmStates();
    const banner = $("fsmTableBanner");
    const hint = $("fsmTableLockHint");
    const lockBtn = $("fsmTableLockBtn");
    const tableEl = $("fsmTableEl");
    const delCol = $("fsmTableDelCol");
    const tbody = $("fsmTableBody");

    banner.classList.toggle("unlocked", !locked);
    tableEl.classList.toggle("locked", locked);
    delCol.classList.toggle("hidden", locked);
    lockBtn.textContent = locked ? tx`🔓 Unlock` : tx`🔒 Lock`;
    hint.innerHTML = locked
      ? tx`🔒 Read only, so that nothing changes by accident. Click a row to go to that connection in <strong>Flow View</strong> and edit it there. To change many, press “Unlock” on the right or edit the <code>.pipe.md</code> file.`
      : tx`🔓 Unlocked. <code>state</code> and <code>target</code> can only be names in Flow View, so that a slip does not make a new pool.`;

    if (locked) {
      tbody.innerHTML = state.fsmRows
        .map((r, i) => {
          const isPool = poolSet.has(r.target);
          const pillCls = isPool ? `pool-${classifyPoolKind(r.target)}` : "state-ref";
          const selCls = i === state.fsmSelectedRuleIdx ? "selected-row" : "";
          return `
            <tr class="${selCls}" data-jump-idx="${i}">
              <td><code>${esc(r.state)}</code></td>
              <td><code>${esc(r.when)}</code></td>
              <td><span class="fsm-ro-pill ${pillCls}">${esc(r.target)}</span></td>
              <td style="text-align:right">${esc(formatFsmDelta(r.score_delta))}</td>
            </tr>`;
        })
        .join("");
      tbody.querySelectorAll("[data-jump-idx]").forEach((tr) => {
        tr.addEventListener("click", () => {
          const idx = parseInt(tr.dataset.jumpIdx, 10);
          const r = state.fsmRows[idx];
          state.fsmSelectedRuleIdx = idx;
          if (r) state.fsmSelectedNode = { kind: "state", name: r.state };
          setFsmView("flow");
        });
      });
      return;
    }

    tbody.innerHTML = state.fsmRows
      .map(
        (r, i) => `
      <tr>
        <td><select data-fr="${i}" data-ff="state">${buildStateOptionsHtml(r.state, init, intermediates)}</select></td>
        <td><input data-fr="${i}" data-ff="when" value="${esc(r.when)}" /></td>
        <td><select data-fr="${i}" data-ff="target">${buildTargetOptionsHtml(r.target, pools, intermediates)}</select></td>
        <td><input data-fr="${i}" data-ff="score_delta" value="${esc(r.score_delta)}" style="text-align:right" /></td>
        <td><button class="btn-icon" data-fdel="${i}" title="${tx`Delete rule`}">×</button></td>
      </tr>`
      )
      .join("");
    tbody.querySelectorAll("input, select").forEach((el) => {
      const evt = el.tagName === "SELECT" ? "change" : "input";
      el.addEventListener(evt, () => {
        state.fsmRows[parseInt(el.dataset.fr, 10)][el.dataset.ff] = el.value;
      });
    });
    tbody.querySelectorAll("[data-fdel]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.fsmRows.splice(parseInt(btn.dataset.fdel, 10), 1);
        renderFsmTable();
      });
    });
  }

  function bindFsmModal() {
    $("fsmTabFlow").addEventListener("click", () => setFsmView("flow"));
    $("fsmTabTable").addEventListener("click", () => setFsmView("table"));
    $("fsmCloseBtn").addEventListener("click", () => {
      state.fsmFocusNameInput = false;
      state.fsmWiring = null;
      clearFsmWirePreview();
      $("fsmModal").classList.add("hidden");
    });
    $("fsmTableLockBtn").addEventListener("click", () => {
      state.fsmTableLocked = !state.fsmTableLocked;
      syncFsmToolbar();
      renderFsmTable();
    });
    $("fsmZoomInBtn").addEventListener("click", () => {
      state.fsmZoom = Math.min(1.6, Math.round((state.fsmZoom + 0.1) * 100) / 100);
      applyFsmZoom();
    });
    $("fsmZoomOutBtn").addEventListener("click", () => {
      state.fsmZoom = Math.max(0.45, Math.round((state.fsmZoom - 0.1) * 100) / 100);
      applyFsmZoom();
    });
    $("fsmFitBtn").addEventListener("click", fitFsmCanvas);
    $("fsmFocusToggle").addEventListener("change", (e) => {
      state.fsmFocusMode = e.target.checked;
      renderFsmCanvas();
    });
    $("fsmCanvas").addEventListener("click", (e) => {
      if (
        e.target === $("fsmCanvas") ||
        e.target === $("fsmWorld") ||
        e.target === $("fsmNodesLayer") ||
        e.target === $("fsmSvg")
      ) {
        if (state.fsmSelectedNode !== null || state.fsmSelectedRuleIdx !== null) {
          state.fsmSelectedNode = null;
          state.fsmSelectedRuleIdx = null;
          renderFsmFlow();
        }
      }
    });
    $("fsmCanvas").addEventListener("mousemove", (e) => {
      if (!state.fsmWiring) return;
      const canvas = $("fsmCanvas");
      const rect = canvas.getBoundingClientRect();
      const curX = (e.clientX - rect.left + canvas.scrollLeft) / state.fsmZoom;
      const curY = (e.clientY - rect.top + canvas.scrollTop) / state.fsmZoom;
      const { startX, startY } = state.fsmWiring;
      const dx = Math.max(40, Math.abs(curX - startX) * 0.45);
      let tmp = document.getElementById("fsmTempWire");
      if (!tmp) {
        tmp = document.createElementNS("http://www.w3.org/2000/svg", "path");
        tmp.setAttribute("id", "fsmTempWire");
        tmp.setAttribute("class", "fsm-temp-wire");
        tmp.setAttribute("marker-end", "url(#fsm-arrow-wire)");
        $("fsmSvg").appendChild(tmp);
      }
      tmp.setAttribute("d", `M ${startX} ${startY} C ${startX + dx} ${startY}, ${curX - dx} ${curY}, ${curX} ${curY}`);
    });
    $("fsmAddStateBtn").addEventListener("click", () => {
      const { stateSet, poolSet } = getFsmStates();
      let n = state.fsmExtraStates.length + 1;
      let name = `STATE_${n}`;
      while (stateSet.has(name) || poolSet.has(name)) {
        n += 1;
        name = `STATE_${n}`;
      }
      state.fsmExtraStates.push(name);
      state.fsmSelectedNode = { kind: "state", name };
      state.fsmFocusNameInput = true;
      state.fsmSelectedRuleIdx = null;
      setFsmView("flow");
      toast(tx`Added the state ${name}. Give it a name on the right`);
    });
    $("fsmAddPoolBtn").addEventListener("click", () => {
      const { stateSet, poolSet } = getFsmStates();
      let n = state.fsmPools.length + 1;
      let name = `POOL_CUSTOM_${n}`;
      while (stateSet.has(name) || poolSet.has(name)) {
        n += 1;
        name = `POOL_CUSTOM_${n}`;
      }
      state.fsmPools.push(name);
      state.fsmSelectedNode = { kind: "pool", name };
      state.fsmFocusNameInput = true;
      state.fsmSelectedRuleIdx = null;
      setFsmView("flow");
      toast(tx`Added the pool ${name}. Give it a name on the right`);
    });
    window.addEventListener("mouseup", () => {
      if (state.fsmWiring) {
        state.fsmWiring = null;
        clearFsmWirePreview();
      }
    });
    $("fsmAddRuleBtn").addEventListener("click", () => {
      const { init, pools, intermediates } = getFsmStates();
      if (state.fsmView === "flow" && state.fsmSelectedNode?.kind === "state") {
        insertFsmRuleForState(state.fsmSelectedNode.name);
      } else if (state.fsmView === "flow" && state.fsmSelectedNode?.kind === "pool") {
        insertFsmRuleForState(init, state.fsmSelectedNode.name);
        state.fsmSelectedNode = { kind: "state", name: init };
      } else {
        const defaultTarget = pools[0] || intermediates[0] || init;
        insertFsmRuleForState(init, defaultTarget);
      }
      setFsmView(state.fsmView);
    });
    $("fsmSaveBtn").addEventListener("click", async () => {
      if (!state.fsmNodeId) return;
      const { stateSet, poolSet } = getFsmStates();
      const { cols, allValid } = getFsmColumns();
      for (let i = 0; i < state.fsmRows.length; i++) {
        const r = state.fsmRows[i];
        if (!stateSet.has(r.state)) {
          toast(tx`Rule ${i + 1}: the state “${r.state}” is not valid`, true);
          return;
        }
        if (!stateSet.has(r.target) && !poolSet.has(r.target)) {
          toast(tx`Rule ${i + 1}: “${r.target}” is neither a state nor a pool`, true);
          return;
        }
        if (cols.length > 0) {
          const ast = parseFsmWhen(r.when);
          if (ast.kind === "clauses") {
            for (const c of ast.clauses) {
              if (!allValid.has(c.col)) {
                toast(tx`Rule ${i + 1}: unknown column “${c.col}”. Choose one from the earlier step`, true);
                return;
              }
            }
          }
        }
      }
      try {
        const g = await api("/api/pipeline/patch-fsm", {
          method: "POST",
          body: JSON.stringify({
            file: state.currentFile,
            node_id: state.fsmNodeId,
            pools: state.fsmPools,
            rows: state.fsmRows.map((r) => [
              r.state,
              r.when,
              r.target,
              String(r.score_delta || "0"),
            ]),
          }),
        });
        applyGraph(g, true);
        $("fsmModal").classList.add("hidden");
        toast(tx`Saved the rules and pools of ${state.fsmNodeId}`);
      } catch (e) {
        toast(e.message, true);
      }
    });
  }

  // Add Stage Modal
  // Every output that a new step may read, as `node` or `node.output`.
  function rowSources(to) {
    return (state.graph?.nodes || []).filter((s) => mayConnect(s, { stage_type: to })).flatMap((s) => {
      const ports = outputPorts(s);
      return (ports.length ? ports : [""]).map((p) => [s.id, p]);
    });
  }

  // Without a place, the step goes to the right of the one it reads, or below the last source.
  function openAddStageModal(stageType, x, y) {
    state.pendingAdd = { stageType, x, y };
    const T = window.TEXT.addStep, from = isEntry({ stage_type: stageType }) ? [] : rowSources(stageType);
    $("addStageTitle").textContent = T.title(window.ICONS.NODES.find((n) => n[0] === stageType)?.[2] || stageType);
    $("addStageIdLabel").textContent = T.name;
    $("addStageFromLabel").textContent = T.from;
    $("addStageConfirmBtn").textContent = T.add;
    $("addStageFromBox").hidden = !from.length;
    $("addStageFrom").innerHTML = `<option value="">${esc(T.later)}</option>` + from.map(([id, p]) => `<option value="${esc(`${id}::${p}`)}">${esc(p ? `${id}.${p}` : id)}</option>`).join("");
    const last = from.find(([id]) => id === state.selectedNodeId);
    $("addStageFrom").value = last ? last.join("::") : "";
    // write_file_1, join_1: what it does, and a number that is free.
    const [group, thing] = stageType.split("."), does = { source: `read_${thing}`, sink: `write_${thing}`, exec: "run_sql" }[group] || thing || group;
    const taken = new Set((state.graph?.nodes || []).map((s) => s.id));
    let n = 1;
    while (taken.has(`${does}_${n}`)) n++;
    $("addStageId").value = `${does}_${n}`;
    $("addStageFileBox").hidden = stageType !== "source.file";
    $("addStageFileLabel").textContent = T.file;
    $("addStageFile").value = "";
    $("addStageModal").classList.remove("hidden");
    $("addStageId").select();
  }

  // What to check in a pipeline that was just drafted from a file.
  function tellRemarks(file) {
    let kept = null;
    try { kept = JSON.parse(sessionStorage.getItem("clearpipe.remarks")); } catch { /* nothing kept */ }
    if (kept?.id !== file) return;
    try { sessionStorage.removeItem("clearpipe.remarks"); } catch { /* nothing kept */ }
    toast(window.TEXT.make.lookAt(kept.list.join("\n")));
  }

  const fileColumns = (uri) => api("/api/file/columns", { method: "POST", body: JSON.stringify({ uri }) });

  /** The name of a file as the name of a step: Orders 2026-11.csv is orders_2026_11. */
  function stepName(file) {
    const plain = file.replace(/\.gz$/i, "").replace(/\.[^.]*$/, "").toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "");
    const name = /^[a-z]/.test(plain) ? plain : `file_${plain}`.replace(/_$/, ""), taken = new Set(state.graph.nodes.map((n) => n.id));
    let id = name;
    for (let i = 2; taken.has(id); i++) id = `${name}_${i}`;
    return id;
  }

  /** A step that reads this file, with its columns filled in, and its first rows. */
  async function addFile(file, x, y, id = stepName(file.name)) {
    const T = window.TEXT.addStep;
    try {
      setStatus(tx`Reading ${file.name}…`, "busy");
      const uri = await window.sendFile(file);
      if (!uri) return setStatus(tx`Saved`, "ok");
      // A new version of a file that a step here reads already.
      const reads = state.graph.nodes.find((n) => n.stage_type === "source.file" && n.config?.uri === uri);
      if (reads) {
        selectNode(reads.id);
        toast(T.replaced(uri, reads.id));
        return peekStage(reads.id);
      }
      const found = await fileColumns(uri);
      if (x === undefined) ({ x, y } = freePlace("", true));
      await api("/api/pipeline/add-node", { method: "POST", body: JSON.stringify({ file: state.currentFile, stage_type: "source.file", id, x, y }) });
      const g = await api("/api/pipeline/patch-settings", { method: "POST", body: JSON.stringify({ file: state.currentFile, node_id: id, settings: { uri, ...found.settings } }) });
      applyGraph(g, true);
      state.selectedNodeId = id;
      applyMainFocusClasses();
      renderInspector();
      toast([T.added(id, Object.keys(found.settings.schema || {}).length), ...found.remarks].join("\n"));
      if (found.settings.schema || /\.parquet$/i.test(uri)) peekStage(id);
      else setStatus(tx`Saved`, "ok");
    } catch (e) {
      setStatus(tx`Error`, "err");
      toast(e.message, true);
    }
  }

  async function fillColumns(id, uri, had) {
    const T = window.TEXT.addStep;
    if (!uri || /[*?$]/.test(uri)) return toast(T.onlyLocal, true);
    if (had && !confirm(T.fillAgain)) return;
    try {
      const found = await fileColumns(uri);
      if (!found.settings.schema) return toast(T.noColumns);
      await saveSettings(id, found.settings);
      if (found.remarks.length) toast(found.remarks.join("\n"));
    } catch (e) {
      toast(e.message, true);
    }
  }

  function freePlace(from, entry) {
    const all = state.graph.nodes, at = all.find((n) => n.id === from), entries = all.filter(isEntry);
    const first = entry && entries.length;
    const p = at ? { x: at.x + 260, y: at.y } : first ? { x: entries[0].x, y: Math.max(...entries.map((n) => n.y)) + 130 }
      : { x: all.length ? Math.max(...all.map((n) => n.x)) + 260 : 60, y: 60 };
    while (all.some((n) => Math.abs(n.x - p.x) < 220 && Math.abs(n.y - p.y) < 110)) p.y += 130;
    return { x: Math.round(p.x), y: Math.round(p.y) };
  }

  function bindAddStageModal() {
    $("addStageId").addEventListener("keydown", (e) => { if (e.key === "Enter") $("addStageConfirmBtn").click(); });
    $("addStageCancelBtn").addEventListener("click", () => $("addStageModal").classList.add("hidden"));
    $("addStageFile").addEventListener("change", (e) => {
      if (e.target.files[0]) $("addStageId").value = stepName(e.target.files[0].name);
    });
    $("addStageConfirmBtn").addEventListener("click", async () => {
      const given = !$("addStageFileBox").hidden && $("addStageFile").files[0];
      if (given && state.pendingAdd) {
        $("addStageModal").classList.add("hidden");
        return addFile(given, state.pendingAdd.x, state.pendingAdd.y, $("addStageId").value.trim() || undefined);
      }
      const id = $("addStageId").value.trim(), from = $("addStageFromBox").hidden ? "" : $("addStageFrom").value;
      if (!id || !state.pendingAdd) return;
      if (state.pendingAdd.x === undefined) Object.assign(state.pendingAdd, freePlace(from.split("::")[0], isEntry({ stage_type: state.pendingAdd.stageType })));
      try {
        // One change, unless the connection needs a setting that the new step does not have yet.
        const later = state.pendingAdd.stageType === "subflow", [source, given] = from.split("::");
        const port = state.graph.nodes.find((s) => s.id === source)?.stage_type === "sink.db" && state.pendingAdd.stageType !== "exec.db" ? "reject" : given;
        const g = await api("/api/pipeline/add-node", {
          method: "POST",
          body: JSON.stringify({
            file: state.currentFile,
            stage_type: state.pendingAdd.stageType,
            id,
            from: later || !from ? "" : port ? `${source}.${port}` : source,
            x: state.pendingAdd.x,
            y: state.pendingAdd.y,
          }),
        });
        $("addStageModal").classList.add("hidden");
        applyGraph(g, true);
        state.selectedNodeId = id;
        applyMainFocusClasses();
        renderInspector();
        if (from && later) await connectEdge(...from.split("::"), id);
        else toast(from ? tx`Added ${id}, which reads ${port ? `${source}.${port}` : source}` : tx`Added ${id} (${state.pendingAdd.stageType})`);
        // Whoever works with the keyboard goes on from the new card.
        if (document.activeElement === document.body || $("addStageModal").contains(document.activeElement)) document.querySelector(".node-card.selected")?.focus({ preventScroll: true });
        const seen = $("canvasViewport").getBoundingClientRect(), at = [...document.querySelectorAll(".node-card.selected")][0]?.getBoundingClientRect();
        if (!at || at.right > seen.right || at.left < seen.left || at.bottom > seen.bottom || at.top < seen.top) fitCanvas();
      } catch (e) {
        toast(e.message, true);
      }
    });
  }

  // Execution Actions
  function getRuntimeParams() {
    const bizDate = state.graph?.params?.some((p) => p.name === "biz_date") ? $("bizDateInput").value.trim() : "";
    return { ...(bizDate ? { biz_date: bizDate } : {}), ...givenParams() };
  }

  // What was filled in for this pipeline, as long as it still has the parameter.
  function givenParams() {
    const names = (state.graph?.params || []).map((p) => p.name);
    return Object.fromEntries(Object.entries(state.runParams[state.currentFile] || {}).filter(([k]) => names.includes(k)));
  }

  // Ask for parameters, then do `go`. The date is already in the toolbar, so a pipeline that has no
  // others goes at once; so does a preview (`always` false) that misses nothing.
  function withParams(action, always, go) {
    const params = state.graph?.params || [];
    const known = getRuntimeParams();
    const others = params.some((p) => p.name !== "biz_date");
    const missing = params.some((p) => p.required && p.default == null && !p.from && !known[p.name]);
    if (!missing && !(always && others)) return go();
    $("paramsFields").innerHTML = params
      .map((p) => {
        const must = p.required && p.default == null && !p.from;
        // Its default is only for the first run, so it is not filled in.
        const usual = p.from ? tx`from ${p.from} of an earlier day` : p.default ?? "";
        const type = p.param_type === "date" ? "date, e.g. 2026-12-23" : p.param_type;
        return `<label class="form-field">
          <span>${esc(p.name)} <small>${esc(type)}</small>${must ? ` <em class="must">${tx`required</em>`}` : ""}</span>
          <input type="text" autocomplete="off" spellcheck="false" ${must ? "required" : ""}
            value="${esc(known[p.name] ?? (p.from ? "" : usual))}" placeholder="${esc(usual)}" />
          <small data-day="${esc(p.name)}"></small>
        </label>`;
      })
      .join("");
    const form = $("paramsForm");
    const inputs = [...form.querySelectorAll("input")];
    form.querySelector("[type=submit]").textContent = action;
    // Which day last_month_end_business and so on stand for, with the business date as it is now.
    let turn = 0;
    const days = async () => {
      const now = ++turn, file = state.currentFile;
      const typed = Object.fromEntries(params.map((p, i) => [p.name, inputs[i].value.trim()]));
      const { dates } = await api("/api/pipeline/dates", { method: "POST", body: JSON.stringify({ file, env: $("envInput").value.trim() || "dev", params: typed }) }).catch(() => ({ dates: {} }));
      if (now !== turn) return;
      form.querySelectorAll("[data-day]").forEach((s) => { const d = dates[s.dataset.day]; s.textContent = d ? (d.day ? `= ${d.day}` : d.problem) : ""; });
    };
    form.oninput = () => { clearTimeout(form.wait); form.wait = setTimeout(days, 250); };
    days();
    form.onsubmit = (e) => {
      e.preventDefault();
      const given = {};
      for (const [i, p] of params.entries()) {
        const v = inputs[i].value.trim();
        if (p.name === "biz_date") $("bizDateInput").value = v;
        // An unchanged default is left to the pipeline, which may work it out at the time.
        else if (v && (p.from || v !== p.default)) given[p.name] = v;
      }
      state.runParams[state.currentFile] = given;
      $("paramsModal").classList.add("hidden");
      go();
    };
    $("paramsModal").classList.remove("hidden");
    (inputs.find((i) => i.required && !i.value) || inputs[0]).focus();
  }

  function bindParamsModal() {
    const close = () => $("paramsModal").classList.add("hidden");
    $("paramsCancelBtn").addEventListener("click", close);
    $("paramsForm").addEventListener("keydown", (e) => e.key === "Escape" && close());
  }

  function bindTests() {
    tests = window.testPanel($("dtab-tests"), {
      api, run: runTests,
      file: () => state.currentFile,
      params: () => state.graph?.params || [],
      given: getRuntimeParams,
      env: () => $("envInput").value.trim() || "dev",
      selected: () => state.selectedNodeId,
      wide: (on) => { if ($("drawer").classList.contains("maximized") !== on) $("drawerMaxBtn").click(); },
      // Columns only, when the data cannot be read.
      inputs(target) {
        const all = state.graph?.nodes || [];
        if (!target) return all.filter(isEntry).map((n) => [n.id, []]);
        const known = Object.entries(all.find((n) => n.id === target)?.input_columns || {});
        return known.map(([name, columns]) => [name === "input" ? "main" : name, columns]);
      },
      async changed() { applyGraph(await api(`/api/pipeline?file=${encodeURIComponent(state.currentFile)}`), true); },
    });
  }

  async function runTests() {
    if (!state.currentFile) return;
    setStatus("Testing...", "busy");
    openDrawerTab("tests");
    try {
      const res = await tests.run();
      setStatus(res.failed === 0 ? tx`Tests passed` : tx`Tests failed`, res.failed === 0 ? "ok" : "err");
    } catch (e) {
      setStatus(tx`Tests could not run`, "err");
      toast(e.message, true);
    }
  }

  async function runPipeline() {
    if (!state.currentFile) return;
    setStatus("Running...", "busy");
    openDrawerTab("run");
    try {
      const res = await api("/api/pipeline/run", {
        method: "POST",
        body: JSON.stringify({
          file: state.currentFile,
          env: $("envInput").value.trim() || "dev",
          params: getRuntimeParams(),
        }),
      });
      const sinkRows = res.sinks
        .map((s) => {
          if (s.method) {
            return `<tr><td><strong>${esc(s.stage_id)}</strong></td><td>${s.rows}</td><td>${esc(s.uri)}</td><td>${tx`Loaded with: ${esc(s.method)}`}</td></tr>`;
          }
          const dlUrl = `/api/output/download?path=${encodeURIComponent(s.uri)}`;
          return `<tr>
            <td><strong>${esc(s.stage_id)}</strong></td>
            <td>${s.rows}</td>
            <td style="word-break:break-all" title="${esc(s.abs_path || "")}">${esc(s.uri)}</td>
            <td class="sink-actions">
              ${/\.(csv|csv\.gz|parquet)$/i.test(s.uri) ? `<button class="btn btn-secondary btn-sm" data-preview-path="${esc(s.uri)}">${tx`View file`}</button>` : ""}
              <a class="btn btn-ghost btn-sm" href="${dlUrl}" download>${tx`Download`}</a>
            </td>
          </tr>`;
        })
        .join("");
      const warnRows = (res.warnings || [])
        .map((w) => `<div class="diag-item"><span class="badge badge-warn">${tx`Warning`}</span><span>${esc(w)}</span></div>`)
        .join("");
      const cntRows = res.contracts
        .map((c) => `<tr><td><span class="badge ${c.passed ? "badge-ok" : "badge-err"}">${c.passed ? tx`Passed` : tx`Failed`}</span></td><td>${esc(c.id)}</td><td>${esc(c.message)}</td></tr>`)
        .join("");
      $("dtab-run").innerHTML = `
        <div style="margin-bottom:8px;font-weight:700;color:#6ee7b7">${tx`Run succeeded · ${esc(res.run_id)}${res.audit_bundle_path ? ` · <span class="pill">${esc(res.audit_bundle_path)}</span>` : ""}`}</div>
        ${warnRows}
        <table class="data-table"><thead><tr><th>${tx`Output`}</th><th>${tx`Rows`}</th><th>${tx`File`}</th><th>${tx`Actions`}</th></tr></thead><tbody>${sinkRows}</tbody></table>
        ${cntRows ? `<table class="data-table"><thead><tr><th>${tx`Check`}</th><th>ID</th><th>${tx`Result`}</th></tr></thead><tbody>${cntRows}</tbody></table>` : ""}
      `;
      $("dtab-run").querySelectorAll("[data-preview-path]").forEach((btn) => {
        btn.addEventListener("click", () => previewOutputFile(btn.dataset.previewPath));
      });
      setStatus(tx`Run succeeded`, "ok");
      toast(tx`The run has finished`);
    } catch (e) {
      $("dtab-run").innerHTML = `<div class="diag-item"><span class="badge badge-err">${tx`Failed`}</span><span>${esc(e.message)}</span></div>`;
      setStatus(tx`Run failed`, "err");
      toast(e.message, true);
    }
  }

  async function previewOutputFile(path) {
    setStatus(tx`Loading…`, "busy");
    openDrawerTab("peek");
    try {
      const res = await api("/api/output/preview", {
        method: "POST",
        body: JSON.stringify({ path, limit: 50 }),
      });
      const ths = res.columns.map((c) => `<th>${esc(c)}</th>`).join("");
      const trs = res.rows
        .map((r) => `<tr>${r.map((cell) => `<td>${esc(cell)}</td>`).join("")}</tr>`)
        .join("");
      $("dtab-peek").innerHTML = `
        <div style="display:flex;align-items:center;gap:8px;margin-bottom:6px;flex-wrap:wrap">
          ${tx`<strong>Output <code>${esc(res.path)}</code></strong>`}
          <span class="muted">${tx`(${res.rows.length} / ${res.total_rows} rows)`}</span>
          <a class="btn btn-ghost btn-sm" href="/api/output/download?path=${encodeURIComponent(res.path)}" download>${tx`Download`}</a>
          <button type="button" class="btn btn-ghost btn-sm" data-all>${window.TEXT.allData.open}</button>
        </div>
        <table class="data-table"><thead><tr>${ths}</tr></thead><tbody>${trs}</tbody></table>
      `;
      $("dtab-peek").querySelector("[data-all]").addEventListener("click", () => window.allData.open({ from: { kind: "output", path }, name: "output", env: $("envInput").value.trim() || "dev" }));
      setStatus(tx`Output loaded`, "ok");
    } catch (e) {
      setStatus(tx`Cannot preview`, "err");
      $("dtab-peek").innerHTML = `<div class="diag-item"><span class="badge badge-err">${tx`Error`}</span><span>${esc(e.message)}</span></div>`;
    }
  }

  /** What is in the rows of a source; checks that somebody adds there become a step below it, or
      rules of the dataset or table that every pipeline follows. */
  function overviewOf(n) {
    const O = window.TEXT.overview, target = n.outputs?.[0]?.port ? `${n.id}.${n.outputs[0].port}` : n.id, file = state.currentFile;
    const ask = (path, more) => api(path, { method: "POST", body: JSON.stringify({ file, target, ...more }) });
    withParams(O.open, false, () => window.dataOverview.open(target, () => ask("/api/pipeline/overview", { env: $("envInput").value.trim() || "dev", params: getRuntimeParams() }), !document.body.classList.contains("no-build") && (async (checks, everywhere) => {
      if (state.currentFile !== file) return;
      if (everywhere) {
        const g = await ask("/api/pipeline/add-checks", { checks, everywhere });
        await window.refreshObjects?.();
        applyGraph(g, true);
        return void toast(O.doneRules(g.nodes.find((x) => x.id === n.id)?.rules || ""));
      }
      const had = new Set(state.graph.nodes.map((x) => x.id)), g = await ask("/api/pipeline/add-checks", { checks });
      applyGraph(g, true);
      const id = g.nodes.find((x) => !had.has(x.id))?.id;
      if (!id) return;
      selectNode(id);
      toast(O.done(id));
    }), n.config?.dataset || n.config?.table));
  }

  /** Every row of a node, and a SELECT over it and the other nodes. */
  function allDataOf(target) {
    const names = state.graph.nodes.filter(canPeek).flatMap((n) => (["transform.map", "transform.route"].includes(n.stage_type) && n.outputs.length ? n.outputs.map((o) => `${n.id}.${o.port}`) : [n.id]));
    withParams(window.TEXT.allData.open, false, () => window.allData.open({
      from: { kind: "step", file: state.currentFile, target, params: getRuntimeParams() },
      name: target,
      env: $("envInput").value.trim() || "dev",
      tables: names,
    }));
  }

  function peekStage(target) {
    withParams(tx`Peek`, false, () => peekWithParams(target));
  }

  async function peekWithParams(target) {
    setStatus(tx`Reading ${target}…`, "busy");
    openDrawerTab("peek");
    try {
      const res = await api("/api/pipeline/peek", {
        method: "POST",
        body: JSON.stringify({
          file: state.currentFile,
          target,
          limit: 20,
          env: $("envInput").value.trim() || "dev",
          params: getRuntimeParams(),
        }),
      });
      const maskBadges = res.masked_columns.length
        ? res.masked_columns.map((c) => `<span class="pill pii">${tx`Masked: ${esc(c)}`}</span>`).join(" ")
        : `<span class="pill">${tx`No PII columns`}</span>`;
      const ths = res.columns.map((c) => `<th>${esc(c)}</th>`).join("");
      const trs = res.rows
        .map((r) => `<tr>${r.map((cell) => `<td>${esc(cell)}</td>`).join("")}</tr>`)
        .join("");
      $("dtab-peek").innerHTML = `
        <div style="display:flex;align-items:center;gap:8px;margin-bottom:6px;flex-wrap:wrap">
          ${tx`<strong>Peek <code>${esc(res.stage_id)}</code></strong>`}
          <span class="muted">${tx`(${res.rows.length} / ${res.total_rows} rows)`}</span>
          ${res.outputs.length ? `<span role="group" aria-label="${tx`Outputs`}">${res.outputs.map((o) => `<button type="button" class="seg-btn${o === res.stage_id ? " active" : ""}" aria-pressed="${o === res.stage_id}" data-peek="${esc(o)}">${esc(o.includes(".") ? o.slice(o.indexOf(".") + 1) : o)}</button>`).join("")}</span>` : ""}
          <button type="button" class="btn btn-ghost btn-sm" data-all>${window.TEXT.allData.open}</button>
          ${maskBadges}
        </div>
        <table class="data-table"><thead><tr>${ths}</tr></thead><tbody>${trs}</tbody></table>
      `;
      // With the values that were given just now.
      $("dtab-peek").querySelectorAll("[data-peek]").forEach((b) => b.addEventListener("click", () => peekWithParams(b.dataset.peek)));
      $("dtab-peek").querySelector("[data-all]").addEventListener("click", () => allDataOf(res.stage_id));
      setStatus(tx`Peek ready`, "ok");
    } catch (e) {
      setStatus(tx`Peek failed`, "err");
      $("dtab-peek").innerHTML = `<div class="diag-item"><span class="badge badge-err">${tx`Error`}</span><span>${esc(e.message)}</span></div>`;
    }
  }

  function renderLintDrawer() {
    const g = state.graph;
    if (!g) return;
    const badge = $("lintTabBadge");
    if (badge) {
      if (g.lint.length > 0) {
        const hasErr = g.lint.some((d) => d.severity === "ERROR");
        badge.textContent = String(g.lint.length);
        badge.className = `badge ${hasErr ? "badge-err" : "badge-warn"}`;
      } else {
        badge.textContent = "0";
        badge.className = "badge badge-warn hidden";
      }
    }
    const diags = g.lint
      .map((d) =>
        renderDiagCardHtml(d, {
          highlight:
            Boolean(state.highlightedLintStage) &&
            (state.highlightedLintStage === d.stage ||
              state.highlightedLintStage === parseDiagLocation(d.stage).nodeId),
        })
      )
      .join("");
    const piiEntries = Object.entries(g.pii_lineage)
      .filter(([, cols]) => cols.length > 0 && !cols[0].includes("undefined"))
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([k, cols]) => `<span class="pill pii">${esc(k)}: ${esc(cols.join(", "))}</span>`)
      .join("");
    const safeNodes = g.nodes.filter((n) => n.pii_role === "protected");
    const safePills = safeNodes
      .map((n) => `<span class="pill" style="border-color:rgba(16,185,129,0.5);color:#6ee7b7">${esc(n.id)}: ${esc(n.pii_protection || "protected")}</span>`)
      .join("");
    const lintBox = $("dtab-lint");
    lintBox.innerHTML = `
      <div style="margin-bottom:8px">${diags || `<div class="diag-item"><span class="badge badge-ok">OK</span><span>${tx`Lint: no problems`}</span></div>`}</div>
      <div class="muted" style="margin-bottom:6px">${tx`How PII is followed: a column marked <code>pii</code> (such as <code>cust_id</code>) marks every later step that uses it, until <code>mask_pii()</code>, <code>tokenize_pii()</code> or <code>pii_policy = "tokenize"</code> at the output makes it safe.`}</div>
      <div class="pill-row">${piiEntries || `<span class="pill">${tx`No unprotected PII columns`}</span>`}${safePills}</div>
    `;
    bindDiagCardEvents(lintBox);
  }

  // Node-Aware Markdown Preview + In-Place Inline Editing + Bidirectional Scroll Sync
  function parseMdBlocks(md) {
    const lines = String(md || "").split("\n");
    const blocks = [];
    let inFence = false;
    let fenceMark = "";
    let fenceInfo = "";
    let fenceStart = 0;
    let fenceBuf = [];
    let tableStart = 0;
    let tableBuf = [];

    const flushTable = () => {
      if (tableBuf.length === 0) return;
      blocks.push({
        kind: "table",
        startLine: tableStart,
        endLine: tableStart + tableBuf.length - 1,
        rows: tableBuf.slice(),
      });
      tableBuf = [];
    };

    for (let li = 0; li < lines.length; li++) {
      const raw = lines[li];
      if (!inFence && (raw.startsWith("~~~~") || raw.startsWith("```"))) {
        flushTable();
        inFence = true;
        fenceMark = raw.startsWith("~~~~") ? "~~~~" : "```";
        fenceInfo = raw.slice(fenceMark.length).trim();
        fenceStart = li;
        fenceBuf = [];
        continue;
      }
      if (inFence) {
        if (raw.startsWith(fenceMark)) {
          blocks.push({
            kind: "fence",
            info: fenceInfo,
            text: fenceBuf.join("\n"),
            startLine: fenceStart,
            endLine: li,
          });
          inFence = false;
          fenceInfo = "";
          fenceBuf = [];
        } else {
          fenceBuf.push(raw);
        }
        continue;
      }
      const trim = raw.trim();
      if (trim.startsWith("|") && trim.endsWith("|")) {
        if (tableBuf.length === 0) tableStart = li;
        tableBuf.push(trim);
        continue;
      }
      flushTable();
      if (!trim) continue;
      if (trim === "---") blocks.push({ kind: "hr", startLine: li, endLine: li });
      else if (trim.startsWith("#### ")) blocks.push({ kind: "h4", text: trim.slice(5), startLine: li, endLine: li });
      else if (trim.startsWith("### ")) blocks.push({ kind: "h3", text: trim.slice(4), startLine: li, endLine: li });
      else if (trim.startsWith("## ")) blocks.push({ kind: "h2", text: trim.slice(3), startLine: li, endLine: li });
      else if (trim.startsWith("# ")) blocks.push({ kind: "h1", text: trim.slice(2), startLine: li, endLine: li });
      else if (trim.startsWith("> ")) blocks.push({ kind: "quote", text: trim.slice(2), startLine: li, endLine: li });
      else if (trim.startsWith("- ")) blocks.push({ kind: "li", text: trim.slice(2), startLine: li, endLine: li });
      else blocks.push({ kind: "p", text: trim, startLine: li, endLine: li });
    }
    flushTable();
    return blocks;
  }

  function renderMdBlockHtml(b) {
    if (b.kind === "fence") return `<pre><code>${esc(b.text)}</code></pre>`;
    if (b.kind === "table") {
      const rows = b.rows.filter((l) => !/^\|\s*[-: ]+\|/.test(l));
      let t = `<table>`;
      rows.forEach((r, idx) => {
        const tag = idx === 0 ? "th" : "td";
        const cells = r.trim().slice(1, -1).split(/(?<!\\)\|/).map((c) => c.trim().replace(/\\\|/g, "|"));
        t += `<tr>` + cells.map((c) => `<${tag}>${inlineMd(c)}</${tag}>`).join("") + `</tr>`;
      });
      return t + `</table>`;
    }
    if (b.kind === "hr") return `<hr/>`;
    if (b.kind === "h1") return `<h1>${inlineMd(b.text)}</h1>`;
    if (b.kind === "h2") return `<h2>${inlineMd(b.text)}</h2>`;
    if (b.kind === "h3") return `<h3>${inlineMd(b.text)}</h3>`;
    if (b.kind === "h4") return `<h4>${inlineMd(b.text)}</h4>`;
    if (b.kind === "quote") return `<blockquote>${inlineMd(b.text)}</blockquote>`;
    if (b.kind === "li") return `<div style="margin-left:14px">• ${inlineMd(b.text)}</div>`;
    return `<p>${inlineMd(b.text)}</p>`;
  }

  function renderInlineEditorHtml(ed) {
    const lineCount = String(ed.draft || "").split("\n").length;
    const rows = ed.key === "__all__" ? Math.min(42, Math.max(18, lineCount + 2)) : Math.min(30, Math.max(8, lineCount + 2));
    return `
      <div class="preview-inline-editor">
        <div class="preview-inline-bar">
          <span class="preview-inline-label">${tx`✎ Editing: ${esc(ed.label)}`}</span>
          <div class="toolbar-group">
            <button type="button" class="btn btn-ghost btn-sm" id="previewInlineCancelBtn">${tx`Cancel (Esc)`}</button>
            <button type="button" class="btn btn-primary btn-sm" id="previewInlineSaveBtn">${tx`Save (⌘S)`}</button>
          </div>
        </div>
        ${ed.error ? `<div class="preview-inline-err">${esc(ed.error)}</div>` : ""}
        <textarea id="previewInlineTextarea" class="preview-inline-textarea" rows="${rows}" spellcheck="false" autocomplete="off" autocorrect="off" autocapitalize="off">${esc(ed.draft)}</textarea>
      </div>`;
  }

  function bindInlineEditorEvents(previewEl) {
    const ta = $("previewInlineTextarea");
    const cancelBtn = $("previewInlineCancelBtn");
    const saveBtn = $("previewInlineSaveBtn");
    if (ta) {
      ta.addEventListener("click", (e) => e.stopPropagation());
      ta.addEventListener("dblclick", (e) => e.stopPropagation());
      ta.addEventListener("input", () => {
        if (state.previewEdit) state.previewEdit.draft = ta.value;
      });
      ta.addEventListener("keydown", (e) => {
        if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
          e.preventDefault();
          savePreviewInlineEdit();
        } else if (e.key === "Escape") {
          e.preventDefault();
          cancelPreviewInlineEdit();
        } else if (e.key === "Tab") {
          e.preventDefault();
          const start = ta.selectionStart;
          const end = ta.selectionEnd;
          ta.value = ta.value.slice(0, start) + "  " + ta.value.slice(end);
          ta.selectionStart = ta.selectionEnd = start + 2;
          if (state.previewEdit) state.previewEdit.draft = ta.value;
        }
      });
      requestAnimationFrame(() => {
        ta.focus();
        const edBox = ta.closest(".preview-node-section, .preview-doc-section, .preview-inline-editor");
        if (edBox && state.rightTab === "preview") {
          const top =
            edBox.getBoundingClientRect().top -
            previewEl.getBoundingClientRect().top +
            previewEl.scrollTop -
            10;
          previewEl.scrollTo({ top: Math.max(0, top), behavior: "smooth" });
        }
      });
    }
    if (cancelBtn) {
      cancelBtn.addEventListener("click", (e) => {
        e.stopPropagation();
        cancelPreviewInlineEdit();
      });
    }
    if (saveBtn) {
      saveBtn.addEventListener("click", (e) => {
        e.stopPropagation();
        savePreviewInlineEdit();
      });
    }
  }

  function openPreviewSectionEdit(sec) {
    if (!sec || !state.graph) return;
    const rawLines = state.graph.raw_md.split("\n");
    const draft = sec.key === "__all__"
      ? state.graph.raw_md
      : rawLines.slice(sec.startLine, sec.endLine + 1).join("\n");
    state.previewEdit = {
      key: sec.key,
      label: sec.label,
      nodeId: sec.nodeId || null,
      startLine: sec.startLine,
      endLine: sec.endLine,
      draft,
      before: draft,
      was: state.graph.raw_md,
      error: null,
    };
    if (sec.nodeId) {
      state.selectedNodeId = sec.nodeId;
      applyMainFocusClasses();
      renderInspector();
    }
    setRightTab("preview", false);
    renderDocPreview(state.graph.raw_md);
  }

  function openPreviewNodeEdit(nodeId) {
    if (!state.graph) return;
    if (state.rightTab !== "preview") {
      setRightTab("preview", false);
    }
    renderDocPreview(state.graph.raw_md);
    const sec = state.previewSections.find((s) => s.kind === "node" && s.nodeId === nodeId);
    if (sec) {
      openPreviewSectionEdit(sec);
    } else {
      toast(tx`The part for ${nodeId} was not found. Use “Edit all”`, true);
    }
  }

  function cancelPreviewInlineEdit() {
    state.previewEdit = null;
    if (state.graph) renderDocPreview(state.graph.raw_md);
  }

  async function savePreviewInlineEdit() {
    const ed = state.previewEdit;
    if (!ed || !state.currentFile || !state.graph) return;
    let nextMd;
    if (ed.key === "__all__") {
      nextMd = ed.draft;
    } else {
      const lines = ed.was.split("\n");
      const replacement = ed.draft.replace(/\r\n/g, "\n").split("\n");
      lines.splice(ed.startLine, ed.endLine - ed.startLine + 1, ...replacement);
      nextMd = lines.join("\n");
    }

    setStatus("Saving...", "busy");
    try {
      const g = await api("/api/pipeline/save", {
        method: "POST",
        body: JSON.stringify({ file: state.currentFile, was: ed.was, raw_md: nextMd }),
      });
      if (g.parse_error) {
        state.graph = g;
        // It is saved with the mistake, so the next try starts from this text.
        state.previewEdit = { ...ed, was: g.raw_md, endLine: ed.startLine + ed.draft.replace(/\r\n/g, "\n").split("\n").length - 1, error: g.parse_error };
        const banner = $("parseBanner");
        if (banner) {
          banner.textContent = g.parse_error;
          banner.classList.remove("hidden");
        }
        renderDocPreview(g.raw_md);
        setStatus(tx`Mistake in the file`, "err");
        toast(tx`There is a mistake in the text. Your draft is kept`, true);
        return;
      }
      const focusNodeId = ed.nodeId;
      state.previewEdit = null;
      applyGraph(g, true);
      if (focusNodeId) {
        requestAnimationFrame(() => syncPreviewToNode(focusNodeId, true));
      }
      setStatus(tx`Saved`, "ok");
      toast(tx`Saved, and the canvas is up to date`);
    } catch (e) {
      state.previewEdit = { ...ed, error: e.message };
      renderDocPreview(state.graph.raw_md);
      setStatus(tx`Not saved`, "err");
      toast(e.message, true);
    }
  }

  function renderDocPreview(md) {
    const previewEl = $("docPreview");
    const editAllBtn = $("previewEditAllBtn");
    if (editAllBtn) {
      editAllBtn.textContent = state.previewEdit?.key === "__all__" ? tx`👁 Back to preview` : tx`✎ Edit all`;
    }

    if (state.previewEdit?.key === "__all__") {
      previewEl.innerHTML = renderInlineEditorHtml(state.previewEdit);
      bindInlineEditorEvents(previewEl);
      return;
    }

    const blocks = parseMdBlocks(md);
    const nodeRanges = [];
    let lastEnd = -1;

    for (let i = 0; i < blocks.length; i++) {
      const b = blocks[i];
      if (b.kind !== "fence") continue;
      if (!/^toml\s+(node|stage)\b/i.test(b.info)) continue;
      const m = b.text.match(/^\s*id\s*=\s*"([^"]+)"/m);
      if (!m) continue;
      const nodeId = m[1];

      // Walk backward to include contiguous callout(s) and one preceding ### heading.
      let start = i;
      let sawH3 = false;
      while (start - 1 > lastEnd) {
        const prev = blocks[start - 1];
        if (!sawH3 && prev.kind === "quote") {
          start -= 1;
        } else if (!sawH3 && prev.kind === "h3") {
          start -= 1;
          sawH3 = true;
          break;
        } else {
          break;
        }
      }

      // Walk forward to include anchored #### Mapping:/Transitions: subsections belonging to this node.
      let end = i;
      let j = i + 1;
      while (j < blocks.length) {
        const nxt = blocks[j];
        if (nxt.kind === "hr" || nxt.kind === "h1" || nxt.kind === "h2" || nxt.kind === "h3" || nxt.kind === "fence") {
          break;
        }
        if (nxt.kind === "h4") {
          const belongs =
            nxt.text.includes(`\`${nodeId}.\``) ||
            nxt.text.includes(`\`${nodeId}.`) ||
            nxt.text.includes(`\`${nodeId}\``);
          if (!belongs) break;
          end = j;
          j += 1;
          while (j < blocks.length && (blocks[j].kind === "table" || blocks[j].kind === "quote" || blocks[j].kind === "p")) {
            end = j;
            j += 1;
          }
          continue;
        }
        if (nxt.kind === "quote" || nxt.kind === "table") {
          end = j;
          j += 1;
          continue;
        }
        break;
      }

      nodeRanges.push({ nodeId, start, end });
      lastEnd = end;
      i = end;
    }

    // Build ordered list of node and non-node editable sections.
    const sections = [];
    const rangeByStart = new Map(nodeRanges.map((r) => [r.start, r]));
    let docBuf = [];
    let docIdx = 0;

    const flushDocBuf = () => {
      if (docBuf.length === 0) return;
      const nonHr = docBuf.filter((b) => b.kind !== "hr");
      if (nonHr.length === 0) {
        for (const b of docBuf) {
          sections.push({ kind: "hr", blocks: [b] });
        }
        docBuf = [];
        return;
      }
      const firstH = nonHr.find((b) => b.kind === "h1" || b.kind === "h2" || b.kind === "h3");
      const label = firstH ? firstH.text.replace(/`/g, "").slice(0, 32) : tx`Part ${docIdx + 1}`;
      sections.push({
        kind: "doc",
        key: `doc:${docIdx}`,
        label,
        nodeId: null,
        startLine: docBuf[0].startLine,
        endLine: docBuf[docBuf.length - 1].endLine,
        blocks: docBuf.slice(),
      });
      docIdx += 1;
      docBuf = [];
    };

    for (let i = 0; i < blocks.length; i++) {
      const r = rangeByStart.get(i);
      if (r) {
        flushDocBuf();
        const slice = blocks.slice(r.start, r.end + 1);
        sections.push({
          kind: "node",
          key: `node:${r.nodeId}`,
          label: `node: ${r.nodeId}`,
          nodeId: r.nodeId,
          startLine: slice[0].startLine,
          endLine: slice[slice.length - 1].endLine,
          blocks: slice,
        });
        i = r.end;
      } else if (blocks[i].kind === "hr") {
        flushDocBuf();
        sections.push({ kind: "hr", blocks: [blocks[i]] });
      } else if (blocks[i].kind === "h2" && docBuf.length > 0) {
        flushDocBuf();
        docBuf.push(blocks[i]);
      } else {
        docBuf.push(blocks[i]);
      }
    }
    flushDocBuf();
    state.previewSections = sections;

    const g = state.graph;
    let out = "";
    for (const sec of sections) {
      if (sec.kind === "hr") {
        out += `<hr/>`;
        continue;
      }
      const isEditing = state.previewEdit?.key === sec.key;
      if (sec.kind === "node") {
        const nodeObj = g?.nodes.find((x) => x.id === sec.nodeId);
        const nodeLint = g ? g.lint.filter((d) => parseDiagLocation(d.stage).nodeId === sec.nodeId) : [];
        const hasErr = nodeLint.some((d) => d.severity === "ERROR");
        if (isEditing) {
          out += `<div class="preview-node-section active-node editing" data-preview-node="${esc(sec.nodeId)}">${renderInlineEditorHtml(state.previewEdit)}</div>`;
          continue;
        }
        const lintBadge = nodeLint.length > 0
          ? `<button type="button" class="badge ${hasErr ? "badge-err" : "badge-warn"} badge-clickable" data-lint-node="${esc(sec.nodeId)}" data-lint-stage="${esc(nodeLint[0].stage)}" title="${tx`Click to see where, and what to do`}">${hasErr ? "!" : "▲"}${nodeLint.length}</button>`
          : "";
        const lintStrips = nodeLint
          .map(
            (d) => `<div class="preview-lint-strip${d.severity === "ERROR" ? " err" : ""}" data-lint-node="${esc(sec.nodeId)}" data-lint-stage="${esc(d.stage)}"><span>${tx`${d.severity === "ERROR" ? "!" : "▲"} <strong>${esc(d.code)}</strong> · ${formatDiagLocation(d.stage)}: ${esc(d.message)}`}</span>${d.suggestion ? `<small>${tx`💡 Suggestion: ${esc(d.suggestion)}`}</small>` : ""}</div>`
          )
          .join("");
        const extraBtns = [];
        if (nodeObj?.stage_type === "transform.map") {
          extraBtns.push(`<button type="button" class="preview-mini-btn" data-prev-open-mapper="${esc(sec.nodeId)}">${tx`Mapper`}</button>`);
        }
        if (nodeObj?.stage_type === "transform.fsm") {
          extraBtns.push(`<button type="button" class="preview-mini-btn" data-prev-open-fsm="${esc(sec.nodeId)}">FSM</button>`);
        }
        let inner = `
          <div class="preview-node-head">
            <div class="preview-node-head-left">
              <span class="preview-node-tag">node: ${esc(sec.nodeId)}</span>
              ${lintBadge}
            </div>
            <div class="preview-node-head-right">
              ${extraBtns.join("")}
              <button type="button" class="preview-mini-btn edit-btn" data-edit-sec-key="${esc(sec.key)}" title="${tx`Edit the Markdown and settings of this step in place`}">${tx`✎ Edit`}</button>
            </div>
          </div>
          ${lintStrips}`;
        for (const b of sec.blocks) inner += renderMdBlockHtml(b);
        out += `<div class="preview-node-section" data-preview-node="${esc(sec.nodeId)}" data-sec-key="${esc(sec.key)}">${inner}</div>`;
      } else {
        if (isEditing) {
          out += `<div class="preview-doc-section editing">${renderInlineEditorHtml(state.previewEdit)}</div>`;
          continue;
        }
        let inner = `<button type="button" class="preview-mini-btn edit-btn preview-doc-edit-btn" data-edit-sec-key="${esc(sec.key)}" title="${tx`Edit this part in place`}">${tx`✎ Edit this part`}</button>`;
        for (const b of sec.blocks) inner += renderMdBlockHtml(b);
        out += `<div class="preview-doc-section" data-sec-key="${esc(sec.key)}">${inner}</div>`;
      }
    }

    previewEl.innerHTML = out;
    if (state.previewEdit) {
      bindInlineEditorEvents(previewEl);
    }

    const secByKey = new Map(sections.filter((s) => s.key).map((s) => [s.key, s]));
    previewEl.querySelectorAll("[data-edit-sec-key]").forEach((btn) => {
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        openPreviewSectionEdit(secByKey.get(btn.dataset.editSecKey));
      });
    });
    previewEl.querySelectorAll("[data-lint-node]").forEach((el) => {
      el.addEventListener("click", (e) => {
        e.stopPropagation();
        focusLintIssue(el.dataset.lintNode, el.dataset.lintStage);
      });
    });
    previewEl.querySelectorAll("[data-prev-open-mapper]").forEach((btn) => {
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        selectNode(btn.dataset.prevOpenMapper, { scrollPreview: false });
        openMapper(btn.dataset.prevOpenMapper);
      });
    });
    previewEl.querySelectorAll("[data-prev-open-fsm]").forEach((btn) => {
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        selectNode(btn.dataset.prevOpenFsm, { scrollPreview: false });
        openFsmModal(btn.dataset.prevOpenFsm);
      });
    });
    previewEl.querySelectorAll(".preview-node-section[data-sec-key]").forEach((secEl) => {
      secEl.addEventListener("click", (e) => {
        if (e.target.closest("button") || e.target.closest(".preview-lint-strip") || e.target.closest(".preview-inline-editor")) return;
        selectNode(secEl.dataset.previewNode, { scrollPreview: false });
      });
      secEl.addEventListener("dblclick", (e) => {
        if (e.target.closest("button") || e.target.closest(".preview-inline-editor")) return;
        openPreviewSectionEdit(secByKey.get(secEl.dataset.secKey));
      });
    });
    previewEl.querySelectorAll(".preview-doc-section[data-sec-key]").forEach((secEl) => {
      secEl.addEventListener("dblclick", (e) => {
        if (e.target.closest("button") || e.target.closest(".preview-inline-editor")) return;
        openPreviewSectionEdit(secByKey.get(secEl.dataset.secKey));
      });
    });
    syncPreviewToNode(state.selectedNodeId, false);
  }

  function syncPreviewToNode(nodeId, smooth = true) {
    const previewEl = $("docPreview");
    if (!previewEl) return;
    let targetEl = null;
    previewEl.querySelectorAll(".preview-node-section").forEach((sec) => {
      const active = Boolean(nodeId) && sec.dataset.previewNode === nodeId;
      sec.classList.toggle("active-node", active);
      if (active) targetEl = sec;
    });
    if (targetEl && state.rightTab === "preview" && !state.previewEdit) {
      const top =
        targetEl.getBoundingClientRect().top -
        previewEl.getBoundingClientRect().top +
        previewEl.scrollTop -
        12;
      previewEl.scrollTo({ top: Math.max(0, top), behavior: smooth ? "smooth" : "auto" });
    }
  }

  function inlineMd(s) {
    return esc(s)
      .replace(/`([^`]+)`/g, `<code>$1</code>`)
      .replace(/\*\*([^*]+)\*\*/g, `<strong>$1</strong>`);
  }

  // Toolbar, Palette, Right Pane & Drawer Tabs
  function setRightTab(tab, autoScroll = true) {
    const next = tab === "preview" ? "preview" : "edit";
    state.rightTab = next;
    document.querySelectorAll(".seg-btn[data-rtab]").forEach((b) => {
      b.classList.toggle("active", b.dataset.rtab === next);
    });
    document.querySelectorAll(".rtab-body").forEach((p) => {
      p.classList.toggle("active", p.id === `rtab-${next}`);
    });
    placePane();
    if (next === "preview" && autoScroll) {
      requestAnimationFrame(() => syncPreviewToNode(state.selectedNodeId, false));
    }
  }

  function bindToolbar() {
    $("pipelineSelect").addEventListener("change", (e) => loadPipeline(e.target.value));
    document.querySelectorAll(".seg-btn[data-rtab]").forEach((btn) => {
      btn.addEventListener("click", () => setRightTab(btn.dataset.rtab));
    });
    const editAllBtn = $("previewEditAllBtn");
    if (editAllBtn) {
      editAllBtn.addEventListener("click", () => {
        if (!state.graph) return;
        if (state.previewEdit?.key === "__all__") {
          cancelPreviewInlineEdit();
        } else {
          openPreviewSectionEdit({
            key: "__all__",
            label: state.currentFile || tx`The whole .pipe.md`,
            nodeId: null,
            startLine: 0,
            endLine: 0,
          });
        }
      });
    }
    const expandBtn = $("rightPaneExpandBtn");
    if (expandBtn) {
      expandBtn.addEventListener("click", () => {
        state.rightPaneExpanded = !state.rightPaneExpanded;
        if (state.rightPaneExpanded) {
          const target = Math.min(760, Math.round(window.innerWidth * 0.54));
          document.documentElement.style.setProperty("--right-pane-w", `${target}px`);
          expandBtn.textContent = tx`Restore`;
        } else {
          const base = window.innerWidth <= 1260 ? 332 : 390;
          document.documentElement.style.setProperty("--right-pane-w", `${base}px`);
          expandBtn.textContent = tx`Expand`;
        }
      });
    }
    const rightResizer = $("rightPaneResizer");
    if (rightResizer) {
      let resizingRight = false;
      rightResizer.addEventListener("mousedown", (e) => {
        e.preventDefault();
        resizingRight = true;
        rightResizer.classList.add("dragging");
      });
      window.addEventListener("mousemove", (e) => {
        if (!resizingRight) return;
        const nextW = Math.round(Math.min(window.innerWidth * 0.72, Math.max(300, window.innerWidth - e.clientX)));
        document.documentElement.style.setProperty("--right-pane-w", `${nextW}px`);
        state.rightPaneExpanded = false;
        if (expandBtn) expandBtn.textContent = tx`Expand`;
      });
      window.addEventListener("mouseup", () => {
        if (!resizingRight) return;
        resizingRight = false;
        rightResizer.classList.remove("dragging");
      });
    }
    const mainFocusToggle = $("mainFocusToggle");
    if (mainFocusToggle) {
      mainFocusToggle.addEventListener("change", (e) => {
        state.mainFocusMode = e.target.checked;
        applyMainFocusClasses();
      });
    }
    $("piiToggleBtn").addEventListener("click", (e) => {
      state.showPii = !state.showPii;
      e.target.classList.toggle("active", state.showPii);
      $("canvasPane").classList.toggle("pii-on", state.showPii);
      renderCanvas();
    });
    $("autoLayoutBtn").addEventListener("click", async () => {
      if (!state.currentFile) return;
      setStatus(tx`Laying out…`, "busy");
      try {
        const g = await api("/api/pipeline/auto-layout", {
          method: "POST",
          body: JSON.stringify({ file: state.currentFile }),
        });
        applyGraph(g, true);
        fitCanvas();
        setStatus(tx`Laid out`, "ok");
        toast(tx`The steps are laid out again`);
      } catch (e) {
        setStatus(tx`Error`, "err");
        toast(e.message, true);
      }
    });
    $("zoomInBtn").addEventListener("click", () => { state.zoom = Math.min(2, state.zoom * 1.15); updateWorldTransform(); });
    $("zoomOutBtn").addEventListener("click", () => { state.zoom = Math.max(0.25, state.zoom * 0.85); updateWorldTransform(); });
    $("paneBtn").addEventListener("click", () => {
      paneOnCall = !paneOnCall;
      setRightTab("edit", false);
      // Asked for the pipeline, not for the step that happens to be chosen.
      if (!paneOnCall && state.selectedNodeId) selectNode(null);
      localStorage.setItem("clearpipe.pane", paneOnCall ? "on-call" : "open");
      placePane();
      fitCanvas();
    });
    // Escape leaves the chosen step, unless something else is open that it closes.
    document.addEventListener("keydown", (e) => {
      if (e.key !== "Escape" || !state.selectedNodeId || e.target.closest?.("input,textarea,select,dialog") || document.querySelector("dialog[open],.modal-backdrop:not(.hidden),.cp-menu")) return;
      const id = state.selectedNodeId;
      selectNode(null);
      document.querySelector(`.node-card[data-id="${CSS.escape(id)}"]`)?.focus({ preventScroll: true });
    });
    $("fitBtn").addEventListener("click", () => fitCanvas(true));
    $("runTestBtn").addEventListener("click", runTests);
    $("runPipelineBtn").addEventListener("click", () => state.currentFile && withParams(tx`Run`, true, runPipeline));
    bindParamsModal();
  }

  // Smaller than this, the names on the cards cannot be read.
  const READABLE = 0.6;
  /** The picture in the middle. When all of it would be too small to read, it begins at the chosen
      step or at the start; `whole` shows all of it whatever the size. */
  function fitCanvas(whole = false) {
    const g = state.graph;
    if (!g || !g.nodes.length) return;
    const vp = $("canvasViewport");
    const vw = vp.clientWidth || 720;
    const vh = vp.clientHeight || 420;
    let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
    for (const n of g.nodes) {
      const nodeH = n.frame ? n.frame.h : hasPorts(n) ? Math.max(125, 52 + (n.outputs?.length || 0) * 24) : 125;
      minX = Math.min(minX, left(n));
      minY = Math.min(minY, top(n));
      maxX = Math.max(maxX, right(n) + 6);
      maxY = Math.max(maxY, top(n) + nodeH);
    }
    if (g.exits && !g.nodes.some((n) => n.frame)) {
      maxX = Math.max(maxX, g.addExit.x + CARD_W);
      maxY = Math.max(maxY, g.addExit.y + (g.exits.length ? 34 : 110));
    }
    const gw = Math.max(100, maxX - minX);
    const gh = Math.max(100, maxY - minY);
    const padX = 36, padY = 56;
    const scale = Math.min(1.0, (vw - padX * 2) / gw, (vh - padY * 2) / gh);
    state.zoom = Math.max(whole ? 0.25 : READABLE, scale);
    const wide = gw * state.zoom, high = gh * state.zoom, at = g.nodes.find((n) => n.id === state.selectedNodeId);
    // How far the start of the picture is from the edge: centred when it fits.
    const place = (room, size, margin, from, middle) => (size <= room - margin ? (room - size) / 2
      : Math.max(room - margin / 2 - size, Math.min(margin / 2, at ? room / 2 - (middle - from) * state.zoom : margin / 2)));
    state.panX = Math.round(place(vw, wide, padX * 2, minX, at && (left(at) + right(at)) / 2) - minX * state.zoom);
    state.panY = Math.round(Math.max(46, place(vh, high, 92, minY, at && top(at) + 60) + 12) - minY * state.zoom);
    if (high > vh - 92 && at) state.panY = Math.round(Math.min(46 - minY * state.zoom, vh / 2 - (top(at) + 60) * state.zoom));
    updateWorldTransform();
  }

  function drawPalette() {
    const { icon, NODES } = window.ICONS, T = window.TEXT;
    const groups = [...new Set(NODES.map((n) => n[1]))];
    $("paletteTitle").textContent = T.steps;
    $("paletteList").innerHTML = groups.map((g) => `<div class="palette-group"><div class="group-title">${esc(T.groups[g])}</div><div class="palette-items">${NODES.filter((n) => n[1] === g).map(([type, , name, text]) =>
      `<div class="palette-item g-${g}" draggable="true" tabindex="0" role="button" data-type="${type}" title="${esc(`${name} (${type})\n${text}`)}"><span class="node-icon">${icon(type)}</span><div class="palette-text"><strong>${esc(name)}</strong><small>${esc(text)}</small></div></div>`).join("")}</div></div>`).join("");
    const fold = (on) => {
      document.querySelector(".workspace").classList.toggle("palette-folded", on);
      $("paletteFold").innerHTML = icon(on ? "right" : "left", 16);
      $("paletteFold").title = on ? T.unfoldSteps : T.foldSteps;
      $("paletteFold").setAttribute("aria-label", $("paletteFold").title);
      $("paletteFold").setAttribute("aria-expanded", String(!on));
    };
    let folded = localStorage.getItem("clearpipe.palette") === "folded";
    const small = matchMedia("(max-width: 900px)");
    fold(folded || small.matches);
    small.addEventListener("change", () => { fold(folded || small.matches); placePane(); fitCanvas(); });
    $("paletteFold").addEventListener("click", () => {
      const on = !document.querySelector(".workspace").classList.contains("palette-folded");
      if (!small.matches) {
        folded = on;
        localStorage.setItem("clearpipe.palette", folded ? "folded" : "open");
      }
      fold(on);
      if (state.graph) fitCanvas();
    });
  }

  function bindPalette() {
    drawPalette();
    document.querySelectorAll(".palette-item").forEach((el) => {
      el.addEventListener("dragstart", (e) => {
        e.dataTransfer.setData("text/stage-type", el.dataset.type);
      });
      el.addEventListener("click", () => state.currentFile && openAddStageModal(el.dataset.type));
      el.addEventListener("keydown", (e) => { if (e.key === "Enter") el.click(); });
    });
  }

  function openDrawerTab(tab) {
    $("drawer").classList.remove("collapsed");
    $("drawerToggleBtn").textContent = tx`Collapse`;
    document.querySelectorAll(".dtab-btn").forEach((b) => b.classList.toggle("active", b.dataset.dtab === tab));
    document.querySelectorAll(".dtab-content").forEach((p) => p.classList.toggle("active", p.id === `dtab-${tab}`));
    if (tab === "tests") tests.load();
  }

  function bindTabs() {
    document.querySelectorAll(".dtab-btn").forEach((b) => b.addEventListener("click", () => openDrawerTab(b.dataset.dtab)));
    $("drawerToggleBtn").addEventListener("click", (e) => {
      const drawer = $("drawer");
      drawer.classList.remove("maximized");
      $("drawerMaxBtn").textContent = tx`Enlarge`;
      const collapsed = drawer.classList.toggle("collapsed");
      e.target.textContent = collapsed ? tx`Expand` : tx`Collapse`;
    });
    $("drawerMaxBtn").addEventListener("click", (e) => {
      const drawer = $("drawer");
      drawer.classList.remove("collapsed");
      $("drawerToggleBtn").textContent = tx`Collapse`;
      const maximized = drawer.classList.toggle("maximized");
      e.target.textContent = maximized ? tx`Restore` : tx`Enlarge`;
    });

    // Vertical drag-to-resize for bottom drawer.
    const resizer = $("drawerResizer");
    let resizingDrawer = false;
    resizer.addEventListener("mousedown", (e) => {
      e.preventDefault();
      resizingDrawer = true;
      const drawer = $("drawer");
      drawer.classList.remove("collapsed", "maximized");
      drawer.classList.add("resizing");
      $("drawerToggleBtn").textContent = tx`Collapse`;
      $("drawerMaxBtn").textContent = tx`Enlarge`;
    });
    window.addEventListener("mousemove", (e) => {
      if (!resizingDrawer) return;
      const nextH = Math.round(Math.min(window.innerHeight * 0.78, Math.max(110, window.innerHeight - e.clientY)));
      $("drawer").style.height = `${nextH}px`;
    });
    window.addEventListener("mouseup", () => {
      if (!resizingDrawer) return;
      resizingDrawer = false;
      $("drawer").classList.remove("resizing");
    });
  }

  init();
})();
