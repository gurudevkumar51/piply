(function () {
  const LAYOUTS = [
    { id: "flow", label: "Flow view", rankdir: "LR" },
    { id: "stage", label: "Stage view", rankdir: "TB" },
    { id: "focus", label: "Focus view", rankdir: "LR" },
  ];

  function dagPalette(status) {
    const palette = {
      success: { fill: "rgba(27, 156, 96, 0.12)", stroke: "rgba(27, 156, 96, 0.74)", dot: "#1b9c60" },
      running: { fill: "rgba(57, 117, 255, 0.14)", stroke: "rgba(57, 117, 255, 0.78)", dot: "#3975ff" },
      failed: { fill: "rgba(217, 90, 90, 0.13)", stroke: "rgba(217, 90, 90, 0.76)", dot: "#d95a5a" },
      timed_out: { fill: "rgba(217, 90, 90, 0.16)", stroke: "rgba(160, 48, 48, 0.8)", dot: "#a03030" },
      interrupted: { fill: "rgba(232, 155, 44, 0.14)", stroke: "rgba(184, 95, 22, 0.78)", dot: "#b85f16" },
      cancelled: { fill: "rgba(106, 94, 156, 0.12)", stroke: "rgba(106, 94, 156, 0.74)", dot: "#6a5e9c" },
      skipped: { fill: "rgba(123, 140, 166, 0.11)", stroke: "rgba(123, 140, 166, 0.64)", dot: "#7b8ca6" },
      queued: { fill: "rgba(232, 155, 44, 0.12)", stroke: "rgba(232, 155, 44, 0.7)", dot: "#e89b2c" },
      pending: { fill: "rgba(123, 140, 166, 0.09)", stroke: "rgba(123, 140, 166, 0.55)", dot: "#9aa8bd" },
      "-": { fill: "rgba(123, 140, 166, 0.07)", stroke: "rgba(123, 140, 166, 0.45)", dot: "#b7c1cf" },
    };
    return palette[status] || palette.queued;
  }

  function durationLabel(durationSeconds) {
    if (durationSeconds === null || durationSeconds === undefined || Number.isNaN(Number(durationSeconds))) {
      return null;
    }
    if (typeof window.formatDurationSeconds === "function") {
      return window.formatDurationSeconds(durationSeconds);
    }
    return `${Math.max(0, Math.floor(Number(durationSeconds)))}s`;
  }

  function midpoint(points) {
    if (!points.length) {
      return { x: 0, y: 0 };
    }
    return points[Math.floor(points.length / 2)];
  }

  function currentLayout(state) {
    return LAYOUTS[state.layoutIndex % LAYOUTS.length];
  }

  function nextLayout(state) {
    state.layoutIndex = (state.layoutIndex + 1) % LAYOUTS.length;
    return currentLayout(state);
  }

  function computeDepths(tasks) {
    const taskMap = Object.fromEntries(tasks.map((task) => [task.task_id, task]));
    const cache = {};

    function visit(taskId) {
      if (cache[taskId] !== undefined) {
        return cache[taskId];
      }
      const task = taskMap[taskId];
      if (!task || !(task.depends_on || []).length) {
        cache[taskId] = 0;
        return 0;
      }
      const depth = Math.max(...task.depends_on.map((dependency) => visit(dependency))) + 1;
      cache[taskId] = depth;
      return depth;
    }

    tasks.forEach((task) => visit(task.task_id));
    return cache;
  }

  function lineageFor(tasks, selectedNodeId) {
    const upstream = new Set();
    const downstream = new Set();
    const taskMap = Object.fromEntries(tasks.map((task) => [task.task_id, task]));
    const dependents = {};
    tasks.forEach((task) => {
      (task.depends_on || []).forEach((dependency) => {
        dependents[dependency] = dependents[dependency] || [];
        dependents[dependency].push(task.task_id);
      });
    });

    function walkUp(taskId) {
      upstream.add(taskId);
      (taskMap[taskId]?.depends_on || []).forEach((dependency) => {
        if (!upstream.has(dependency)) {
          walkUp(dependency);
        }
      });
    }

    function walkDown(taskId) {
      downstream.add(taskId);
      (dependents[taskId] || []).forEach((dependency) => {
        if (!downstream.has(dependency)) {
          walkDown(dependency);
        }
      });
    }

    if (selectedNodeId && taskMap[selectedNodeId]) {
      walkUp(selectedNodeId);
      walkDown(selectedNodeId);
    }
    return new Set([...upstream, ...downstream]);
  }

  function ensureControls(shell, state, redraw) {
    let toolbar = shell.querySelector("[data-dag-toolbar]");
    if (toolbar) {
      const layoutButton = toolbar.querySelector("[data-dag-layout]");
      if (layoutButton) {
        layoutButton.textContent = currentLayout(state).label;
      }
      return;
    }

    toolbar = document.createElement("div");
    toolbar.className = "dag-toolbar";
    toolbar.setAttribute("data-dag-toolbar", "true");
    toolbar.innerHTML = `
      <div class="segmented">
        <span class="small-kicker dag-toolbar-label">Graph controls</span>
        <button type="button" class="toolbar-button" data-dag-zoom-in>+</button>
        <button type="button" class="toolbar-button" data-dag-zoom-out>-</button>
        <button type="button" class="toolbar-button" data-dag-reset>Center</button>
      </div>
      <div class="segmented">
        <button type="button" class="toolbar-button" data-dag-layout>${currentLayout(state).label}</button>
        <button type="button" class="toolbar-button" data-dag-clear hidden>Clear focus</button>
      </div>
    `;
    shell.insertBefore(toolbar, shell.firstChild);

    toolbar.querySelector("[data-dag-zoom-in]").addEventListener("click", () => {
      state.scale = Math.min(2.5, Number((state.scale + 0.15).toFixed(2)));
      redraw();
    });
    toolbar.querySelector("[data-dag-zoom-out]").addEventListener("click", () => {
      state.scale = Math.max(0.55, Number((state.scale - 0.15).toFixed(2)));
      redraw();
    });
    toolbar.querySelector("[data-dag-reset]").addEventListener("click", () => {
      state.scale = 1;
      state.panX = 0;
      state.panY = 0;
      redraw();
    });
    toolbar.querySelector("[data-dag-layout]").addEventListener("click", (event) => {
      event.currentTarget.textContent = nextLayout(state).label;
      redraw();
    });
    toolbar.querySelector("[data-dag-clear]").addEventListener("click", () => {
      state.selectedNodeId = null;
      redraw();
    });
  }

  function bindPanAndZoom(viewport, state, redraw) {
    if (viewport.dataset.dagBound === "true") {
      return;
    }
    viewport.dataset.dagBound = "true";

    let dragging = false;
    let lastX = 0;
    let lastY = 0;

    viewport.addEventListener("wheel", (event) => {
      event.preventDefault();
      if (typeof window.closeDagContextMenu === "function") {
        window.closeDagContextMenu();
      }
      const delta = event.deltaY < 0 ? 0.08 : -0.08;
      state.scale = Math.max(0.55, Math.min(2.5, Number((state.scale + delta).toFixed(2))));
      redraw();
    }, { passive: false });

    viewport.addEventListener("mousedown", (event) => {
      if (typeof window.closeDagContextMenu === "function" && !event.target.closest("#dag-context-menu")) {
        window.closeDagContextMenu();
      }
      if (event.target.closest(".dag-node-group")) {
        return;
      }
      dragging = true;
      lastX = event.clientX;
      lastY = event.clientY;
      viewport.classList.add("dragging");
    });

    viewport.addEventListener("contextmenu", (event) => {
      if (!event.target.closest(".dag-node-group") && typeof window.closeDagContextMenu === "function") {
        window.closeDagContextMenu();
      }
    });

    viewport.addEventListener("dblclick", (event) => {
      if (event.target.closest(".dag-node-group")) {
        return;
      }
      state.selectedNodeId = null;
      redraw();
    });

    window.addEventListener("mousemove", (event) => {
      if (!dragging) {
        return;
      }
      state.panX += event.clientX - lastX;
      state.panY += event.clientY - lastY;
      lastX = event.clientX;
      lastY = event.clientY;
      redraw();
    });

    window.addEventListener("mouseup", () => {
      dragging = false;
      viewport.classList.remove("dragging");
    });
  }

  /*
   * Node labels.
   *
   * SVG text neither wraps nor clips, so an entity-expanded name such as
   * "payer_claim_status_dashboard / Load Bronze" used to spill across the node
   * border and over the edges. Labels are measured once the SVG is in the DOM
   * (getComputedTextLength needs a rendered element) and shortened to fit, with
   * the full value kept in a <title> so hovering still reveals it.
   */
  function shortenLabel(element, full, maxWidth, mode) {
    element.textContent = full;
    if (element.getComputedTextLength() <= maxWidth) return;

    // Binary search the longest string that still fits.
    let low = 0;
    let high = full.length;
    let best = "…";
    while (low <= high) {
      const keep = (low + high) >> 1;
      let candidate;
      if (mode === "end") {
        candidate = full.slice(0, keep) + "…";
      } else {
        // Identifiers differ at both ends -- "payer_" vs "patient_" at the
        // front, the task name at the back -- so drop from the middle.
        const head = Math.ceil(keep / 2);
        const tail = keep - head;
        candidate = full.slice(0, head) + "…" + (tail ? full.slice(full.length - tail) : "");
      }
      element.textContent = candidate;
      if (element.getComputedTextLength() <= maxWidth) {
        best = candidate;
        low = keep + 1;
      } else {
        high = keep - 1;
      }
    }
    element.textContent = best;

    const tooltip = document.createElementNS("http://www.w3.org/2000/svg", "title");
    tooltip.textContent = full;
    element.appendChild(tooltip);
  }

  function renderStageBands(rootGroup, graph, tasks, width) {
    const depths = computeDepths(tasks);
    const groupedNodes = {};
    graph.nodes().forEach((nodeId) => {
      const depth = depths[nodeId] || 0;
      groupedNodes[depth] = groupedNodes[depth] || [];
      groupedNodes[depth].push(graph.node(nodeId));
    });

    Object.entries(groupedNodes).forEach(([depthText, nodes]) => {
      const depth = Number(depthText);
      const top = Math.min(...nodes.map((node) => node.y - node.height / 2)) - 18;
      const bottom = Math.max(...nodes.map((node) => node.y + node.height / 2)) + 18;
      const band = document.createElementNS("http://www.w3.org/2000/svg", "rect");
      band.setAttribute("x", "4");
      band.setAttribute("y", String(top));
      band.setAttribute("width", String(width - 8));
      band.setAttribute("height", String(Math.max(76, bottom - top)));
      band.setAttribute("rx", "20");
      band.setAttribute("class", "dag-stage-band");
      rootGroup.appendChild(band);

      const label = document.createElementNS("http://www.w3.org/2000/svg", "text");
      label.setAttribute("x", "22");
      label.setAttribute("y", String(top + 24));
      label.setAttribute("class", "dag-stage-label");
      label.textContent = depth === 0 ? "Stage 1 - entry" : `Stage ${depth + 1}`;
      rootGroup.appendChild(label);
    });
  }

  function renderInto(target, tasks, taskStateMap = {}, options = {}) {
    const container = typeof target === "string" ? document.getElementById(target) : target;
    if (!container) {
      return;
    }

    if (!window.dagre || !window.dagre.graphlib) {
      container.innerHTML = '<div class="empty-state">Graph library not available. The task cards below still show the full flow.</div>';
      return;
    }

    if (!tasks.length) {
      container.innerHTML = '<div class="empty-state">No tasks available to draw yet.</div>';
      return;
    }

    const shell = container.closest(".dag-shell") || container.parentElement || container;
    const state = container._dagState || {
      scale: 1,
      panX: 0,
      panY: 0,
      layoutIndex: Math.max(0, LAYOUTS.findIndex((item) => item.id === (options.defaultLayout || "flow"))),
      selectedNodeId: options.selectedNodeId || null,
    };
    if (options.selectedNodeId !== undefined) {
      state.selectedNodeId = options.selectedNodeId;
    }
    container._dagState = state;

    const redraw = () => renderInto(container, tasks, taskStateMap, options);
    ensureControls(shell, state, redraw);
    const clearButton = shell.querySelector("[data-dag-clear]");
    if (clearButton) {
      clearButton.hidden = !state.selectedNodeId;
    }

    const layout = currentLayout(state);
    const clickableStatuses = options.clickableStatuses || [];
    const lineage = layout.id === "focus" ? lineageFor(tasks, state.selectedNodeId) : null;
    const graph = new window.dagre.graphlib.Graph();
    graph.setGraph({
      rankdir: layout.rankdir,
      nodesep: layout.id === "stage" ? 28 : 34,
      ranksep: layout.id === "stage" ? 96 : 92,
      marginx: 22,
      marginy: 22,
    });
    graph.setDefaultEdgeLabel(() => ({}));

    tasks.forEach((task) => {
      graph.setNode(task.task_id, {
        ...task,
        status: taskStateMap[task.task_id] || task.status || "queued",
        // Wide enough that the status/priority/timeout line always fits and
        // most task names survive intact; the longest are still shortened.
        width: 280,
        height: 104,
      });
    });

    tasks.forEach((task) => {
      (task.depends_on || []).forEach((dependency) => {
        graph.setEdge(dependency, task.task_id, { label: `after ${dependency}` });
      });
    });

    window.dagre.layout(graph);

    const nodeMetrics = graph.nodes().map((nodeId) => graph.node(nodeId));
    const width = Math.max(...nodeMetrics.map((node) => node.x + 195), 600);
    const height = Math.max(...nodeMetrics.map((node) => node.y + 122), 320);

    const viewport = document.createElement("div");
    viewport.className = `dag-viewport ${layout.id === "focus" ? "focus-mode" : ""}`;
    bindPanAndZoom(viewport, state, redraw);

    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    svg.setAttribute("class", "dag-svg");

    const defs = document.createElementNS("http://www.w3.org/2000/svg", "defs");
    const marker = document.createElementNS("http://www.w3.org/2000/svg", "marker");
    marker.setAttribute("id", `${container.id || "dag"}-arrow`);
    marker.setAttribute("markerWidth", "10");
    marker.setAttribute("markerHeight", "10");
    marker.setAttribute("refX", "8");
    marker.setAttribute("refY", "3");
    marker.setAttribute("orient", "auto");
    const arrow = document.createElementNS("http://www.w3.org/2000/svg", "path");
    arrow.setAttribute("d", "M0,0 L0,6 L9,3 z");
    arrow.setAttribute("fill", "#aabdd1");
    marker.appendChild(arrow);
    defs.appendChild(marker);
    svg.appendChild(defs);

    const rootGroup = document.createElementNS("http://www.w3.org/2000/svg", "g");
    rootGroup.setAttribute("transform", `translate(${state.panX} ${state.panY}) scale(${state.scale})`);
    svg.appendChild(rootGroup);

    if (layout.id === "stage") {
      renderStageBands(rootGroup, graph, tasks, width);
    }

    graph.edges().forEach((edge) => {
      const edgePath = graph.edge(edge);
      const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
      const points = edgePath.points.map((point) => `${point.x},${point.y}`).join(" ");
      path.setAttribute("d", `M ${points}`);
      const isDimmed = lineage && !(lineage.has(edge.v) && lineage.has(edge.w));
      path.setAttribute("class", `dag-edge${isDimmed ? " dimmed" : ""}`);
      path.setAttribute("marker-end", `url(#${container.id || "dag"}-arrow)`);
      rootGroup.appendChild(path);

      if (options.showEdgeLabels !== false) {
        const labelPoint = midpoint(edgePath.points);
        const label = document.createElementNS("http://www.w3.org/2000/svg", "text");
        label.setAttribute("x", String(labelPoint.x));
        label.setAttribute("y", String(labelPoint.y - 8));
        label.setAttribute("text-anchor", "middle");
        label.setAttribute("class", `dag-edge-label${isDimmed ? " dimmed" : ""}`);
        label.textContent = edge.v;
        rootGroup.appendChild(label);
      }
    });

    const pendingLabels = [];
    graph.nodes().forEach((nodeId) => {
      const node = graph.node(nodeId);
      const palette = dagPalette(node.status);
      const isSelected = state.selectedNodeId === node.task_id;
      const isDimmed = lineage && !lineage.has(node.task_id);
      const clickable =
        clickableStatuses.includes(node.status) ||
        typeof options.onNodeClick === "function" ||
        typeof options.onNodeDoubleClick === "function" ||
        typeof options.onNodeContextMenu === "function";
      const group = document.createElementNS("http://www.w3.org/2000/svg", "g");
      group.setAttribute(
        "transform",
        `translate(${node.x - node.width / 2}, ${node.y - node.height / 2})`,
      );
      group.setAttribute("class", `dag-node-group ${node.status}${isSelected ? " selected" : ""}${isDimmed ? " dimmed" : ""}`);

      const rect = document.createElementNS("http://www.w3.org/2000/svg", "rect");
      rect.setAttribute("width", node.width);
      rect.setAttribute("height", node.height);
      rect.setAttribute("rx", "8");
      rect.setAttribute("class", `dag-node dag-node-${node.status}${isSelected ? " selected" : ""}`);
      rect.setAttribute("fill", palette.fill);
      rect.setAttribute("stroke", palette.stroke);
      rect.setAttribute("stroke-width", isSelected ? "3" : "2");
      // Downstream pipelines are drawn with a dashed border so the boundary
      // between "tasks in this run" and "another pipeline" stays obvious.
      if (node.task_type === "pipeline") {
        rect.setAttribute("stroke-dasharray", "6 4");
      }
      group.appendChild(rect);

      const dot = document.createElementNS("http://www.w3.org/2000/svg", "circle");
      dot.setAttribute("cx", String(node.width - 20));
      dot.setAttribute("cy", "18");
      dot.setAttribute("r", "6");
      dot.setAttribute("fill", palette.dot);
      dot.setAttribute("class", `dag-status-dot ${node.status}`);
      group.appendChild(dot);

      const title = document.createElementNS("http://www.w3.org/2000/svg", "text");
      title.setAttribute("x", "16");
      title.setAttribute("y", "28");
      title.setAttribute("class", "dag-label");
      group.appendChild(title);
      // Leave room for the status dot in the top-right corner.
      pendingLabels.push({ element: title, full: node.title, maxWidth: node.width - 46, mode: "middle" });

      const subtitle = document.createElementNS("http://www.w3.org/2000/svg", "text");
      subtitle.setAttribute("x", "16");
      subtitle.setAttribute("y", "49");
      subtitle.setAttribute("class", "dag-type");
      group.appendChild(subtitle);
      // For an entity task the id restates the title, so it is dropped rather
      // than truncated: two shortened copies of one name help nobody.
      const titleRestatesId = node.title.replace(/[^a-z0-9]/gi, "").toLowerCase()
        === node.task_id.replace(/[^a-z0-9]/gi, "").toLowerCase();
      pendingLabels.push({
        element: subtitle,
        full: titleRestatesId ? node.task_type : `${node.task_type} | ${node.task_id}`,
        maxWidth: node.width - 32,
        mode: "middle",
      });

      const stateLabel = document.createElementNS("http://www.w3.org/2000/svg", "text");
      stateLabel.setAttribute("x", "16");
      stateLabel.setAttribute("y", "70");
      stateLabel.setAttribute("class", "dag-state-label");
      // Priority and timeout are execution-affecting settings, so they belong
      // on the node itself rather than only in the side panel.
      const badges = [node.status];
      if (node.priority) {
        badges.push(`priority ${node.priority}`);
      }
      if (node.timeout_seconds) {
        badges.push(`timeout ${node.timeout_seconds}s`);
      }
      if (node.run_if) {
        badges.push("conditional");
      }
      group.appendChild(stateLabel);
      pendingLabels.push({
        element: stateLabel,
        full: badges.join(" | "),
        maxWidth: node.width - 32,
        mode: "end",
      });

      const durationText = durationLabel(node.duration_seconds);
      if (durationText) {
        const durationNode = document.createElementNS("http://www.w3.org/2000/svg", "text");
        durationNode.setAttribute("x", "16");
        durationNode.setAttribute("y", "86");
        durationNode.setAttribute("class", "dag-duration");
        durationNode.textContent = `duration ${durationText}`;
        group.appendChild(durationNode);
      }

      const hintNode = document.createElementNS("http://www.w3.org/2000/svg", "text");
      hintNode.setAttribute("x", "16");
      hintNode.setAttribute("y", durationText ? "100" : "88");
      hintNode.setAttribute("class", "dag-hint");
      const canInspectSource = typeof options.onNodeDoubleClick === "function" && node.task_type !== "pipeline";
      const canContextMenu = typeof options.onNodeContextMenu === "function";
      const hintText = canContextMenu && canInspectSource
        ? isSelected
          ? "selected | dbl-click code | right-click menu"
          : "click actions | right-click menu"
        : canInspectSource
          ? isSelected
            ? "selected | dbl-click code"
            : "click actions | dbl-click code"
          : isSelected
            ? "selected"
            : "click for actions";
      group.appendChild(hintNode);
      pendingLabels.push({
        element: hintNode,
        full: hintText,
        maxWidth: node.width - 32,
        mode: "end",
      });

      if (clickable && typeof options.onNodeClick === "function") {
        group.style.cursor = "pointer";
        group.addEventListener("click", (event) => {
          event.preventDefault();
          event.stopPropagation();
          state.selectedNodeId = node.task_id;
          options.onNodeClick(node, { selectedNodeId: state.selectedNodeId, detail: event.detail || 1 });
          redraw();
        });
      }

      if (typeof options.onNodeDoubleClick === "function") {
        group.style.cursor = "pointer";
        group.addEventListener("dblclick", (event) => {
          event.preventDefault();
          event.stopPropagation();
          state.selectedNodeId = node.task_id;
          options.onNodeDoubleClick(node, { selectedNodeId: state.selectedNodeId });
          redraw();
        });
      }

      if (typeof options.onNodeContextMenu === "function") {
        group.style.cursor = "pointer";
        group.addEventListener("contextmenu", (event) => {
          event.preventDefault();
          event.stopPropagation();
          state.selectedNodeId = node.task_id;
          options.onNodeContextMenu(node, {
            selectedNodeId: state.selectedNodeId,
            clientX: Number(event.clientX || 0),
            clientY: Number(event.clientY || 0),
            event,
          });
          redraw();
        });
      }

      rootGroup.appendChild(group);
    });

    viewport.innerHTML = "";
    viewport.appendChild(svg);
    container.innerHTML = "";
    container.appendChild(viewport);

    // Only now is the text measurable. Wait for the web font first: measuring
    // against the fallback metrics produces labels that fit until IBM Plex Mono
    // arrives and renders them ~5% wider, back outside the box.
    const fitAll = () =>
      pendingLabels.forEach((item) => shortenLabel(item.element, item.full, item.maxWidth, item.mode));
    if (document.fonts && document.fonts.status !== "loaded") {
      document.fonts.ready.then(fitAll);
    } else {
      fitAll();
    }
  }

  window.PiplyDag = { renderInto };
  window.renderDagInto = renderInto;
})();
