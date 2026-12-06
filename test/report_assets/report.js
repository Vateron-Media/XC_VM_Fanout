/* Local JSON is embedded so reports also work through file:// without fetch. */
(() => {
  "use strict";
  const report = JSON.parse(document.getElementById("report-data").textContent);
  const colors = ["#2563eb", "#16a34a", "#dc2626", "#9333ea", "#ea580c", "#0891b2"];
  const charts = [];
  const error = document.getElementById("chart-error");
  if (typeof Chart === "undefined") { error.hidden = false; return; }
  Chart.defaults.font.family = "system-ui, sans-serif";
  Chart.defaults.color = "#475569";
  Chart.defaults.locale = "en-US";
  const format = value => value.toLocaleString("en-US", {maximumFractionDigits: 3});
  const roles = new Map([
    ["fanout", ["fanout daemon", "The real xc_fanout daemon; its resource usage is separate from the test bench."]],
    ["generator", ["source generator", "FFmpeg generates a synthetic source. These resources belong to the test bench."]],
    ["client-decoder", ["client decoder", "FFmpeg checks received video. These resources belong to the measurement client."]],
    ["bench", ["bench runner", "Python manages the run, local HTTP origin and metric collection."]],
    ["agent", ["xc_agent process", "The agent process; its resource usage is separate from the daemon."]]
  ]);
  const sources = new Map([
    ["control", "The primary healthy MPEG-TS reference source."],
    ["high", "A higher-bitrate MPEG-TS source; encoding parameters are recorded in the run catalog."],
    ["silent", "An MPEG-TS source without audio."],
    ["hls_in", "HLS input with TS segments, checked through the daemon output."],
    ["fmp4_in", "HLS input with fMP4 segments, checked through the daemon output."],
    ["hls_ts", "A synthetic HLS source with TS segments."],
    ["hls_fmp4", "A synthetic HLS source with fMP4 segments."]
  ]);
  function describe(name) {
    const process = name.match(/^(.*), PID (\d+)$/);
    if (process) {
      const [role, description] = roles.get(process[1]) || [process[1], "A separate process identified by its PID."];
      return {label: `${process[1]} — ${role} · PID ${process[2]}`, description};
    }
    const [source, session] = name.split(" / ");
    return {label: session ? `${source} · session ${session}` : name,
      description: (sources.get(source) || "A series of recorded observations; coordinate meanings are shown on the axes.") +
        (session ? " The session ID distinguishes this connection from others." : "")};
  }
  function lines(value) {
    const result = [];
    for (const word of value.split(" ")) {
      if (!result.length || result[result.length - 1].length + word.length > 48) result.push(word);
      else result[result.length - 1] += " " + word;
    }
    return result;
  }
  function legend(chart, panel) {
    const details = document.createElement("details"), summary = document.createElement("summary");
    details.className = "chart-legend";
    details.open = true;
    summary.textContent = `Series: ${chart.data.datasets.length} · n — number of points per series`;
    details.append(summary);
    const list = document.createElement("div");
    list.className = "chart-legend-list";
    chart.data.datasets.forEach((dataset, index) => {
      const label = document.createElement("label"), input = document.createElement("input");
      input.type = "checkbox"; input.checked = chart.isDatasetVisible(index);
      const swatch = document.createElement("span");
      swatch.className = "series-swatch"; swatch.style.backgroundColor = dataset.borderColor;
      swatch.setAttribute("aria-hidden", "true");
      const text = document.createElement("span");
      text.textContent = `${dataset.label} (n=${dataset.data.length})`;
      label.title = dataset.description;
      input.addEventListener("change", () => {
        chart.setDatasetVisibility(index, input.checked); chart.update("none");
      });
      label.append(input, swatch, text); list.append(label);
    });
    details.append(list);
    panel.querySelector(".chart-frame").after(details);
  }
  function navigation(chart, panel) {
    const canvas = chart.canvas;
    const bounds = Object.fromEntries(["x", "y"].map(axis => [axis,
      {min: chart.scales[axis].min, max: chart.scales[axis].max}]));
    const toolbar = document.createElement("div"); toolbar.className = "chart-navigation";
    toolbar.setAttribute("role", "group"); toolbar.setAttribute("aria-label", "Chart zoom and pan");
    const axes = document.createElement("select");
    axes.setAttribute("aria-label", "Zoom and pan axes");
    for (const [value, title] of [["xy", "X and Y axes"], ["x", "X only"], ["y", "Y only"]]) {
      const option = document.createElement("option"); option.value = value; option.textContent = title; axes.append(option);
    }
    const activeAxes = () => [...axes.value];
    function range(axis, min, max) {
      const full = bounds[axis], span = Math.min(max - min, full.max - full.min);
      min = Math.max(full.min, Math.min(min, full.max - span));
      chart.options.scales[axis].min = min; chart.options.scales[axis].max = min + span;
    }
    function zoom(factor, point) {
      for (const axis of activeAxes()) {
        const scale = chart.scales[axis], full = bounds[axis];
        const anchor = point ? scale.getValueForPixel(point[axis]) : (scale.min + scale.max) / 2;
        const span = Math.max((full.max - full.min) / 1000, Math.min((scale.max - scale.min) * factor, full.max - full.min));
        const min = anchor - (anchor - scale.min) / (scale.max - scale.min) * span;
        range(axis, min, min + span);
      }
      chart.update("none");
    }
    function reset() {
      for (const axis of ["x", "y"]) range(axis, bounds[axis].min, bounds[axis].max);
      chart.update("none");
    }
    for (const [action, title, handler] of [["zoom-in", "Zoom in +", () => zoom(0.8)],
      ["zoom-out", "Zoom out −", () => zoom(1.25)], ["reset", "Reset view", reset]]) {
      const button = document.createElement("button"); button.type = "button";
      button.dataset.action = action; button.textContent = title; button.addEventListener("click", handler); toolbar.append(button);
    }
    toolbar.append(axes);
    const help = document.createElement("p"); help.className = "chart-help";
    help.id = `${panel.id}-navigation-help`;
    help.textContent = "Ctrl + wheel zooms around the cursor; drag a zoomed chart to pan. Keyboard: focus the chart, use +/−, arrow keys and 0 to reset.";
    const frame = panel.querySelector(".chart-frame"); frame.before(toolbar, help);
    canvas.tabIndex = 0; canvas.setAttribute("aria-describedby", help.id);
    canvas.style.touchAction = "none";
    const position = event => {
      const rect = canvas.getBoundingClientRect();
      return {x: (event.clientX - rect.left) * chart.width / rect.width,
        y: (event.clientY - rect.top) * chart.height / rect.height};
    };
    const inside = point => point.x >= chart.chartArea.left && point.x <= chart.chartArea.right &&
      point.y >= chart.chartArea.top && point.y <= chart.chartArea.bottom;
    canvas.addEventListener("wheel", event => {
      const point = position(event);
      if (!event.ctrlKey || !inside(point)) return;
      event.preventDefault(); zoom(Math.exp(Math.max(-1, Math.min(1, event.deltaY / 400))), point);
    }, {passive: false});
    let drag = null;
    canvas.addEventListener("pointerdown", event => {
      const point = position(event);
      if (drag || event.button !== 0 || !inside(point)) return;
      drag = {id: event.pointerId, point, scales: Object.fromEntries(["x", "y"].map(axis => [axis,
        {min: chart.scales[axis].min, max: chart.scales[axis].max}]))};
      canvas.setPointerCapture(event.pointerId); canvas.focus({preventScroll: true});
      frame.classList.add("dragging");
    });
    canvas.addEventListener("pointermove", event => {
      if (!drag || drag.id !== event.pointerId) return;
      const point = position(event);
      for (const axis of activeAxes()) {
        const base = drag.scales[axis], area = chart.chartArea;
        const delta = axis === "x" ? -(point.x - drag.point.x) / area.width : (point.y - drag.point.y) / area.height;
        range(axis, base.min + delta * (base.max - base.min), base.max + delta * (base.max - base.min));
      }
      chart.update("none");
    });
    for (const name of ["pointerup", "pointercancel", "lostpointercapture"]) canvas.addEventListener(name, () => {
      drag = null; frame.classList.remove("dragging");
    });
    canvas.addEventListener("keydown", event => {
      if (["+", "="].includes(event.key)) zoom(0.8);
      else if (event.key === "-") zoom(1.25);
      else if (event.key === "0") reset();
      else if (["ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown"].includes(event.key)) {
        const axis = event.key === "ArrowLeft" || event.key === "ArrowRight" ? "x" : "y";
        if (!activeAxes().includes(axis)) return;
        const scale = chart.scales[axis], delta = (scale.max - scale.min) *
          (["ArrowRight", "ArrowUp"].includes(event.key) ? 0.1 : -0.1);
        range(axis, scale.min + delta, scale.max + delta); chart.update("none");
      } else return;
      event.preventDefault();
    });
  }
  const phaseMarkers = {
    id: "phaseMarkers",
    beforeDatasetsDraw(chart, args, options) {
      const {ctx, chartArea, scales} = chart;
      ctx.save();
      options.phases.forEach(([stamp], index) => {
        const x = scales.x.getPixelForValue(stamp);
        if (x < chartArea.left || x > chartArea.right) return;
        ctx.strokeStyle = "#94a3b8"; ctx.setLineDash([4, 4]);
        ctx.beginPath(); ctx.moveTo(x, chartArea.top); ctx.lineTo(x, chartArea.bottom); ctx.stroke();
        ctx.setLineDash([]); ctx.fillStyle = "#64748b"; ctx.font = "11px sans-serif";
        ctx.fillText(String(index + 1), x + 4, chartArea.top + 13 + index % 3 * 14);
      });
      ctx.restore();
    }
  };
  for (const entry of report.charts) {
    if (entry.status !== "AVAILABLE") continue;
    const panel = document.getElementById(entry.id), model = entry.data;
    let series, x, y, phases = [];
    if (model.kind === "clock") {
      const clocks = model.clocks;
      series = ["early", "late"].map((prefix, index) => ({
        label: `Session ${index + 1} (${clocks[prefix + "_frames"]} frames)`,
        data: (clocks[prefix + "_pts_samples"] || clocks[prefix + "_pts"]).map(v => ({x: v, y: 2 - index})),
        showLine: true
      }));
      x = {title: {display: true, text: "Video presentation time, PTS (s)"}, min: 0,
        max: Math.max(1, Math.ceil(clocks.late_pts[1]))};
      y = {min: 0.5, max: 2.5, afterBuildTicks: axis => { axis.ticks = [{value: 1}, {value: 2}].filter(t => t.value >= axis.min && t.value <= axis.max); },
        ticks: {callback: v => v === 2 ? "Session 1" : v === 1 ? "Session 2" : ""}};
      const note = document.createElement("p");
      note.textContent = "The interval between sessions was not observed; this is not a recovery measurement. No network or daemon participates.";
      panel.querySelector(".phase-list").append(note);
    } else {
      series = Object.entries(model.series).map(([label, values]) => ({label,
        data: values.map(([x, y]) => ({x, y})), showLine: !model.scatter}));
      phases = model.phases;
      x = {min: model.x_min, max: model.x_max, title: {display: true, text: model.x_label}};
      if (model.x_ticks) x.afterBuildTicks = axis => {
        if (axis.min === x.min && axis.max === x.max) axis.ticks = model.x_ticks.map(value => ({value}));
      };
      y = {min: 0, max: model.y_max, title: {display: true, text: model.y_label}};
      if (phases.length) {
        const details = document.createElement("details"), summary = document.createElement("summary");
        summary.textContent = "Run phases"; details.append(summary);
        const list = document.createElement("ol");
        phases.forEach(([stamp, label]) => {
          const item = document.createElement("li"); item.textContent = `${stamp.toFixed(2)} s · ${label}`; list.append(item);
        });
        details.append(list); panel.querySelector(".phase-list").append(details);
      }
    }
    const datasets = series.map((dataset, i) => ({...dataset, ...describe(dataset.label),
      borderColor: colors[i % colors.length], backgroundColor: colors[i % colors.length],
      borderWidth: 1.8, pointRadius: dataset.data.length > 300 ? 1.5 : 2.5, pointHoverRadius: 5, tension: 0}));
    const frame = panel.querySelector(".chart-frame"); frame.hidden = false;
    try {
      const chart = new Chart(panel.querySelector("canvas"), {type: "scatter", data: {datasets},
        plugins: [phaseMarkers], options: {animation: false, responsive: true, maintainAspectRatio: false,
          interaction: {mode: "nearest", intersect: false},
          scales: {x: {type: "linear", ticks: {callback: format}, ...x},
            y: {type: "linear", ticks: {callback: format}, ...y}},
          plugins: {phaseMarkers: {phases}, legend: {display: false}, tooltip: {callbacks: {
            title: items => items[0]?.dataset.label || "",
            label: item => `${y.title?.text || "Series"}: ${format(item.parsed.y)}` +
              (entry.id === "rss_kb" ? ` (${format(item.parsed.y / 1024)} MiB)` : ""),
            afterLabel: item => [`${x.title.text}: ${format(item.parsed.x)}`,
              `Point ${item.dataIndex + 1} of n=${item.dataset.data.length}`, ...lines(item.dataset.description)]
          }}}}});
      charts.push(chart); navigation(chart, panel); legend(chart, panel);
      const note = document.createElement("p"); note.className = "chart-help";
      note.textContent = entry.id === "rss_kb" ?
        "Each point is a process RSS sample taken once per second. 1024 KiB ≈ 1 MiB. fanout is the daemon; generator, client-decoder and bench belong to the test bench. PID is the process ID; n is the point count. Summing all series does not give daemon-only memory." :
        "A series contains observations of one process, stream or session; PID is the process ID and n is the point count. Use checkboxes to hide series; point tooltips explain them. Numbers beside dashed lines identify the run phases listed below.";
      panel.querySelector(".chart-legend").before(note);
      panel.querySelector(".svg-fallback").hidden = true;
    } catch (reason) {
      frame.hidden = true; error.hidden = false; console.error("Report chart:", entry.id, reason);
    }
  }
  for (const button of document.querySelectorAll("[data-filter]")) {
    button.addEventListener("click", () => {
      document.querySelectorAll("[data-filter]").forEach(item => item.setAttribute("aria-pressed", String(item === button)));
      document.querySelectorAll("#charts .panel").forEach(panel => {
        panel.hidden = button.dataset.filter === "missing" ? panel.dataset.status === "AVAILABLE" :
          button.dataset.filter !== "all" && panel.dataset.status !== button.dataset.filter;
      });
      charts.forEach(chart => chart.resize());
    });
  }
})();
