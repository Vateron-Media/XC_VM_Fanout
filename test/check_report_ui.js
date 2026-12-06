/* Paste into a loaded charts.html DevTools console; uses its real Chart.js. */
(async () => {
  const check = (condition, message) => { if (!condition) throw new Error(message); };
  const chart = Object.values(Chart.instances).find(item => item.canvas.closest("#rss_kb"));
  check(chart, "Open a report with measured RSS data before running this check");
  const panel = chart.canvas.closest(".panel");
  const click = action => panel.querySelector(`[data-action="${action}"]`).click();
  click("reset");
  const original = JSON.stringify(chart.data.datasets.map(item => item.data));
  const bounds = () => ({xmin: chart.scales.x.min, xmax: chart.scales.x.max,
    ymin: chart.scales.y.min, ymax: chart.scales.y.max});
  const full = bounds();
  const near = (a, b) => Math.abs(a - b) <= 1e-8 * Math.max(1, Math.abs(b));
  const span = () => chart.scales.x.max - chart.scales.x.min;
  check(chart.chartArea.height >= (matchMedia("(max-width:650px)").matches ? 280 : 400),
    "Plot area was squeezed by the legend");
  check(chart.options.plugins.legend.display === false, "Legend still consumes canvas height");
  check(panel.querySelectorAll(".chart-legend input").length === chart.data.datasets.length,
    "A series is missing from the HTML legend");
  click("zoom-in");
  check(span() < full.xmax - full.xmin, "Zoom button did not narrow the viewport");
  const zoomed = bounds();
  chart.canvas.dispatchEvent(new KeyboardEvent("keydown", {key: "ArrowRight", bubbles: true}));
  check(chart.scales.x.min > zoomed.xmin && near(span(), zoomed.xmax - zoomed.xmin),
    "Keyboard pan did not preserve the zoom range");
  // Synthetic events cannot acquire native pointer capture; stub that browser primitive only.
  const capture = chart.canvas.setPointerCapture;
  try {
    chart.canvas.setPointerCapture = () => {};
    const rect = chart.canvas.getBoundingClientRect(), area = chart.chartArea;
    const before = bounds();
    const event = (type, dx, dy) => new PointerEvent(type, {pointerId: 7, button: 0,
      clientX: rect.left + (area.left + area.right) / 2 + dx,
      clientY: rect.top + (area.top + area.bottom) / 2 + dy, bubbles: true});
    chart.canvas.dispatchEvent(event("pointerdown", 0, 0));
    chart.canvas.dispatchEvent(event("pointermove", 40, 25));
    chart.canvas.dispatchEvent(event("pointerup", 40, 25));
    check(chart.scales.x.min < before.xmin && chart.scales.y.min > before.ymin,
      "Pointer drag handlers did not move both axes");
    check(near(span(), before.xmax - before.xmin), "Pointer pan changed the zoom level");
  } finally {
    chart.canvas.setPointerCapture = capture;
  }
  const rect = chart.canvas.getBoundingClientRect(), area = chart.chartArea;
  const wheel = ctrlKey => chart.canvas.dispatchEvent(new WheelEvent("wheel", {
    clientX: rect.left + (area.left + area.right) / 2,
    clientY: rect.top + (area.top + area.bottom) / 2,
    deltaY: -120, ctrlKey, cancelable: true, bubbles: true
  }));
  const beforeWheel = span();
  wheel(false); check(near(span(), beforeWheel), "Ordinary page scrolling was intercepted");
  wheel(true); check(span() < beforeWheel, "Ctrl+wheel zoom did not work");
  click("reset");
  check(Object.entries(full).every(([key, value]) => near(bounds()[key], value)), "Reset changed the full bounds");
  const axes = panel.querySelector("select"); axes.value = "y";
  click("zoom-in");
  check(near(span(), full.xmax - full.xmin) && chart.scales.y.max - chart.scales.y.min < full.ymax - full.ymin,
    "Y-only zoom changed X or failed to change Y");
  click("reset"); axes.value = "xy";
  const toggle = panel.querySelector(".chart-legend input");
  toggle.click(); check(!chart.isDatasetVisible(0), "Legend did not hide the dataset");
  toggle.click(); check(chart.isDatasetVisible(0), "Legend did not restore the dataset");
  const dataset = chart.data.datasets[0];
  const tooltip = chart.options.plugins.tooltip.callbacks;
  const context = {dataset, parsed: {x: 1, y: 2048}, dataIndex: 0};
  check(tooltip.label(context).includes("2 MiB"), "RSS tooltip does not explain KiB/MiB");
  check(tooltip.afterLabel(context).join(" ").includes("n="), "Point count is unexplained");
  check(dataset.description.length > 10, "Process role is unexplained");
  check(original === JSON.stringify(chart.data.datasets.map(item => item.data)), "Navigation modified measured data");
  const result = {status: "PASS", plotHeight: chart.chartArea.height,
    series: chart.data.datasets.length, checks: "zoom, keyboard pan, pointer handlers, reset, axes, wheel, legend, tooltip, data unchanged"};
  console.log(result);
  return result;
})();
