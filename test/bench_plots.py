"""Shared datasets for offline Chart.js reports and standalone SVG exports."""

import html
import json
import math
import textwrap
import shutil
from pathlib import Path
from bench_output import data_file, existing_data, organize_report

COLORS = ("#2563eb", "#16a34a", "#dc2626", "#9333ea", "#ea580c", "#0891b2")


def text(x, y, value, size=15, color="#334155", anchor="start"):
    return f'<text x="{x:.2f}" y="{y:.2f}" font-size="{size}" fill="{color}" text-anchor="{anchor}">{html.escape(str(value))}</text>'


def document(title, subtitle, body, height=510):
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="1120" height="{height}" viewBox="0 0 1120 {height}" role="img">'
        f"<title>{html.escape(title)}</title><style>text{{font-family:DejaVu Sans,Arial,sans-serif}}</style>"
        '<rect width="100%" height="100%" fill="#fff"/>'
        + text(32, 38, title, 23, "#0f172a")
        + text(32, 66, subtitle, 14)
        + body
        + "</svg>"
    )


def number(value):
    return f"{value:,.2f}".rstrip("0").rstrip(".") if value else "0"


def chart(
    title,
    subtitle,
    series,
    x_label,
    y_label,
    phases=(),
    scatter=False,
    x_ticks=None,
    y_max=None,
):
    series = {
        key: sorted((x, y) for x, y in values if math.isfinite(x) and math.isfinite(y))
        for key, values in series.items()
    }
    series = {key: values for key, values in series.items() if values}
    points = [p for values in series.values() for p in values]
    if not points:
        raise ValueError("chart requires measured points")
    xmin = min(x for x, _ in points)
    if phases:
        xmin = min(xmin, min(t for t, _ in phases))
    if x_ticks:
        xmin = min(xmin, min(x_ticks))
    xmax = max(x for x, _ in points)
    if phases:
        xmax = max(xmax, max(t for t, _ in phases))
    if x_ticks:
        xmax = max(xmax, max(x_ticks))
    xmax = max(xmax, xmin + 1)
    ymax = y_max if y_max is not None else max(max(y for _, y in points) * 1.1, 1)
    x = lambda v: 110 + (v - xmin) / (xmax - xmin) * 960
    y = lambda v: 345 - v / ymax * 235
    body = text(110, 97, y_label, 14)
    for i in range(6):
        value = ymax * i / 5
        pos = y(value)
        body += f'<path d="M110 {pos:.2f} H1070" stroke="#e2e8f0"/>'
        body += text(98, pos + 5, number(value), 13, anchor="end")
    for value in (
        x_ticks
        if x_ticks is not None
        else [xmin + (xmax - xmin) * i / 5 for i in range(6)]
    ):
        pos = x(value)
        body += f'<path d="M{pos:.2f} 110 V345" stroke="#f1f5f9"/>'
        body += text(pos, 369, number(value), 13, anchor="middle")
    body += '<path d="M110 110 V345 H1070" fill="none" stroke="#64748b"/>'
    body += text(590, 396, x_label, 15, anchor="middle")
    for i, (key, values) in enumerate(series.items()):
        color = COLORS[i % len(COLORS)]
        if not scatter:
            poly = " ".join(f"{x(a):.2f},{y(b):.2f}" for a, b in values)
            body += f'<polyline points="{poly}" fill="none" stroke="{color}" stroke-width="2"/>'
        for a, b in values:
            body += f'<circle cx="{x(a):.2f}" cy="{y(b):.2f}" r="3" fill="{color}"/>'
        body += text(
            110 + (i % 2) * 480,
            430 + (i // 2) * 23,
            f"● {key} (n={len(values)})",
            13,
            color,
        )
    legend_bottom = 450 + ((len(series) + 1) // 2) * 23
    for i, (stamp, label) in enumerate(phases):
        if xmin <= stamp <= xmax:
            pos = x(stamp)
            body += f'<path d="M{pos:.2f} 110 V345" stroke="#94a3b8" stroke-dasharray="4 4"/>'
            body += text(pos + 3, 125 + (i % 3) * 15, i + 1, 11)
        body += text(
            110, legend_bottom + i * 19, f"{i+1}. {label} · t={stamp:.2f} s", 12
        )
    return {
        "svg": document(
            title, subtitle, body, max(510, legend_bottom + len(phases) * 19 + 24)
        ),
        "model": {
            "kind": "xy",
            "title": title,
            "subtitle": subtitle,
            "series": series,
            "x_label": x_label,
            "y_label": y_label,
            "x_min": xmin,
            "x_max": xmax,
            "y_max": ymax,
            "phases": phases,
            "scatter": scatter,
            "x_ticks": x_ticks,
        },
    }


def unavailable(title, subtitle, reason, status="BLOCKED"):
    lines = textwrap.wrap(reason, width=108)
    body = (
        '<rect x="32" y="100" width="1056" height="170" rx="8" fill="#f8fafc" stroke="#cbd5e1"/>'
        + text(58, 145, f"{status} · No measurements", 22, "#b45309")
        + "".join(text(58, 181 + i * 19, line, 14) for i, line in enumerate(lines[:3]))
        + text(
            58,
            250,
            "No synthetic points or zeroes were inserted. This is not a performance result.",
            14,
        )
    )
    return {
        "svg": document(title, subtitle, body, 310),
        "model": {
            "kind": "unavailable",
            "title": title,
            "subtitle": subtitle,
            "reason": reason,
            "status": status,
        },
    }


def source_clock(clocks):
    maximum = max(1, math.ceil(clocks["late_pts"][1]))
    x = lambda v: 195 + v / maximum * 865
    body = ""
    for i in range(9):
        value = maximum * i / 8
        pos = x(value)
        body += f'<path d="M{pos:.2f} 105 V305" stroke="#e2e8f0"/>'
        body += text(pos, 330, number(value), 14, anchor="middle")
    for i, prefix in enumerate(("early", "late")):
        start, end = clocks[prefix + "_pts"]
        top = 140 + i * 100
        body += text(32, top + 19, f"Session {i+1}", 17)
        body += text(32, top + 42, f'{clocks[prefix+"_frames"]} frames', 13)
        body += f'<rect x="{x(start):.2f}" y="{top}" width="{x(end)-x(start):.2f}" height="28" rx="3" fill="{COLORS[i]}"/>'
        body += text(x(start), top - 10, f"{start:.3f} s", 14)
        body += text(x(end), top + 49, f"{end:.3f} s", 14, anchor="end")
        for pts in clocks.get(prefix + "_pts_samples", []):
            body += f'<path d="M{x(pts):.2f} {top+5} v18" stroke="#fff" opacity=".8"/>'
    gap = clocks["late_pts"][0] - clocks["early_pts"][1]
    body += '<path d="M195 305 H1060" stroke="#64748b"/>'
    body += text(625, 364, "Video presentation time, PTS (seconds)", 16, anchor="middle")
    body += text(
        32,
        403,
        f"No observations cover the {gap:.3f} s media-time gap between samples. This is not recovery time.",
        14,
    )
    body += text(
        32,
        430,
        f'Same PID: {clocks.get("same_pid")}; epoch: {clocks.get("epoch")}. No network or daemon participates in this check.',
        14,
    )
    detail = (
        "PTS measured for every frame"
        if clocks.get("early_pts_samples") and clocks.get("late_pts_samples")
        else "only sample bounds were retained"
    )
    title = "Source media time before and after reconnect"
    subtitle = "H.264 / AAC · 320×180 · 12 fps · " + detail
    return {
        "svg": document(title, subtitle, body, 460),
        "model": {
            "kind": "clock",
            "title": title,
            "subtitle": subtitle,
            "clocks": clocks,
        },
    }


def report_html(report):
    esc = lambda value: html.escape(str(value), quote=True)
    counts = {
        status: sum(r["status"] == status for r in report["results"])
        for status in ("PASS", "FAIL", "BLOCKED", "N/A")
    }
    cards = "".join(
        f'<div class="stat {status.lower()}"><span>{status}</span><strong>{count}</strong></div>'
        for status, count in counts.items()
    )
    warnings = report["warnings"]
    unexpected = [r for r in warnings if r.get("decode_class") != "capture_boundary" and not r.get("expected_recovery") and r.get("kind") != "fault_client"]
    cards += f'<div class="stat warn"><span>Needs investigation</span><strong>{len(unexpected)}</strong></div>'
    env = report["environment"]
    legacy = ("" if env.get("capture_policy") == "continuous-session/live-decoder-v3" else
              '<p class="notice">This run used an older capture method. It does not establish a minute of continuous delivery or the absence of stalls throughout a session. New checks are not retroactively applied to old data.</p>')
    metadata = " · ".join(
        esc(value)
        for value in (
            str(env.get("commit", "unknown"))[:8],
            env.get("profile", "selftest"),
            env.get("topology", "single"),
            f"streams={env.get('streams', '—')}",
            f"clients={env.get('clients', '—')}",
            f"duration={env.get('duration_s', '—')} s",
        )
    )
    links = "".join(
        f'<a href="data/{name}">{label}</a>'
        for name, label in (
            ("charts.json", "Chart datasets"),
            ("results.json", "Results"),
            ("metrics.jsonl", "Raw metrics"),
            ("environment.json", "Environment"),
            ("selftest.json", "Detector self-check"),
            ("catalog-selftest.json", "Catalog self-check"),
        )
        if name in report["files"]
    )
    panels = []
    for entry in report["charts"]:
        model = entry["data"]
        title = esc(model["title"])
        available = entry["status"] == "AVAILABLE"
        note = "" if available else f'<div class="notice">{esc(entry["reason"])}</div>'
        panels.append(
            f"""<section class="panel" id="{esc(entry['id'])}" data-status="{entry['status']}">
<header><div><h2>{title}</h2><p>{esc(model['subtitle'])}</p></div>
<span class="badge {entry['status'].lower()}">{entry['status']}</span></header>{note}
<div class="chart-frame" hidden><canvas role="img" aria-label="{title}"></canvas></div>
<img class="svg-fallback" src="{esc(entry['file'])}" alt="{title}"{' hidden' if not available else ''}>
<div class="phase-list"></div><footer><a href="{esc(entry['file'])}" download>Download SVG</a>
<a href="data/charts.json" download>JSON data</a></footer></section>"""
        )
    from bench_output import measurement
    rows = "".join(
        f"""<tr><td><span class="badge {esc(row['status'].lower())}">{esc(row['status'])}</span></td>
<td>{esc(row.get('id', ''))}</td><td><p>{esc(row.get('reason') or measurement(row.get('detail', {})))}</p><details><summary>Technical data</summary>
<pre>{esc(json.dumps(row.get('reason', row.get('detail', row.get('observation', ''))), indent=2, ensure_ascii=False))}</pre></details></td></tr>"""
        for row in report["results"]
    )
    warning_text = "\n\n".join(
        f'{row.get("stream", "?")} · {row.get("decode_class", "legacy/unclassified")} · t={row.get("time", "?")}\n{row.get("decode_error") or row.get("raw_decode_error", "")}'
        for row in warnings
    )
    warning_note = ("Errors within the complete interval during normal delivery cause FAIL. capture_boundary means the raw recording starts or ends within video data while the selected complete interval passes strict decoding. PPS messages before the first keyframe and an incomplete final PES can occur with a healthy stream; error text alone cannot establish this. Data outside the checked interval remains unverified. The raw recording and validation bounds are retained; new runs also store the complete interval's path and SHA-256 in video_validation for replay."
                    if warnings and all("decode_class" in row for row in warnings) else
                    "Legacy results did not distinguish capture-boundary diagnostics from damage inside the stream.")
    diagnostics = (
        f"""<details class="diagnostics"><summary>Technical diagnostics · {len(warnings)} records; requiring investigation: {len(unexpected)}</summary>
<p>{warning_note}</p>
<details><summary>Show original FFmpeg messages</summary><pre>{esc(warning_text)}</pre></details></details>"""
        if warnings
        else ""
    )
    payload = (
        json.dumps(report, ensure_ascii=False)
        .replace("&", "\\u0026")
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
    )
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>fanout · Run report</title>
<link rel="stylesheet" href="assets/report.css"><script src="assets/chart.umd.min.js" defer></script>
<script src="assets/report.js" defer></script></head><body><main>
<header class="report-header"><span class="eyebrow">FANOUT / LOCAL BENCH</span><h1>Run report</h1>
<p>{metadata}</p><nav aria-label="Report files">{links}</nav></header>
<section class="stats" aria-label="Scenario summary">{cards}</section>{legacy}{diagnostics}
<section class="panel"><header><h2>How to read this report</h2></header>
<p>PASS requires decodable, changing video. In new runs, one connection must last for the entire requested interval: early EOF, timeout, damage inside the complete interval, a PTS discontinuity or a fresh-frame gap above the threshold causes FAIL.</p>
<details><summary>Metric definitions</summary><dl>
<dt>TTFB, ms</dt><dd>Time from HTTP-session start to the first response-body byte. HTTP 200 alone does not confirm video delivery.</dd>
<dt>First frame, ms</dt><dd>Time to the first frame from FFmpeg decoding while the session is being read. Includes decoder startup and input analysis; this is not TV latency.</dd>
<dt>Control frames</dt><dd>Hashes sampled at 2 frames/s after decoding. The decoder processes the video before sampling frames for comparison; this count is not the source frame rate.</dd>
<dt>Maximum fresh-frame gap, s</dt><dd>Longest interval without a new hash at the measurement decoder after the first frame. The whole session is checked, including stalls before recovery. Measurement-host load can affect this value.</dd>
<dt>Bitrate, Mbit/s</dt><dd>Media bytes received at the client's HTTP input, excluding network headers. RSS is resident memory in KiB, CPU is a percentage of one core, and FD counts open file descriptors.</dd>
<dt>PTS</dt><dd>Video-packet presentation time. Backsteps and large gaps are checked for synthetic sources without B-frames; this is not end-to-end latency.</dd>
<dt>capture_boundary</dt><dd>Diagnostics at the edges of a finite recording; the complete interval after a keyframe is checked separately. Excluded bytes are listed in video_validation. The media directory retains the latest diagnostic capture per stream; verify its SHA-256.</dd>
</dl></details></section>
<div class="toolbar"><div role="group" aria-label="Chart filter">
<button type="button" data-filter="all" aria-pressed="true">All charts</button>
<button type="button" data-filter="AVAILABLE" aria-pressed="false">With measurements</button>
<button type="button" data-filter="missing" aria-pressed="false">Without measurements</button></div>
<p>Hover over a point for its value and explanation. Zoom and pan controls are above each chart; series checkboxes are below it.</p></div>
<p id="chart-error" class="notice" role="alert" hidden>Chart.js is unavailable. Static SVG charts are retained below.</p>
<noscript><p class="notice">JavaScript is disabled: showing static SVG charts.</p></noscript>
<div id="charts">{''.join(panels)}</div>
<section class="panel"><header><h2>Scenarios</h2></header><div class="table-scroll"><table>
<thead><tr><th>Status</th><th>Scenario</th><th>Diagnostics</th></tr></thead><tbody>{rows}</tbody></table></div></section>
<footer class="report-footer">Chart.js 4.6.2 · local copy · <a href="assets/chartjs-LICENSE.md">MIT</a>.
HTML and SVG use the same samples. BLOCKED/N/A charts contain no fabricated points.</footer>
</main><script id="report-data" type="application/json">{payload}</script></body></html>"""


def render(directory):
    directory = Path(directory)
    saved = existing_data(directory, "charts.json")
    if saved.exists() and not existing_data(directory, "metrics.jsonl").exists():
        if json.loads(saved.read_text()).get("recovery_note"):
            raise FileNotFoundError("raw metrics are absent; recovered report was not overwritten")
    organize_report(directory)
    manifest = []

    def save(name, figure, status, reason=""):
        relative = "svg/" + name + ".svg"
        (directory / relative).write_text(figure["svg"])
        manifest.append(
            {
                "id": name,
                "file": relative,
                "status": status,
                "reason": reason,
                "data": figure["model"],
            }
        )

    catalog = existing_data(directory, "catalog-selftest.json")
    if catalog.exists():
        clocks = next(
            (
                o
                for o in json.loads(catalog.read_text())["observations"]
                if "early_pts" in o
            ),
            None,
        )
        if clocks:
            save("source-clock", source_clock(clocks), "AVAILABLE")
    detector = existing_data(directory, "selftest.json")
    if detector.exists():
        data = json.loads(detector.read_text())
        series = {
            r["id"]: [(i + 1, r["observation"]["tail_unique_frames"])]
            for i, r in enumerate(data["results"])
        }
        save(
            "freshness",
            chart(
                "Stale-picture detector self-check",
                "Source without network or daemon · last five frames of each sample",
                series,
                "Sample: 1 — moving, 2 — frozen",
                "Distinct pictures, count",
                scatter=True,
                x_ticks=[1, 2],
                y_max=5,
            ),
            "AVAILABLE",
        )
    metrics = existing_data(directory, "metrics.jsonl")
    env_file = existing_data(directory, "environment.json")
    env = json.loads(env_file.read_text()) if env_file.exists() else {}
    subtitle = f'{env.get("commit", "")[:8]} · {env.get("profile", "")} / {env.get("topology", "single")} · parameters: streams={env.get("streams", "?")} · clients={env.get("clients", "?")}'
    rows = (
        [json.loads(line) for line in metrics.read_text().splitlines()]
        if metrics.exists()
        else []
    )
    if metrics.exists() or existing_data(directory, "results.json").exists():
        lo = min((r["time"] for r in rows), default=0)
        span = max((r["time"] - lo for r in rows), default=1)
        ticks = [max(span, 1) * i / 5 for i in range(6)]
        phases = []
        for r in rows:
            if r.get("kind") != "phase":
                continue
            label = r["phase"]
            if label == "load_step":
                label += f' clients={r.get("clients")} streams={r.get("streams", "?")}'
            if "mode" in r:
                label += f' {r.get("stream", "")} {r["mode"]}'
            phases.append((r["time"] - lo, label))
        reason = (
            "This profile collected no client/resource metrics; see results.json."
        )
        results_file = existing_data(directory, "results.json")
        if results_file.exists():
            results = json.loads(results_file.read_text()).get("results", [])
            reason = next(
                (
                    r.get("reason", reason)
                    for r in results
                    if r["status"] in ("BLOCKED", "FAIL")
                ),
                reason,
            )
        for metric, title, unit in (
            ("rss_kb", "Process memory", "RSS, KiB"),
            ("fd", "File descriptors", "Open file descriptors, count"),
            ("cpu_percent", "Process CPU usage", "CPU, % of one core"),
            ("ttfb_ms", "Time to first byte", "TTFB, ms"),
            ("bytes", "Client sample sizes", "Media bytes per sample"),
        ):
            series = {}
            for row in rows:
                if row.get(metric) is None:
                    continue
                key = (
                    f'{row["process"]}, PID {row["pid"]}'
                    if "pid" in row
                    else row.get("stream", "client")
                )
                series.setdefault(key, []).append((row["time"] - lo, row[metric]))
            save(
                metric,
                (
                    chart(
                        title,
                        subtitle,
                        series,
                        "Time since first observation, s",
                        unit,
                        phases,
                        scatter=metric in ("ttfb_ms", "bytes"),
                        x_ticks=ticks,
                    )
                    if series
                    else unavailable(title, subtitle, reason)
                ),
                "AVAILABLE" if series else "BLOCKED",
                "" if series else reason,
            )
        clients = [
            r
            for r in rows
            if r.get("kind") in ("client", "fault_client")
            and r.get("sample_seconds", 0) > 0
        ]
        rates = {}
        for r in clients:
            rates.setdefault(r.get("stream", "client"), []).append(
                (r["time"] - lo, r["bytes"] * 8 / r["sample_seconds"] / 1e6)
            )
        transfers = [r for r in rows if r.get("kind") == "transfer"]
        if transfers:
            rates = {}
            for row in transfers:
                key = f'{row.get("stream", "client")} / {row.get("session_id", "session")}'
                rates.setdefault(key, []).append((row["time"] - lo, row["output_mbps"]))
        save(
            "media-bitrate",
            (
                chart(
                    "Received media bitrate",
                    subtitle + " · client samples; excludes network overhead",
                    rates,
                    "Time since first observation, s",
                    "Media, Mbit/s",
                    phases,
                    scatter=True,
                    x_ticks=ticks,
                )
                if rates
                else unavailable("Media bitrate", subtitle, reason)
            ),
            "AVAILABLE" if rates else "BLOCKED",
            "" if rates else reason,
        )
        stages = (
            [r for r in rows if r.get("kind") == "phase"]
            if env.get("profile") == "load"
            else []
        )
        scaling = {}
        for i, stage in enumerate(stages):
            if stage["phase"] != "load_step":
                continue
            end = (
                stages[i + 1]["time"]
                if i + 1 < len(stages)
                else max(r["time"] for r in rows)
            )
            samples = [
                r
                for r in rows
                if stage["time"] <= r["time"] < end
                and r.get("kind") in ("client", "client_error")
            ]
            if samples:
                group = scaling.setdefault(
                    stage["clients"], {"samples": [], "seconds": 0}
                )
                group["samples"].extend(samples)
                group["seconds"] += end - stage["time"]
        summaries = []
        for count, group in sorted(scaling.items()):
            samples = group["samples"]
            received = [r for r in samples if r.get("sample_started_at") is not None]
            seconds = (max(r["sample_ended_at"] for r in received) - min(r["sample_started_at"] for r in received)
                       if received else group["seconds"])
            times = sorted(
                r["ttfb_ms"] for r in samples if r.get("ttfb_ms") is not None
            )
            failures = sum(
                r.get("kind") == "client_error"
                or r.get("decoded_frames", 0) < 5
                or r.get("tail_unique_frames", 0) < 3
                or r.get("decode_class") in ("core_error", "insufficient_video")
                or not r.get("capture_complete", True)
                or r.get("max_fresh_gap_s", 0) > r.get("max_gap_limit_s", 3)
                or r.get("max_media_freeze_s", 0) > r.get("max_gap_limit_s", 3)
                or bool(r.get("timing_error"))
                or r.get("live_decoder_exit", 0) != 0
                or not r.get("connection_released", True)
                for r in samples
            )
            summaries.append(
                {
                    "clients": count,
                    "n": len(samples),
                    "seconds": seconds,
                    "ttfb_p95_ms": (
                        times[math.ceil(0.95 * len(times)) - 1] if times else None
                    ),
                    "output_mbps": sum(r.get("bytes", 0) for r in samples)
                    * 8
                    / max(seconds, 0.001)
                    / 1e6,
                    "error_percent": 100 * failures / len(samples),
                }
            )
        data_file(directory, "scaling.json").write_text(
            json.dumps(summaries, indent=2) + "\n"
        )
        for name, title, metric, unit in (
            (
                "scaling",
                "Scaling: time to first byte",
                "ttfb_p95_ms",
                "TTFB p95, ms",
            ),
            (
                "scaling-throughput",
                "Scaling: mean output per step",
                "output_mbps",
                "Client bytes / step duration, Mbit/s",
            ),
            (
                "scaling-errors",
                "Scaling: client sample errors",
                "error_percent",
                "Failed samples, %",
            ),
        ):
            values = [
                (r["clients"], r[metric]) for r in summaries if r[metric] is not None
            ]
            why = "No completed load steps with client samples."
            save(
                name,
                (
                    chart(
                        title,
                        subtitle + " · repeated cold connections",
                        {"Load steps": values},
                        "Concurrent clients, count",
                        unit,
                        x_ticks=[0] + sorted(scaling),
                        y_max=100 if metric == "error_percent" else None,
                    )
                    if values
                    else unavailable(title, subtitle, why)
                ),
                "AVAILABLE" if values else "BLOCKED",
                "" if values else why,
            )
        first_frames = {}
        pauses = {}
        for row in rows:
            if row.get("kind") == "client" and row.get("first_frame_ms") is not None:
                first_frames.setdefault(row.get("stream", "client"), []).append((row["time"] - lo, row["first_frame_ms"]))
            if row.get("kind") == "frame":
                key = f'{row.get("stream", "client")} / {row.get("session_id", "session")}'
                pauses.setdefault(key, []).append((row["time"] - lo, row["fresh_gap_s"]))
        for name, title, unit, series in (("first-frame", "First decoded frame", "Time to first frame, ms", first_frames),
                                          ("frame-pauses", "Client fresh-frame gaps", "Time without a fresh frame, s", pauses)):
            why = "This run did not measure decoding during the HTTP session."
            save(name, chart(title, subtitle, series, "Time since first observation, s", unit, phases, scatter=True)
                 if series else unavailable(title, subtitle, why),
                 "AVAILABLE" if series else "BLOCKED", "" if series else why)
        # These quantities still have no matching source/client clock observations.
        for name, title, why, status in (
            (
                "media-latency",
                "End-to-end media latency",
                "No matched source timestamps and client decode times.",
                "BLOCKED",
            ),
            (
                "cluster-recovery",
                "Cluster recovery",
                "No enrolled MAIN/LB nodes or client recovery measurements.",
                "BLOCKED" if env.get("topology") == "cluster" else "N/A",
            ),
        ):
            save(name, unavailable(title, subtitle, why, status), status, why)
    if not manifest:
        raise FileNotFoundError("no results, metrics or selftest data to plot")
    results_file = existing_data(directory, "results.json")
    results = (
        json.loads(results_file.read_text()).get("results", [])
        if results_file.exists()
        else []
    )
    if detector.exists() and not results_file.exists():
        detector_data = json.loads(detector.read_text())
        results = detector_data.get("results", [])
        if detector_data.get("negative_control"):
            results.append(detector_data["negative_control"])
        env = detector_data.get("environment", env)
    warning_rows = [
        {
            key: row[key]
            for key in ("time", "kind", "stream", "source_profile", "decode_error", "raw_decode_error", "decode_class", "video_validation", "capture_artifact", "capture_sha256", "expected_recovery", "recovery_attempt") if key in row
        }
        for row in rows
        if row.get("decode_error") or row.get("raw_decode_error")
    ]
    files = sorted(
        {file.name for file in (directory / "data").iterdir()} | {"charts.json"}
    )
    report = {
        "schema_version": 1,
        "environment": env,
        "charts": manifest,
        "files": files,
        "results": results,
        "warnings": warning_rows,
    }
    data_file(directory, "charts.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False) + "\n"
    )
    assets = Path(__file__).parent / "report_assets"
    for source, target in (
        ("vendor/chart.umd.min.js", "chart.umd.min.js"),
        ("vendor/chartjs-LICENSE.md", "chartjs-LICENSE.md"),
        ("report.js", "report.js"),
        ("report.css", "report.css"),
    ):
        shutil.copy2(assets / source, directory / "assets" / target)
    (directory / "charts.html").write_text(report_html(report))
    return manifest
