"""Console statuses and the local report's on-disk layout."""

import json
import os
from pathlib import Path
import sys

DATA_FILES = (
    "environment.json",
    "catalog.json",
    "results.json",
    "summary.json",
    "metrics.jsonl",
    "charts.json",
    "scaling.json",
    "doctor.json",
    "selftest.json",
    "catalog-selftest.json",
)
SVG_NAMES = (
    "source-clock",
    "freshness",
    "rss_kb",
    "fd",
    "cpu_percent",
    "ttfb_ms",
    "bytes",
    "media-bitrate",
    "scaling",
    "scaling-throughput",
    "scaling-errors",
    "first-frame",
    "media-latency",
    "cluster-recovery",
    "frame-pauses",
)


def data_file(directory, name):
    path = Path(directory) / "data" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def existing_data(directory, name):
    path = Path(directory) / "data" / name
    return path if path.exists() else Path(directory) / name


def prepare_report(directory):
    for name in ("data", "logs", "svg", "runtime", "media", "assets"):
        (Path(directory) / name).mkdir(parents=True, exist_ok=True)


def organize_report(directory):
    """Move only known completed-run artifacts; never overwrite a conflict."""
    root = Path(directory)
    completed = any(
        (root / name).exists()
        for name in (
            "results.json",
            "selftest.json",
            "catalog-selftest.json",
            "doctor.json",
        )
    )
    moves = []
    if completed:
        mapping = {name: "data/" + name for name in DATA_FILES}
        mapping.update({name + ".svg": "svg/" + name + ".svg" for name in SVG_NAMES})
        mapping.update(
            {name: "logs/" + name for name in ("fanout.log", "agent-main.log")}
        )
        mapping.update(
            {name + ".ts": "media/" + name + ".ts" for name in ("normal", "freeze")}
        )
        mapping["origin/source-events.jsonl"] = "logs/source-events.jsonl"
        mapping.update(
            {
                name: "runtime/" + name
                for name in ("origin", "daemon", "uninstalled-main.json")
            }
        )
        moves = [
            (root / old, root / new)
            for old, new in mapping.items()
            if (root / old).exists()
        ]
        for source, target in moves:
            if target.exists():
                raise FileExistsError(
                    f"report migration conflict: {source} -> {target}"
                )
    prepare_report(root)
    for source, target in moves:
        target.parent.mkdir(parents=True, exist_ok=True)
        source.rename(target)


def paint(value, status, stream=None):
    stream = stream or sys.stdout
    enabled = "NO_COLOR" not in os.environ and (
        os.environ.get("FORCE_COLOR", "0") != "0"
        or (stream.isatty() and os.environ.get("TERM") != "dumb")
    )
    code = {"PASS": "32", "FAIL": "31", "WARN": "33", "BLOCKED": "33", "N/A": "90"}
    return f'\033[{code.get(status, "36")}m{value}\033[0m' if enabled else value


def emit(status, message, stream=None):
    stream = stream or sys.stdout
    print(f"{paint(status, status, stream)} {message}", file=stream, flush=True)


def diagnostics(value):
    if isinstance(value, dict):
        for key, item in value.items():
            if key in ("decode_error", "raw_decode_error") and item and not (key == "raw_decode_error" and value.get("decode_class") == "capture_boundary"):
                yield str(item)
            elif isinstance(item, (dict, list)):
                yield from diagnostics(item)
    elif isinstance(value, list):
        for item in value:
            yield from diagnostics(item)


def compact(value):
    if isinstance(value, dict):
        return {
            key: (
                f"{len(str(item).splitlines())} diagnostic lines"
                if key in ("decode_error", "raw_decode_error") and item
                else compact(item)
            )
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [compact(item) for item in value]
    return value


def measurement(value):
    """The primary result in human units; raw fields remain available separately."""
    if isinstance(value, dict):
        if "during" in value and "after" in value:
            return "Fault checked; recovery: " + measurement(value["after"])
        if "first" in value and "second" in value:
            return "First connection: " + measurement(value["first"]) + " Reconnect: " + measurement(value["second"])
        if "sessions" in value:
            return f"{value['clients']} concurrent clients; upstream connections: {value['source_connections']}. Each session was checked and its UUID removed after close."
        if "segments_checked" in value:
            return f"Playlist and new segments checked for {value['sample_seconds']:.1f} s; decoded segments: {value['segments_checked']}."
    if not isinstance(value, dict) or "sample_seconds" not in value or "bytes" not in value:
        return ""
    seconds = value["sample_seconds"]
    requested = value.get("capture_budget_s", value.get("requested_seconds", seconds))
    rate = value["bytes"] * 8 / max(seconds, 0.001) / 1e6
    result = f"Received {seconds:.1f} / {requested:g} s; {value['bytes'] / 1048576:.1f} MiB; {rate:.2f} Mbit/s; control frames: {value.get('decoded_frames', 0)}."
    if value.get("first_frame_ms") is not None:
        result += f" First frame: {value['first_frame_ms']:.0f} ms."
    if "max_fresh_gap_s" in value:
        result += f" Maximum fresh-frame gap: {value['max_fresh_gap_s']:.2f} s (limit {value.get('max_gap_limit_s', 3):g} s)."
    if "max_media_freeze_s" in value:
        result += f" Unchanged picture in media time: {value['max_media_freeze_s']:.2f} s."
    if "end_reason" in value:
        reason = {"duration": "requested interval completed", "eof": "server closed the connection early",
                  "byte_limit": "recording size limit reached", "read_timeout": "no data: read timeout",
                  "decoder_closed": "measurement decoder exited"}.get(value["end_reason"], value["end_reason"])
        result += f" End: {reason}."
    if value.get("decode_error"):
        result += " Damage in the complete video interval."
    if not value.get("connection_released", True):
        result += " UUID remains in /connections after the client closed."
    return result


def scenario_line(row, directory):
    detail = row.get("reason", row.get("detail", ""))
    display = (
        detail
        if isinstance(detail, str)
        else measurement(detail) or json.dumps(compact(detail), ensure_ascii=False)
    )
    emit(row["status"], f'{row["id"]}: {display}')
    warnings = list(diagnostics(row.get("detail")))
    if warnings:
        excerpt = warnings[0].strip().splitlines()[-1][:160]
        prefix = "capture boundary; complete video interval is clean; " if isinstance(detail, dict) and detail.get("decode_class") == "capture_boundary" else ""
        emit(
            "WARN",
            f'{row["id"]}: {prefix}{excerpt}; diagnostics: {data_file(directory, "results.json")}',
        )


def console_summary(results, directory):
    counts = {
        status: sum(row["status"] == status for row in results)
        for status in ("PASS", "FAIL", "BLOCKED", "N/A")
    }
    print(
        "summary: "
        + ", ".join(
            paint(f"{status}={count}", status if count else "N/A")
            for status, count in counts.items()
        ),
        flush=True,
    )
    failed = [row["id"] for row in results if row["status"] == "FAIL"]
    if failed:
        emit("FAIL", "failed scenarios: " + ", ".join(failed))
    warned = sum(bool(list(diagnostics(row.get("detail")))) for row in results)
    if warned:
        emit(
            "WARN",
            f"decoder diagnostics in {warned} scenarios; complete video intervals and capture boundaries are reported separately",
        )
    print(
        f'artifacts: {directory}\nreport: {Path(directory) / "charts.html"}', flush=True
    )
