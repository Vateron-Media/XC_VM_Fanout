#!/usr/bin/env python3
"""Local, direct-socket fanout bench. Requires Python 3, ffmpeg and ffprobe."""

import argparse
import concurrent.futures
import http.client
import http.server
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import platform
import statistics
import hashlib
import queue
import uuid
from fractions import Fraction
from stream_probe import FrameProbe, PROCESSES, PROCESS_LOCK
from stream_source import StreamSource
from hls_faults import HLSFaults, HLS_MODES
from bench_output import (
    data_file,
    existing_data,
    prepare_report,
    emit,
    scenario_line,
    console_summary,
)

PROFILES = {
    "control": (640, 360, 25, 25, True),
    "high": (1920, 1080, 25, 50, True),
    "silent": (1280, 720, 25, 100, False),
}
VIDEO_KBPS = {"control": 1500, "high": 6000, "silent": 3000}
THRESHOLDS = json.loads((Path(__file__).parent / "bench_thresholds.json").read_text())
ARTIFACT_LOCK = threading.Lock()

MODES = ("normal", "freeze", "pause", "drop", "corrupt")
SCENARIOS = {
    "direct_ts": "Continuous TS, one connection for the entire duration",
    "reconnect": "Two separate continuous sessions, each checked for the entire duration",
    "hls_output": "Poll playlists and decode new segments for the entire duration",
    "hls_ts_input": "HLS/TS input to continuous TS output",
    "hls_fmp4_input": "HLS/fMP4 input to continuous TS output",
    "second_stream": "Continuous high-bitrate 1080p output",
    "parallel_clients": "Concurrent long-lived sessions on one source",
    "freeze_and_recover": "Frozen picture at live HTTP, then fresh recovery",
    "idle_stop_restart": "On-demand idle stop and a fresh new session",
    "graceful_restart": "SIGTERM, restart and fresh output",
    "hard_restart": "SIGKILL, restart and fresh output",
    "source_pause": "Source pause, independent control and recovery",
    "source_drop": "Source disconnect, independent control and recovery",
    "source_corrupt": "Damaged source, independent control and recovery",
    "load": "One continuous session per client at each load step",
    "soak": "Repeated minute-or-longer sessions, faults and reconnects",
    "negative_stale_frame": "Intentional failure: frozen picture with a live connection",
    "agent_main_unconfigured": "MAIN agent without identity must answer 503",
    "cluster_registration": "BLOCKED: enrolled XC_VM MAIN is required",
}
SCENARIOS.update({f"hls_{fmt}_{mode}": f"HLS {fmt}: {mode}, isolation and recovery"
                  for fmt in ("ts", "fmp4") for mode in HLS_MODES[1:]})


def terminate(process):
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=3)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def terminate_tree(process, hard=False):
    # Only for children launched here with start_new_session=True.
    if process is None:
        return
    try:
        os.killpg(process.pid, signal.SIGKILL if hard else signal.SIGTERM)
    except ProcessLookupError:
        pass
    terminate(process)
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def fresh(value):
    return (
        value["decoded_frames"] >= 5
        and value["tail_unique_frames"] >= 3
        and not value.get("decode_error")
        and value.get("capture_complete", True)
        and value.get("max_fresh_gap_s", 0) <= value.get("max_gap_limit_s", THRESHOLDS["max_fresh_gap_s"])
        and value.get("max_media_freeze_s", 0) <= value.get("max_gap_limit_s", THRESHOLDS["max_fresh_gap_s"])
        and not value.get("timing_error")
        and value.get("live_decoder_exit", 0) == 0
        and value.get("live_decoded_frames", 1) > 0
        and ("first_frame_ms" not in value or value["first_frame_ms"] is not None
             and value["first_frame_ms"] <= THRESHOLDS["max_first_frame_s"] * 1000)
        and value.get("connection_released", True)
    )


def failure_reason(value):
    reasons = []
    if not value.get("capture_complete", True):
        reasons.append(f"{value.get('end_reason')}: {value.get('sample_seconds', 0):.1f}/{value.get('capture_budget_s', 0):g}s received")
    for key in ("decode_error", "timing_error", "error"):
        if value.get(key):
            reasons.append(f"{key}: {str(value[key]).splitlines()[-1][:180]}")
    for key in ("max_fresh_gap_s", "max_media_freeze_s"):
        if value.get(key, 0) > value.get("max_gap_limit_s", THRESHOLDS["max_fresh_gap_s"]):
            reasons.append(f"{key}={value[key]:.2f}s exceeds {value.get('max_gap_limit_s', THRESHOLDS['max_fresh_gap_s']):g}s")
    if not value.get("connection_released", True):
        reasons.append("uuid remains in /connections after client close")
    if value.get("first_frame_ms") is not None and value["first_frame_ms"] > THRESHOLDS["max_first_frame_s"] * 1000:
        reasons.append(f"first frame {value['first_frame_ms']:.0f}ms exceeds startup limit")
    return "; ".join(reasons) or f"decoded={value.get('decoded_frames', 0)}, tail unique={value.get('tail_unique_frames', 0)}, live decoder exit={value.get('live_decoder_exit')}"


def environment():
    def output(args):
        try:
            return subprocess.run(
                args, capture_output=True, text=True, timeout=5
            ).stdout.strip()
        except (OSError, subprocess.TimeoutExpired) as exc:
            return str(exc)

    return {
        "commit": output(["git", "rev-parse", "HEAD"]),
        "host": platform.platform(),
        "python": platform.python_version(),
        "ffmpeg": output(["ffmpeg", "-version"]).splitlines()[0],
        "go": shutil.which("go"),
        "go_version": output(["go", "version"]) if shutil.which("go") else None,
        "cpu_count": os.cpu_count(),
    }


def doctor(args):
    """Record actual host restrictions before trying a media profile."""
    out = Path(args.out)
    prepare_report(out)
    rows = []
    for family, label in ((socket.AF_INET, "tcp"), (socket.AF_UNIX, "unix")):
        try:
            with tempfile.TemporaryDirectory(prefix="fanout-doctor-") as tmp:
                with socket.socket(family) as sock:
                    sock.bind(
                        ("127.0.0.1", 0) if family == socket.AF_INET else tmp + "/s"
                    )
                    sock.listen()
            rows.append({"id": label, "status": "PASS"})
        except OSError as exc:
            rows.append({"id": label, "status": "BLOCKED", "reason": str(exc)})
    for name in ("fanout", "agent", "node"):
        binary = Path("dist") / f"xc_{name}-linux-amd64"
        if not binary.exists():
            rows.append({"id": name, "status": "BLOCKED", "reason": "binary absent"})
            continue
        version = subprocess.run(
            [str(binary.resolve()), "version" if name == "agent" else "-version"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        rows.append(
            {
                "id": name,
                "status": "PASS" if version.returncode == 0 else "FAIL",
                "version": version.stdout.strip(),
                "sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            }
        )
    write_json(
        data_file(out, "doctor.json"), {"environment": environment(), "results": rows}
    )
    for row in rows:
        emit(row["status"], f'{row["id"]}: {row.get("reason", row.get("version", ""))}')
    return (
        2
        if any(r["status"] == "BLOCKED" for r in rows)
        else int(any(r["status"] == "FAIL" for r in rows))
    )


def selftest(args):
    """Exercise the shared content detector without a network or daemon."""
    out = Path(args.out)
    prepare_report(out)
    rows = []
    for mode in ("normal", "freeze"):
        cmd = media_command("control", mode, "ts")
        cmd[-3:-3] = ["-t", "4"]
        p = subprocess.run(cmd, capture_output=True, timeout=15)
        hashes, error = decode(p.stdout, strict=True)
        value = {
            "decoded_frames": len(hashes),
            "tail_unique_frames": len(set(hashes[-5:])),
            "decode_error": error,
        }
        passed = (
            p.returncode == 0 and not error and bool(hashes) and fresh(value) == (mode == "normal")
        )
        rows.append(
            {
                "id": mode,
                "status": "PASS" if passed else "FAIL",
                "observation": value,
                "accepted_as_fresh": fresh(value),
                "frame_hashes": hashes,
                "stderr": error,
            }
        )
        (out / "media" / f"{mode}.ts").write_bytes(p.stdout)
    negative = None
    if args.negative:
        negative = {
            "id": "negative_stale_frame",
            "status": "FAIL" if not fresh(rows[-1]["observation"]) else "PASS",
            "reason": "intentional negative control: stale or undecodable media",
        }
    write_json(
        data_file(out, "selftest.json"),
        {
            "environment": environment(),
            "scope": "offline detector only",
            "results": rows,
            "negative_control": negative,
        },
    )
    plot(out)
    for row in rows:
        emit(row["status"], f'{row["id"]}: {row["observation"]}')
    if args.negative:
        # Same predicate as live(): a frozen picture must fail even with valid TS.
        emit(negative["status"], f'{negative["id"]}: {negative["reason"]}')
        return int(negative["status"] == "FAIL")
    return int(any(r["status"] == "FAIL" for r in rows))


def now():
    return time.time()


def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


class Origin(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, directory, events=None):
        super().__init__(address, OriginHandler)
        self.directory = Path(directory)
        self.modes = {key: "normal" for key in PROFILES}
        self.lock = threading.Lock()
        self.active = 0
        self.total = 0
        self.children = set()
        self.channels = {}
        self.hls_faults = HLSFaults(self.directory)
        self.writers = []
        self.stop_event = threading.Event()
        self.closed = False
        self.close_done = threading.Event()
        self.events = Path(events) if events else self.directory / "source-events.jsonl"
        self.events.parent.mkdir(parents=True, exist_ok=True)
        self.directory.mkdir(parents=True, exist_ok=True)

    def event(self, kind, **fields):
        with self.lock:
            if self.events.exists() and self.events.stat().st_size > 10_000_000:
                lines = self.events.read_bytes()[-5_000_000:].split(b"\n")[1:]
                self.events.write_bytes(b"\n".join(lines) + b"\n")
            with self.events.open("a") as f:
                f.write(json.dumps({"time": now(), "kind": kind, **fields}) + "\n")

    def start_hls(self):
        for profile in PROFILES:
            channel = StreamSource(
                lambda mode, profile=profile: media_command(profile, mode, "ts"),
                lambda kind, profile=profile, **fields: self.event(
                    kind, profile=profile, **fields
                ),
                mode=lambda profile=profile: self.modes[profile],
            )
            self.channels[profile] = channel
            channel.start()
        for fmt in ("ts", "fmp4"):
            path = self.directory / fmt
            path.mkdir(exist_ok=True)
            args = media_command("control", "normal", "hls", path / "index.m3u8", fmt)
            self.writers.append(
                subprocess.Popen(
                    args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
                )
            )

    def close_origin(self):
        if self.closed:
            self.close_done.wait(timeout=10)
            return
        self.closed = True
        self.stop_event.set()
        if getattr(self, "serving_thread", None) and self.serving_thread.is_alive():
            self.shutdown()
        for channel in self.channels.values():
            channel.close()
        with self.lock:
            children = list(self.children) + self.writers
        for p in children:
            p.terminate()
        for p in children:
            try:
                p.wait(timeout=2)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        self.server_close()
        self.close_done.set()


def media_command(profile, mode, output, path=None, segment_type="ts"):
    width, height, fps, gop, audio = PROFILES[profile]
    stream_id = "hls_" + segment_type if output == "hls" else profile
    if mode == "freeze":
        video = f"color=c=blue:s={width}x{height}:r={fps}"
        label = (
            f"drawtext=text='{stream_id} frozen':x=8:y=8:fontsize=20:fontcolor=white"
        )
    else:
        video = f"testsrc2=s={width}x{height}:r={fps}"
        label = f"drawtext=text='{stream_id} frame %{{n}}':x=8:y=8:fontsize=20:fontcolor=white"
    args = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel",
        "error",
        "-nostdin",
        "-re",
        "-f",
        "lavfi",
        "-i",
        video,
    ]
    if audio:
        frequency = 440 if profile == "high" else 880
        args += [
            "-re",
            "-f",
            "lavfi",
            "-i",
            f"sine=frequency={frequency}:sample_rate=48000",
        ]
    args += [
        "-vf",
        label,
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-tune",
        "zerolatency",
        "-g",
        str(gop),
        "-pix_fmt",
        "yuv420p",
        "-b:v",
        f"{VIDEO_KBPS[profile]}k",
        "-minrate", f"{VIDEO_KBPS[profile]}k",
        "-maxrate", f"{VIDEO_KBPS[profile]}k",
        "-bufsize", f"{VIDEO_KBPS[profile] * 2}k",
        "-x264-params", "nal-hrd=cbr:repeat-headers=1:scenecut=0",
        "-threads", "2",
    ]
    if audio:
        args += ["-c:a", "aac", "-b:a", "128k"]
    if output == "hls":
        args += [
            "-f",
            "hls",
            "-hls_time",
            "2",
            "-hls_list_size",
            "5",
            "-hls_flags",
            "delete_segments+omit_endlist",
            "-hls_segment_type",
            "mpegts" if segment_type == "ts" else segment_type,
            "-hls_segment_filename",
            str(
                path.parent
                / ("seg_%06d.m4s" if segment_type == "fmp4" else "seg_%06d.ts")
            ),
            str(path),
        ]
    else:
        args += ["-f", "mpegts", "pipe:1"]
    return args


class OriginHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, value, code=200):
        data = json.dumps(value).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        o = self.server
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path == "/healthz":
            ready = (
                len(o.channels) == len(PROFILES)
                and all(
                    c.stats()["blocks"] > 0 and c.stats()["running"]
                    for c in o.channels.values()
                )
                and len(o.writers) == 2
                and all(p.poll() is None for p in o.writers)
                and all(
                    (o.directory / fmt / "index.m3u8").exists()
                    for fmt in ("ts", "fmp4")
                )
            )
            return self.reply({"ok": ready}, 200 if ready else 503)
        if parsed.path == "/catalog":
            base = f"http://127.0.0.1:{o.server_port}"
            return self.reply(
                {
                    "streams": {
                        k: {
                            "url": base + "/ts/" + k,
                            "size": f"{v[0]}x{v[1]}",
                            "fps": v[2],
                            "gop": v[3],
                            "audio": v[4],
                            "mode": o.modes[k],
                            "container": "MPEG-TS",
                            "video": "H.264",
                            "audio_codec": "AAC" if v[4] else None,
                            "video_bitrate": f"{VIDEO_KBPS[k]}k",
                            "audio_bitrate": "128k" if v[4] else None,
                            "encoder": "libx264 ultrafast zerolatency yuv420p",
                            "faults": list(MODES),
                        }
                        for k, v in PROFILES.items()
                    },
                    "hls_ts": {
                        "url": base + "/hls/ts/index.m3u8",
                        "container": "MPEG-TS",
                        "video": "H.264",
                        "audio": "AAC",
                        "faults": HLS_MODES,
                    },
                    "hls_fmp4": {
                        "url": base + "/hls/fmp4/index.m3u8",
                        "container": "fMP4",
                        "video": "H.264",
                        "audio": "AAC",
                        "faults": HLS_MODES,
                    },
                }
            )
        if parsed.path == "/stats":
            return self.reply(
                {
                    "ts_active": o.active,
                    "ts_total": o.total,
                    "modes": o.modes,
                    "encoders": {k: c.stats() for k, c in o.channels.items()},
                    "hls": o.hls_faults.stats(),
                }
            )
        if parsed.path.startswith("/hls/"):
            parts = parsed.path.split("/")
            if (
                len(parts) != 4
                or parts[2] not in ("ts", "fmp4")
                or parts[3] != Path(parts[3]).name
            ):
                return self.send_error(404)
            path = o.directory / parts[2] / parts[3]
            try:
                data = o.hls_faults.read(parts[2], parts[3])
            except OSError:
                return self.send_error(404)
            self.send_response(200)
            mime = {
                ".m3u8": "application/vnd.apple.mpegurl",
                ".m4s": "video/iso.segment",
                ".mp4": "video/mp4",
            }.get(path.suffix, "video/mp2t")
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            return self.wfile.write(data)
        if not parsed.path.startswith("/ts/"):
            return self.send_error(404)
        profile = parsed.path.removeprefix("/ts/")
        if profile not in PROFILES:
            return self.send_error(404)
        self.send_response(200)
        self.send_header("Content-Type", "video/mp2t")
        self.end_headers()
        with o.lock:
            o.active += 1
            o.total += 1
        o.event("connect", profile=profile)
        channel = o.channels[profile]
        reader = channel.subscribe()
        self.connection.settimeout(3)
        try:
            while not o.stop_event.is_set():
                if o.modes[profile] == "drop":
                    return
                try:
                    data = reader.get(timeout=1)
                except queue.Empty:
                    continue
                if data is None:
                    return
                self.wfile.write(data)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, socket.timeout):
            pass
        finally:
            channel.unsubscribe(reader)
            with o.lock:
                o.active -= 1
            o.event("disconnect", profile=profile)

    def do_POST(self):
        o = self.server
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path == "/shutdown":
            self.reply({"ok": True})
            threading.Thread(target=o.close_origin, daemon=True).start()
            return
        if not parsed.path.startswith("/fault/"):
            return self.send_error(404)
        profile = parsed.path.removeprefix("/fault/")
        mode = urllib.parse.parse_qs(parsed.query).get("mode", [""])[0]
        if profile in ("hls_ts", "hls_fmp4"):
            try:
                o.hls_faults.set("ts" if profile == "hls_ts" else "fmp4", mode)
            except (ValueError, OSError) as exc:
                return self.reply({"error": str(exc)}, 400)
            o.event("fault", profile=profile, mode=mode)
            return self.reply({"profile": profile, "mode": mode, "time": now()})
        if profile not in PROFILES or mode not in MODES:
            return self.reply({"error": "unknown profile or mode"}, 400)
        o.modes[profile] = mode
        o.event("fault", profile=profile, mode=mode)
        self.reply({"profile": profile, "mode": mode, "time": now()})


class UnixConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout=10):
        super().__init__("localhost", timeout=timeout)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def request(sock, method, path, body=None, timeout=10):
    c = UnixConnection(sock, timeout)
    c.request(
        method,
        path,
        body=json.dumps(body) if body is not None else None,
        headers={"Content-Type": "application/json"} if body is not None else {},
    )
    response = c.getresponse()
    return c, response


def diagnostic_text(data):
    text = data.decode(errors="replace") if isinstance(data, bytes) else str(data or "")
    lines = text.splitlines()
    return ("[earlier diagnostics omitted]\n" if len(lines) > 40 else "") + "\n".join(
        lines[-40:]
    )


def decode(data, strict=False, stats=None):
    command = (
        [
            "ffmpeg",
            "-nostdin",
            "-hide_banner",
            "-loglevel",
            "error",
            "-threads", "2",
        ]
        + (["-xerror"] if strict else [])
        + [
            "-i",
            str(data) if isinstance(data, Path) else "pipe:0",
            "-map",
            "0:v:0",
            "-vf",
            "fps=2,scale=160:-1",
            "-f",
            "framemd5",
            "pipe:1",
        ]
    )
    try:
        p = subprocess.run(command, input=None if isinstance(data, Path) else data, capture_output=True, timeout=60)
    except subprocess.TimeoutExpired as exc:
        return [], "FFmpeg decode timeout (60s): " + diagnostic_text(exc.stderr)
    hashes = [
        line.rsplit(",", 1)[-1].strip()
        for line in p.stdout.decode(errors="replace").splitlines()
        if line and not line.startswith("#")
    ]
    if stats is not None:
        base, previous, changed_at, longest = 0, None, 0, 0
        for line in p.stdout.decode(errors="replace").splitlines():
            if line.startswith("#tb 0:"):
                base = float(Fraction(line.split(":", 1)[1].strip()))
            elif line and not line.startswith("#"):
                fields = line.split(",")
                if len(fields) != 6:
                    continue
                pts, digest = int(fields[2]) * base, fields[-1].strip()
                if previous is None or digest != previous:
                    changed_at, previous = pts, digest
                longest = max(longest, pts - changed_at)
        stats["max_media_freeze_s"] = longest
    error = diagnostic_text(p.stderr)
    if p.returncode:
        error = f"FFmpeg exit {p.returncode}: " + error
    return hashes, error


def decode_capture(data, complete_path=None):
    """Strictly decode the complete interval; retain the unmodified recording."""
    with tempfile.TemporaryDirectory(prefix="fanout-video-") as temporary:
        raw = data if isinstance(data, Path) else Path(temporary) / "raw.ts"
        if complete_path is not None and Path(complete_path).resolve() == raw.resolve():
            raise ValueError("complete-video output must not overwrite the raw recording")
        if not isinstance(data, Path):
            raw.write_bytes(data)
        raw_hashes, raw_error = decode(raw)
        result = {"decode_error": "", "raw_decode_error": raw_error,
                  "raw_decoded_frames": len(raw_hashes), "decode_class": "insufficient_video"}
        try:
            probe = subprocess.run(
                ["ffprobe", "-v", "error", "-select_streams", "v:0",
                 "-show_packets", "-show_programs", "-show_entries",
                 "program=pmt_pid:stream=id:packet=pos,flags,pts_time", "-of", "json", str(raw)],
                capture_output=True, timeout=60)
            if probe.returncode:
                raise ValueError("FFprobe failed: " + diagnostic_text(probe.stderr))
            parsed = json.loads(probe.stdout)
            packets = [p for p in parsed.get("packets", []) if str(p.get("pos", "")).isdigit()]
            keys = [int(p["pos"]) for p in packets if "K" in p.get("flags", "")]
            if not keys or len(packets) < 2:
                raise ValueError("no complete video interval after a keyframe")
            start, end = keys[0], max(int(p["pos"]) for p in packets)
            if end <= start or start % 188 or end % 188:
                raise ValueError("no complete 188-byte MPEG-TS video interval")
            table_pids = {0} | {int(p["pmt_pid"]) for p in parsed.get("programs", []) if "pmt_pid" in p}
            window = Path(temporary) / "complete.ts"
            header_bytes = 0
            with raw.open("rb") as source, window.open("wb") as target:
                for offset in range(0, start, 188):
                    packet = source.read(188)
                    if len(packet) == 188 and packet[0] == 0x47 and ((packet[1] & 31) << 8 | packet[2]) in table_pids:
                        target.write(packet)
                        header_bytes += 188
                source.seek(start)
                remaining = end - start
                while remaining:
                    block = source.read(min(1024 * 1024, remaining))
                    if not block:
                        raise ValueError("recording ended while extracting the complete interval")
                    target.write(block)
                    remaining -= len(block)
            pts = [float(p["pts_time"]) for p in packets
                   if start <= int(p["pos"]) < end and "pts_time" in p]
            deltas = [b - a for a, b in zip(pts, pts[1:])]
            largest_gap = max(deltas, default=0)
            backsteps = sum(d < -THRESHOLDS["max_video_pts_backstep_s"] for d in deltas)
            result.update(video_pts_span_s=pts[-1] - pts[0] if pts else 0,
                          max_video_pts_gap_s=largest_gap, video_pts_backsteps=backsteps,
                          video_packets_checked=len(pts),
                          timing_error=("video PTS discontinuity" if backsteps or largest_gap > THRESHOLDS["max_video_pts_gap_s"] else ""),
                          video_validation={"video_start_offset": start,
                                            "discarded_start_bytes": start - header_bytes,
                                            "discarded_end_bytes": raw.stat().st_size - end,
                                            "validated_bytes": window.stat().st_size})
        except (ValueError, KeyError, subprocess.TimeoutExpired) as exc:
            result["decode_error"] = "Cannot validate complete video: " + str(exc)
            return [], result
        hashes, error = decode(window, strict=True, stats=result)
        if complete_path is not None:
            shutil.copyfile(window, complete_path)
        result.update(decode_error=error,
                      decode_class="core_error" if error else "capture_boundary" if raw_error else "clean")
        return hashes, result


def file_sha256(path):
    checksum = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            checksum.update(block)
    return checksum.hexdigest()


def check_capture(args):
    """Replay a saved recording; this makes no live-session claim."""
    source, out = Path(args.input).resolve(), Path(args.out)
    complete = out / "media" / "complete.ts"
    try:
        if not source.is_file():
            raise ValueError(f"capture is not a file: {source}")
        if source in (complete.resolve(), (out / "data/capture-check.json").resolve()):
            raise ValueError("output must not overwrite the input recording")
        complete.parent.mkdir(parents=True, exist_ok=True)
        # A failed/incomplete recheck must not leave the previous successful export.
        complete.unlink(missing_ok=True)
        hashes, detail = decode_capture(source, complete)
        value = {"decoded_frames": len(hashes), "unique_frames": len(set(hashes)),
                 "tail_unique_frames": len(set(hashes[-5:])), **detail}
        value.update(status="PASS" if fresh(value) else "FAIL", input=str(source),
                     input_sha256=file_sha256(source), thresholds=THRESHOLDS,
                     scope="offline video integrity, PTS and content; no live timing, source identity or daemon readiness check",
                     environment=environment())
        if complete.exists():
            value["video_validation"].update(artifact="media/complete.ts", sha256=file_sha256(complete))
        write_json(data_file(out, "capture-check.json"), value)
        emit(value["status"], f"capture-video: {len(hashes)} control frames; class={value['decode_class']}; artifacts: {out}")
        if value["status"] == "FAIL":
            emit("FAIL", failure_reason(value))
        elif value["raw_decode_error"]:
            print("Raw recording has boundary diagnostics; the complete video interval passed strict decoding.")
        return int(value["status"] == "FAIL")
    except (OSError, ValueError) as exc:
        emit("BLOCKED", f"check-capture: {exc}", sys.stderr)
        return 2


def capture(sock, path, seconds=60, artifact_dir=None, record=None):
    session_id = uuid.uuid4().hex[:12]
    callback = record

    def record(**fields):
        if callback:
            callback(session_id=session_id, **fields)

    requested_seconds = seconds
    name = urllib.parse.urlsplit(path).path.rsplit("/", 1)[-1]
    if path.startswith("/live/") and "c" not in urllib.parse.parse_qs(urllib.parse.urlsplit(path).query):
        path += ("&" if "?" in path else "?") + "c=" + session_id
    profile = name if name in PROFILES else "control"
    _, _, fps, gop, _ = PROFILES[profile]
    seconds = max(seconds, gop / fps + 3)
    started = time.monotonic()
    wall_started = now()
    connection, response = request(sock, "GET", path, timeout=min(seconds + 6, 9))
    if response.status != 200:
        connection.close()
        raise RuntimeError(f"GET {path}: HTTP {response.status}")
    ttfb, size, reason = None, 0, "duration"
    transfer_at, transfer_bytes = started, 0
    probe = None
    limit = int(THRESHOLDS["max_capture_mib"] * 1024 * 1024)
    # Spool to disk: memory does not grow with duration, bitrate or client count.
    with tempfile.TemporaryDirectory(prefix="fanout-capture-") as temporary:
        raw = Path(temporary) / "capture.ts"
        try:
            probe = FrameProbe(started, record)
            with raw.open("wb") as target:
                while time.monotonic() < started + seconds:
                    if getattr(connection, "sock", None) is not None:
                        connection.sock.settimeout(min(9, max(0.001, started + seconds - time.monotonic())))
                    chunk = response.read1(min(65536, limit - size))
                    if not chunk:
                        reason = "duration" if time.monotonic() >= started + seconds else "eof"
                        break
                    if ttfb is None:
                        ttfb = (time.monotonic() - started) * 1000
                    target.write(chunk)
                    size += len(chunk)
                    stamp = time.monotonic()
                    if record and stamp - transfer_at >= 1:
                        record(kind="transfer", bytes=size - transfer_bytes,
                               interval_s=stamp - transfer_at,
                               output_mbps=(size - transfer_bytes) * 8 / (stamp - transfer_at) / 1e6)
                        transfer_at, transfer_bytes = stamp, size
                    probe.write(chunk)
                    if size >= limit:
                        reason = "byte_limit"
                        break
        except socket.timeout:
            reason = "duration" if time.monotonic() >= started + seconds else "read_timeout"
        except BrokenPipeError:
            reason = "decoder_closed"
        finally:
            connection.close()
            ended = time.monotonic()
            live_stats = probe.finish(ended) if probe else {}
        received_seconds = ended - started
        complete = Path(temporary) / "complete.ts"
        hashes, diagnostics = decode_capture(raw, complete)
        value = {"bytes": size, "ttfb_ms": ttfb, "sample_seconds": received_seconds,
                 "session_id": session_id,
                 "sample_started_at": wall_started, "sample_ended_at": wall_started + received_seconds,
                 "requested_seconds": requested_seconds, "capture_budget_s": seconds,
                 "capture_complete": reason == "duration" and received_seconds >= seconds,
                 "end_reason": reason, "source_profile": profile,
                 "decoded_frames": len(hashes), "unique_frames": len(set(hashes)),
                 "tail_unique_frames": len(set(hashes[-5:])),
                 "max_gap_limit_s": THRESHOLDS["max_fresh_gap_s"],
                 **live_stats, **diagnostics}
        if artifact_dir is not None and (value["raw_decode_error"] or not fresh(value)):
            relative = Path("media") / (name + "-latest.ts")
            target = Path(artifact_dir) / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            with ARTIFACT_LOCK, tempfile.TemporaryDirectory(dir=target.parent, prefix=".capture-") as staged:
                staging = Path(staged) / "sample.ts"
                shutil.copyfile(raw, staging)
                digest = file_sha256(staging)
                os.replace(staging, target)
                replay = target.with_name(name + "-complete.ts")
                if complete.exists():
                    shutil.copyfile(complete, staging)
                    replay_digest = file_sha256(staging)
                    os.replace(staging, replay)
                    value["video_validation"].update(artifact=str(Path("media") / replay.name), sha256=replay_digest)
                else:
                    replay.unlink(missing_ok=True)
            value.update(capture_artifact=str(relative), capture_sha256=digest)
        return value


def wait(predicate, seconds=15):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            if predicate():
                return True
        except (OSError, ValueError, RuntimeError, http.client.HTTPException):
            pass
        time.sleep(0.2)
    return False


def capture_recovery(sock, name, seconds, record, artifact_dir, timeout=20):
    started = time.monotonic()
    attempts, last = 0, {}
    while time.monotonic() - started < timeout:
        attempts += 1
        try:
            last = capture(sock, "/live/" + name + "?prebuffer=0", min(seconds, 8), artifact_dir=artifact_dir)
        except (OSError, RuntimeError, http.client.HTTPException) as exc:
            last = {"error": str(exc)}
            record(kind="client_error", stream=name, phase="recovery", expected_recovery=True,
                   recovery_attempt=attempts, reason=str(exc))
        else:
            record(kind="client", stream=name, phase="recovery", expected_recovery=True,
                   recovery_attempt=attempts, **last)
            if fresh(last) and time.monotonic() - started <= timeout:
                if seconds > 8:
                    last = capture(sock, "/live/" + name + "?prebuffer=0", seconds, artifact_dir=artifact_dir,
                                   record=lambda **fields: record(stream=name, phase="verified_recovery", **fields))
                    record(kind="client", stream=name, phase="verified_recovery", **last)
                    if not fresh(last):
                        raise RuntimeError(f"{name}: recovery was not stable for {seconds}s: {failure_reason(last)}")
                return {**last, "recovery_attempts": attempts,
                        "recovery_observation_s": time.monotonic() - started}
        time.sleep(0.25)
    raise RuntimeError(f"{name}: no clean fresh recovery sample within {timeout}s: {failure_reason(last)}")


def check_hls(sock, record, seconds=0):
    started = time.monotonic()
    observations = []
    seen_frames, previous_sequence = set(), -1
    while True:
        value = check_hls_step(sock, record)
        latest = value.pop("last_frame_hashes")
        sequence = int(Path(value["segment"]).stem)
        if sequence <= previous_sequence or not set(latest).difference(seen_frames):
            raise RuntimeError("HLS repeated an old segment or old frames during the observation window")
        seen_frames.update(latest)
        previous_sequence = sequence
        observations.append(value)
        if time.monotonic() - started >= seconds:
            return {**observations[-1], "segments_checked": 2 * len(observations),
                    "frames": sum(row["frames"] for row in observations),
                    "sample_seconds": time.monotonic() - started}


def check_hls_step(sock, record):
    def fetch(path):
        c, r = request(sock, "GET", "/hls/control/" + path)
        try:
            return r.status, r.read()
        finally:
            c.close()

    def playlist():
        status, data = fetch("index.m3u8")
        text = data.decode(errors="replace")
        record(kind="hls_playlist", stream="control", status=status, playlist=text)
        names = [
            line.strip() for line in text.splitlines() if line.strip().endswith(".ts")
        ]
        return names if status == 200 else [], text, status

    numbers, text, status = [], "", None
    for _ in range(20):
        numbers, text, status = playlist()
        if numbers:
            break
        time.sleep(0.5)
    if not numbers:
        raise RuntimeError(f"no HLS segments in playlist: HTTP {status}, {text!r}")
    first_name = numbers[-1]
    first_status, first_data = fetch(first_name)
    if first_status != 200:
        raise RuntimeError(f"HLS segment {first_name}: HTTP {first_status}")
    target = next(
        (
            float(line.split(":", 1)[1])
            for line in text.splitlines()
            if line.startswith("#EXT-X-TARGETDURATION:")
        ),
        2,
    )
    started = time.monotonic()
    timeout = max(6, target * 3)
    # HLS holds no ref; poll before grace=2 expires instead of idling for 3s.
    while time.monotonic() - started < timeout:
        time.sleep(0.5)
        numbers, text, status = playlist()
        if numbers and numbers[-1] != first_name:
            break
    else:
        raise RuntimeError(
            f"HLS playlist did not advance after {timeout:g} seconds: "
            f"first={first_name}, HTTP {status}, last={text!r}"
        )
    waited = time.monotonic() - started
    last_name = numbers[-1]
    last_status, last_data = fetch(last_name)
    if last_status != 200:
        raise RuntimeError(f"HLS segment {last_name}: HTTP {last_status}")
    decoded = []
    for name, data in ((first_name, first_data), (last_name, last_data)):
        hashes, error = decode(data, strict=True)
        record(
            kind="hls",
            stream="control",
            segment=name,
            bytes=len(data),
            decoded_frames=len(hashes),
            decode_error=error,
        )
        if not hashes or error:
            raise RuntimeError(f"HLS segment {name}, frames {len(hashes)}: {error}")
        decoded.append(hashes)
    if not set(decoded[1]).difference(decoded[0]):
        raise RuntimeError(
            f"HLS segments repeat old frames: {first_name} -> {last_name}"
        )
    return {
        "initial_segment": first_name,
        "segment": last_name,
        "frames": sum(map(len, decoded)),
        "last_frame_hashes": decoded[-1],
        "playlist_wait_s": waited,
    }


def plot(directory):
    from bench_plots import render

    return render(directory)


def summary(directory):
    rows = [
        json.loads(line)
        for line in existing_data(directory, "metrics.jsonl").read_text().splitlines()
    ]
    clients = [r for r in rows if r.get("kind") == "client"]
    values = sorted(r["ttfb_ms"] for r in clients if r.get("ttfb_ms") is not None)
    if not values:
        return {"client_samples": 0}
    return {
        "client_samples": len(values),
        "ttfb_p50_ms": statistics.median(values),
        "ttfb_p95_ms": values[max(0, int(0.95 * len(values) + 0.999999) - 1)],
        "decoded_frames": sum(r["decoded_frames"] for r in clients),
        "max_rss_kb": max(
            (r.get("rss_kb", 0) for r in rows if r.get("process") == "fanout"),
            default=0,
        ),
        "max_fd": max(
            (r.get("fd", 0) for r in rows if r.get("process") == "fanout"), default=0
        ),
    }


def run(args):
    out = Path(args.out or tempfile.mkdtemp(prefix="fanout-bench-"))
    prepare_report(out)
    if existing_data(out, "results.json").exists():
        emit("BLOCKED", f"output directory already contains results: {out}", sys.stderr)
        return 2
    write_json(
        data_file(out, "environment.json"),
        {
            **environment(),
            "profile": args.profile,
            "topology": args.topology,
            "clients": args.clients,
            "streams": args.streams,
            "duration_s": args.duration,
            "session_seconds": args.session_seconds,
            "steps": args.steps,
            "capture_policy": "continuous-session/live-decoder-v3",
            "scenarios": args.scenario,
            "selected_stream": args.stream,
            "source_profiles": {key: {"video": value, "kbps": VIDEO_KBPS[key]} for key, value in PROFILES.items()},
            "thresholds": THRESHOLDS,
        },
    )
    binary = Path(args.fanout_bin).resolve()
    if not binary.is_file():
        write_json(
            data_file(out, "results.json"),
            {
                "profile": args.profile,
                "topology": args.topology,
                "results": [
                    {
                        "id": "setup.binary",
                        "status": "BLOCKED",
                        "reason": str(binary) + " is absent",
                    }
                ],
            },
        )
        plot(out)
        emit("BLOCKED", f"setup.binary: {binary} is absent; artifacts: {out}")
        return 2
    try:
        origin = Origin(
            ("127.0.0.1", 0),
            out / "runtime" / "origin",
            out / "logs" / "source-events.jsonl",
        )
    except OSError as exc:
        write_json(
            data_file(out, "results.json"),
            {
                "profile": args.profile,
                "topology": args.topology,
                "results": [
                    {"id": "setup.socket", "status": "BLOCKED", "reason": str(exc)}
                ],
            },
        )
        plot(out)
        emit("BLOCKED", f"setup.socket: {exc}; artifacts: {out}")
        return 2
    thread = threading.Thread(target=origin.serve_forever, daemon=True)
    origin.serving_thread = thread
    thread.start()
    work = out / "runtime" / "daemon"
    work.mkdir(exist_ok=True)
    sock, ctl = str(work / "http.sock"), str(work / "control.sock")
    config = work / "config.json"
    write_json(
        config,
        {
            "hls_target_sec": 2,
            "hls_window": 4,
            "grace_sec": 2,
            "write_timeout_sec": 3,
            "viewer_idle_timeout_sec": 6,
        },
    )
    log = (out / "logs" / "fanout.log").open("w")
    daemon = None
    agent = None
    agent_log = (out / "logs" / "agent-main.log").open("w")
    results = []
    metrics = (data_file(out, "metrics.jsonl")).open("w")
    metrics_lock = threading.Lock()
    sampler_stop = threading.Event()
    sampler_thread = None
    cpu_previous = {}
    phase_context = {
        "phase": "warmup",
        "clients": args.clients,
        "streams": args.streams,
    }

    def record(**fields):
        with metrics_lock:
            if fields.get("kind") == "phase":
                phase_context.update(
                    {
                        k: fields[k]
                        for k in ("phase", "clients", "streams")
                        if k in fields
                    }
                )
            metrics.write(json.dumps({"time": now(), **phase_context, **fields}) + "\n")
            metrics.flush()

    def scenario(name, fn, required=True):
        group = "load" if name.startswith("load_") else "soak" if name.startswith("soak_") else name
        if args.scenario and name not in args.scenario and group not in args.scenario:
            return
        if group not in ("load", "soak"):
            record(kind="phase", phase=name)
        record(kind="scenario", scenario=name, event="begin")
        try:
            detail = fn()
            results.append({"id": name, "status": "PASS", "detail": detail})
        except Exception as exc:
            results.append(
                {
                    "id": name,
                    "status": "FAIL" if required else "BLOCKED",
                    "reason": str(exc),
                }
            )
        scenario_line(results[-1], out)
        record(kind="scenario", scenario=name, event="end", status=results[-1]["status"])

    def enabled(name, profiles):
        return name in args.scenario if args.scenario else args.profile in profiles

    def register(name, url):
        c, r = request(ctl, "PUT", "/streams/" + name, {"urls": [url]})
        status = r.status
        r.read()
        c.close()
        if status != 204:
            raise RuntimeError(f"register {name}: HTTP {status}")

    def sample_resource():
        with origin.lock:
            processes = [
                ("generator", p) for p in list(origin.children) + origin.writers
            ]
        processes += [("generator", c.process) for c in origin.channels.values()]
        processes += [("fanout", daemon), ("agent", agent), ("bench", os.getpid())]
        with PROCESS_LOCK:
            processes += [("client-decoder", p) for p in PROCESSES]
        for component, process in processes:
            if not process or (not isinstance(process, int) and process.poll() is not None):
                continue
            pid = process if isinstance(process, int) else process.pid
            try:
                status = Path(f"/proc/{pid}/status").read_text()
                rss = int(
                    next(
                        line.split()[1]
                        for line in status.splitlines()
                        if line.startswith("VmRSS:")
                    )
                )
                fd = len(list(Path(f"/proc/{pid}/fd").iterdir()))
                stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
                ticks = int(stat[11]) + int(stat[12])
                stamp = time.monotonic()
                previous = cpu_previous.get(pid)
                cpu = (
                    None
                    if previous is None
                    else 100
                    * (ticks - previous[1])
                    / os.sysconf("SC_CLK_TCK")
                    / max(stamp - previous[0], 0.001)
                )
                cpu_previous[pid] = stamp, ticks
                record(
                    kind="resource",
                    process=component,
                    pid=pid,
                    rss_kb=rss,
                    fd=fd,
                    cpu_percent=cpu,
                )
            except (OSError, ValueError, StopIteration):
                pass

    def sample_loop():
        while not sampler_stop.wait(1):
            sample_resource()

    session_seconds = args.session_seconds if args.profile in ("load", "soak") else args.duration

    def live(name, seconds=None, expect_fresh=True):
        try:
            value = capture(sock, "/live/" + name + "?prebuffer=0", session_seconds if seconds is None else seconds,
                            artifact_dir=out, record=lambda **r: record(stream=name, **r))
        except Exception as exc:
            record(kind="client_error", stream=name, reason=str(exc))
            raise
        value["connection_released"] = wait(lambda: value["session_id"] not in control_json("/connections"), 3)
        record(kind="client", stream=name, **value)
        if (
            value["decoded_frames"] < 5
            or value.get("decode_error")
            or (expect_fresh and not fresh(value))
        ):
            raise RuntimeError(f"{name}: stale or undecodable media; {failure_reason(value)}; diagnostics: {out / 'data/metrics.jsonl'}")
        return value

    def hls():
        return check_hls(sock, record, session_seconds)

    def reconnect():
        return {"first": live(args.stream), "second": live(args.stream)}

    def fault():
        origin.modes["control"] = "freeze"
        origin.event("fault", profile="control", mode="freeze")
        time.sleep(1)
        try:
            stale = capture(sock, "/live/control?prebuffer=0", 4, artifact_dir=out)
            record(kind="fault_client", stream="control", **stale)
            if stale["tail_unique_frames"] >= 3:
                raise RuntimeError(f"freeze fault did not reach client: {stale}")
        finally:
            origin.modes["control"] = "normal"
            origin.event("fault", profile="control", mode="normal")
        recovered = capture_recovery(sock, "control", session_seconds, record, out, timeout=session_seconds + 30)
        return {"during": stale, "after": recovered}

    def control_json(path):
        c, r = request(ctl, "GET", path)
        try:
            if r.status != 200:
                raise RuntimeError(f"control {path}: HTTP {r.status}")
            return json.loads(r.read())
        finally:
            c.close()

    def delivery_fault(mode):
        begin = time.monotonic()
        origin.modes["control"] = mode
        origin.event("fault", profile="control", mode=mode)
        record(kind="phase", phase="fault_begin", stream="control", mode=mode)
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                # Keep the independent viewer connected while observing the affected one.
                healthy_job = pool.submit(live, "high")
                state = control_json("/streams/control")
                observed = capture(sock, "/live/control?prebuffer=0", session_seconds, artifact_dir=out)
                record(kind="fault_client", stream="control", mode=mode, **observed)
                healthy = healthy_job.result()
        finally:
            origin.modes["control"] = "normal"
            origin.event("fault", profile="control", mode="normal")
            record(kind="phase", phase="fault_end", stream="control", mode=mode)
        restored = time.monotonic()
        recovered = capture_recovery(sock, "control", session_seconds, record, out, timeout=session_seconds + 30)
        return {
            "source_fault_s": restored - begin,
            "recovery_sample_s": time.monotonic() - restored,
            "state_during": state,
            "during": observed,
            "healthy": healthy,
            "after": recovered,
        }

    def hls_source_fault(fmt, stream, mode):
        register(stream, base + "/hls/" + fmt + "/index.m3u8")
        origin.hls_faults.set(fmt, mode)
        origin.event("fault", profile="hls_" + fmt, mode=mode)
        record(kind="phase", phase="fault_begin", stream=stream, mode=mode)
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                healthy_job = pool.submit(live, "high")
                try:
                    affected = capture(sock, "/live/" + stream + "?prebuffer=0", session_seconds, artifact_dir=out)
                except (OSError, RuntimeError) as exc:
                    affected = {"error": str(exc)}
                record(kind="fault_client", stream=stream, mode=mode, **affected)
                healthy = healthy_job.result()
        finally:
            origin.hls_faults.set(fmt, "normal")
            origin.event("fault", profile="hls_" + fmt, mode="normal")
            record(kind="phase", phase="fault_end", stream=stream, mode=mode)
        after = capture_recovery(sock, stream, session_seconds, record, out, timeout=session_seconds + 30)
        return {
            "healthy": healthy,
            "during": affected,
            "after": after,
            "scope": "isolation and recovery; no fixed contract for affected-client response",
        }

    def idle_cycle():
        # All capture sessions are closed here; wait beyond configured grace.
        if not wait(lambda: not control_json("/streams/control").get("running"), 8):
            raise RuntimeError("puller still running without viewers after grace")
        return live("control")

    def restart(hard):
        nonlocal daemon
        terminate_tree(daemon, hard)
        record(kind="phase", phase="daemon_restart", hard=hard)
        daemon = subprocess.Popen(
            [
                str(binary),
                "-sock",
                sock,
                "-ctl",
                ctl,
                "-config",
                str(config),
                "-debug-cats", "viewer,ctl",
                "-ingestdir",
                str(work / "ingest"),
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

        def healthy():
            c, r = request(sock, "GET", "/healthz", timeout=1)
            try:
                return r.status == 200 and r.read() == b"ok\n"
            finally:
                c.close()

        if not wait(healthy, 10):
            raise RuntimeError("restarted daemon did not answer healthz")
        register("control", base + "/ts/control")
        register("high", base + "/ts/high")
        return live("control")

    try:
        origin.start_hls()
        if not wait(
            lambda: all(
                (out / "runtime" / "origin" / fmt / "index.m3u8").exists()
                for fmt in ("ts", "fmp4")
            ),
            15,
        ):
            raise RuntimeError("synthetic HLS source did not become ready")
        env = json.loads((data_file(out, "environment.json")).read_text())
        env["binary_sha256"] = hashlib.sha256(binary.read_bytes()).hexdigest()
        write_json(data_file(out, "environment.json"), env)
        write_json(
            data_file(out, "catalog.json"),
            json.loads(urllib_get(origin.server_port, "/catalog")),
        )
        daemon = subprocess.Popen(
            [
                str(binary),
                "-sock",
                sock,
                "-ctl",
                ctl,
                "-config",
                str(config),
                "-debug-cats", "viewer,ctl",
                "-ingestdir",
                str(work / "ingest"),
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

        def ready():
            c, r = request(sock, "GET", "/healthz", timeout=1)
            try:
                return r.status == 200 and r.read() == b"ok\n"
            finally:
                c.close()

        if not wait(ready):
            raise RuntimeError("daemon healthz timeout")
        sampler_thread = threading.Thread(target=sample_loop, daemon=True)
        sampler_thread.start()
        record(kind="phase", phase="warmup")
        base = f"http://127.0.0.1:{origin.server_port}"
        register("control", base + "/ts/control")
        register("high", base + "/ts/high")
        register("silent", base + "/ts/silent")
        scenario("direct_ts", lambda: live(args.stream))
        scenario("reconnect", reconnect)
        scenario("hls_output", hls)
        if args.profile in ("regression", "load", "soak") or args.scenario:
            register("hls_in", base + "/hls/ts/index.m3u8")
            scenario("hls_ts_input", lambda: live("hls_in"))
            register("fmp4_in", base + "/hls/fmp4/index.m3u8")
            scenario("hls_fmp4_input", lambda: live("fmp4_in"))
            scenario("second_stream", lambda: live("high"))
        if args.profile == "regression" or args.scenario:
            scenario("idle_stop_restart", idle_cycle)
            for mode in ("pause", "drop", "corrupt"):
                scenario("source_" + mode, lambda mode=mode: delivery_fault(mode))
            scenario("graceful_restart", lambda: restart(False))
            scenario("hard_restart", lambda: restart(True))
            # A restart loses registrations; explicitly restore these inputs.
            register("hls_in", base + "/hls/ts/index.m3u8")
            register("fmp4_in", base + "/hls/fmp4/index.m3u8")
            for fmt, stream in (("ts", "hls_in"), ("fmp4", "fmp4_in")):
                for mode in HLS_MODES[1:]:
                    scenario(
                        "hls_" + fmt + "_" + mode,
                        lambda fmt=fmt, stream=stream, mode=mode: hls_source_fault(
                            fmt, stream, mode
                        ),
                    )
        scenario("freeze_and_recover", fault)
        if args.clients > 1 or "parallel_clients" in args.scenario:

            def parallel_clients():
                with concurrent.futures.ThreadPoolExecutor(
                    max_workers=args.clients
                ) as pool:
                    jobs = [pool.submit(live, args.stream) for _ in range(args.clients)]
                    if not wait(lambda: len(control_json("/connections")) == args.clients, 10):
                        raise RuntimeError("concurrent viewers did not all appear in /connections")
                    readers = origin.channels[args.stream].stats()["readers"]
                    if readers != 1:
                        raise RuntimeError(f"one source connection expected for {args.clients} viewers; observed {readers}")
                    values = [job.result() for job in jobs]
                return {
                    "clients": len(values),
                    "source_connections": readers,
                    "sessions": values,
                }

            scenario("parallel_clients", parallel_clients)

        def agent_main():
            nonlocal agent
            probe = socket.socket()
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
            probe.close()
            agent = subprocess.Popen(
                [
                    str(Path(args.agent_bin).resolve()),
                    "run",
                    "-role",
                    "main",
                    "-state",
                    str(out / "runtime" / "uninstalled-main.json"),
                    "-relay-addr",
                    f"127.0.0.1:{port}",
                ],
                stdout=agent_log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )

            def unavailable():
                c = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
                c.request("GET", "/relay/no-key/1.ts")
                response = c.getresponse()
                response.read()
                c.close()
                return response.status == 503

            if not wait(unavailable, 8):
                raise RuntimeError("MAIN relay without identity did not answer 503")
            record(kind="agent_main", status=503, port=port)
            return {"port": port, "relay_status": 503, "identity": "absent"}

        if args.topology == "cluster":
            scenario("agent_main_unconfigured", agent_main)
        if args.negative or "negative_stale_frame" in args.scenario:

            def negative():
                origin.modes["control"] = "freeze"
                origin.event("fault", profile="control", mode="freeze")
                time.sleep(1)
                try:
                    live("control")
                finally:
                    origin.modes["control"] = "normal"
                    origin.event("fault", profile="control", mode="normal")

            scenario("negative_stale_frame", negative)
        if enabled("load", ("load",)) or enabled("soak", ("soak",)):
            names = ("control", "high", "silent")[: args.streams]
            if "silent" in names:
                register("silent", base + "/ts/silent")
            steps = args.steps or sorted({1, max(1, args.clients // 2), args.clients})
            soaking = enabled("soak", ("soak",))
            if soaking:
                steps = [args.clients]
            for viewers in steps:
                end = time.monotonic() + args.duration
                record(kind="phase", phase="load_step", clients=viewers, streams=min(viewers, len(names)))
                cycle = 0
                while time.monotonic() < end:
                    with concurrent.futures.ThreadPoolExecutor(
                        max_workers=viewers
                    ) as pool:
                        jobs = [
                            pool.submit(live, names[i % len(names)], session_seconds if soaking else args.duration)
                            for i in range(viewers)
                        ]
                        for i, job in enumerate(jobs):
                            scenario(
                                f"{'soak' if soaking else 'load'}_{viewers}_{cycle}_{i}", job.result
                            )
                    cycle += 1
                    if soaking and cycle % 3 == 0:
                        scenario(f"soak_fault_{cycle}", fault)
                    if not soaking:
                        break
            record(kind="phase", phase="cooldown")
            time.sleep(4)
        if args.topology == "cluster" and (not args.scenario or "cluster_registration" in args.scenario):
            results.append(
                {
                    "id": "cluster_registration",
                    "status": "BLOCKED",
                    "reason": "xc_agent requires enrolled state and signed XC_VM MAIN API; no autonomous MAIN server in this repository",
                }
            )
            emit("BLOCKED", "cluster_registration: requires XC_VM MAIN")
        for selected in args.scenario:
            if not any(row["id"] == selected or row["id"].startswith(selected + "_") for row in results):
                results.append({"id": selected, "status": "BLOCKED",
                                "reason": "scenario was not executed in this topology/configuration"})
        if args.baseline:

            def compare():
                previous = Path(args.baseline)
                old_env = json.loads(
                    existing_data(previous, "environment.json").read_text()
                )
                new_env = json.loads((data_file(out, "environment.json")).read_text())
                for key in (
                    "host",
                    "profile",
                    "topology",
                    "clients",
                    "streams",
                    "duration_s",
                    "session_seconds",
                    "steps",
                    "capture_policy",
                    "selected_stream",
                    "source_profiles",
                    "thresholds",
                    "scenarios",
                ):
                    if old_env.get(key) != new_env.get(key):
                        raise RuntimeError(
                            f"baseline {key} differs: {old_env.get(key)} vs {new_env.get(key)}"
                        )
                old, new = summary(previous), summary(out)
                if old["client_samples"] < 3 or new["client_samples"] < 3:
                    raise RuntimeError(
                        "at least 3 client samples required for baseline"
                    )
                ratio = new["ttfb_p95_ms"] / max(old["ttfb_p95_ms"], 1)
                if ratio > args.max_ttfb_ratio:
                    raise RuntimeError(
                        f"TTFB p95 ratio {ratio:.2f} exceeds {args.max_ttfb_ratio}"
                    )
                return {"ttfb_p95_ratio": ratio, "baseline": str(previous)}

            scenario("baseline_ttfb", compare)
    except KeyboardInterrupt:
        results.append(
            {"id": "interrupted", "status": "BLOCKED", "reason": "SIGINT/SIGTERM"}
        )
        emit("BLOCKED", f"interrupted; artifacts: {out}")
    except Exception as exc:
        state = "FAIL" if daemon is not None else "BLOCKED"
        results.append(
            {"id": "run" if daemon else "setup", "status": state, "reason": str(exc)}
        )
        emit(state, f"{exc}; artifacts: {out}")
    finally:
        sampler_stop.set()
        if sampler_thread:
            sampler_thread.join(timeout=3)
        terminate_tree(daemon)
        terminate_tree(agent)
        origin.close_origin()
        thread.join(timeout=3)
        log.close()
        agent_log.close()
        metrics.close()
        write_json(
            data_file(out, "results.json"),
            {
                "profile": args.profile,
                "topology": args.topology,
                "binary": str(binary),
                "results": results,
            },
        )
        if (data_file(out, "metrics.jsonl")).exists():
            write_json(data_file(out, "summary.json"), summary(out))
            plot(out)
        console_summary(results, out)
    return (
        1
        if any(x["status"] == "FAIL" for x in results)
        else 2 if any(x["status"] == "BLOCKED" for x in results) else 0
    )


def source_command(args):
    directory = Path(args.out).resolve()
    address = directory / "address.json"
    if args.action == "serve":
        o = Origin(("127.0.0.1", args.port), directory)
        write_json(address, {"port": o.server_port, "pid": os.getpid()})
        thread = threading.Thread(target=o.serve_forever, daemon=True)
        o.serving_thread = thread
        thread.start()
        try:
            o.start_hls()
            while not o.stop_event.wait(0.2):
                pass
        finally:
            o.close_origin()
            thread.join(timeout=3)
        return 0
    if args.action == "start":
        directory.mkdir(parents=True, exist_ok=True)
        if address.exists():
            raise RuntimeError(
                f"catalog directory already has address.json; use its status/stop or a fresh directory: {directory}"
            )
        log = (directory / "origin.log").open("w")
        child = subprocess.Popen(
            [
                sys.executable,
                __file__,
                "sources",
                "serve",
                "--out",
                str(directory),
                "--port",
                str(args.port),
            ],
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
        log.close()
        try:
            if not wait(
                lambda: address.exists()
                and urllib_get(json.loads(address.read_text())["port"], "/healthz"),
                10,
            ):
                raise RuntimeError(
                    f"source did not become ready; diagnostics: {directory / 'origin.log'}"
                )
        except BaseException:
            terminate_tree(child)
            raise
    info = json.loads(address.read_text())
    path = "/catalog" if args.action in ("start", "catalog") else "/stats"
    if args.action == "fault":
        path = f"/fault/{args.stream}?mode={args.mode}"
    if args.action == "stop":
        path = "/shutdown"
    print(urllib_get(info["port"], path, args.action in ("fault", "stop")))
    return 0


def urllib_get(port, path, post=False):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    c.request("POST" if post else "GET", path)
    r = c.getresponse()
    data = r.read().decode()
    c.close()
    if r.status != 200:
        raise RuntimeError(f"source HTTP {r.status}: {data}")
    return data


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="command", required=True)
    for name in ("doctor", "selftest"):
        check = sub.add_parser(name)
        check.add_argument("--out", required=True)
        if name == "selftest":
            check.add_argument("--negative", action="store_true")
    r = sub.add_parser("run")
    r.add_argument(
        "--profile", choices=("smoke", "regression", "load", "soak"), default="smoke"
    )
    r.add_argument("--topology", choices=("single", "cluster"), default="single")
    r.add_argument("--fanout-bin", default="dist/xc_fanout-linux-amd64")
    r.add_argument("--agent-bin", default="dist/xc_agent-linux-amd64")
    r.add_argument("--clients", type=int, default=2)
    r.add_argument("--streams", type=int, choices=(1, 2, 3), default=2)
    r.add_argument("--duration", type=int, default=60, help="session seconds; load: seconds per step; soak: total seconds")
    r.add_argument("--session-seconds", type=int, default=60, help="minimum session window in load/soak, including their functional checks")
    r.add_argument("--scenario", action="append", default=[], choices=sorted(SCENARIOS),
                   help="run only this scenario; repeat to select more than one")
    r.add_argument("--list-scenarios", action="store_true", help="list scenario IDs without starting components")
    r.add_argument("--stream", choices=sorted(PROFILES), default="control", help="source for direct_ts, reconnect and parallel_clients")
    r.add_argument("--thresholds", help="JSON acceptance limits; see test/bench_thresholds.json")
    r.add_argument(
        "--steps",
        type=int,
        nargs="+",
        help="load profile client counts, e.g. 1 4 8; duration is per step",
    )
    r.add_argument("--negative", action="store_true")
    r.add_argument("--baseline", help="directory of a comparable previous run")
    r.add_argument("--max-ttfb-ratio", type=float, default=1.5)
    r.add_argument("--out")
    s = sub.add_parser("sources")
    s.add_argument(
        "action", choices=("start", "serve", "catalog", "status", "fault", "stop")
    )
    s.add_argument("--out", required=True)
    s.add_argument("--port", type=int, default=0)
    s.add_argument("--stream", default="control")
    s.add_argument("--mode", default="normal")
    g = sub.add_parser("plot")
    g.add_argument("--out", required=True)
    check = sub.add_parser("check-capture", help="strict offline check and export of a saved TS recording")
    check.add_argument("--input", required=True)
    check.add_argument("--out", required=True)
    args = p.parse_args()
    if args.command == "run" and args.list_scenarios:
        for key, description in sorted(SCENARIOS.items()):
            print(f"{key:28} {description}")
        return 0
    if args.command == "run":
        if "load" in args.scenario and "soak" in args.scenario:
            p.error("select load or soak in separate runs")
        if "load" in args.scenario:
            args.profile = "load"
        elif "soak" in args.scenario:
            args.profile = "soak"
    if args.command == "doctor":
        return doctor(args)
    if args.command == "selftest":
        return selftest(args)
    if args.command == "plot":
        try:
            plot(args.out)
        except (OSError, ValueError) as exc:
            emit("BLOCKED", f"plot: {exc}", sys.stderr)
            return 2
        print(f"report: {Path(args.out) / 'charts.html'}")
        return 0
    for dep in ("ffmpeg", "ffprobe"):
        if not shutil.which(dep):
            emit("BLOCKED", f"missing dependency: {dep}", sys.stderr)
            return 2
    if args.command == "check-capture":
        return check_capture(args)
    if args.command == "sources":
        try:
            return source_command(args)
        except (OSError, RuntimeError) as exc:
            emit("BLOCKED", f"sources.{args.action}: {exc}", sys.stderr)
            return 2
    if (
        args.clients < 1
        or args.duration < 1
        or args.session_seconds < 1
        or args.max_ttfb_ratio <= 0
        or any(n < 1 for n in (args.steps or []))
    ):
        p.error("clients, duration and max-ttfb-ratio must be positive")
    if args.thresholds:
        supplied = json.loads(Path(args.thresholds).read_text())
        for key in ("max_fresh_gap_s", "max_first_frame_s", "max_video_pts_gap_s", "max_video_pts_backstep_s", "max_capture_mib"):
            if not isinstance(supplied.get(key), (int, float)) or supplied[key] <= 0:
                p.error(f"threshold {key} must be a positive number")
        THRESHOLDS.update(supplied)
    return run(args)


if __name__ == "__main__":

    def interrupted(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupted)
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(2)
