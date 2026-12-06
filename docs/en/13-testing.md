# 13. Local media test bench

**Language:** [Русский](../ru/13-testing.md) · English

This is the guide for the Python runner in `test/bench.py`, the continuous source
catalog and the root Makefile. Run heavy profiles manually on a PC; they are not
attached to workflows. For manual daemon setup and operations, see
[12. Local start](12-local-start.md). The separate Docker/Go integration suite is
described in [test/README.md](../../test/README.md).

## Requirements

Run commands from the repository root on Linux. Required: GNU Make, Go matching
[`go.mod`](../../go.mod), Python 3.10+, curl, FFmpeg and FFprobe with libx264, AAC
and drawtext. The host must permit loopback TCP and Unix sockets. The runner
builds/launches local components and does not change a production panel.

`make build` builds fanout, agent and node with `CGO_ENABLED=0` into
`BIN_DIR=/tmp/fanout-bin`. Make defaults its Go caches to per-user directories
under `/tmp`; existing `GOCACHE`/`GOMODCACHE` environment values take precedence.
Only `make test-core` additionally needs CGO and a C compiler for the race detector.

## First run

```bash
make scenarios
make scenario SCENARIO=direct_ts STREAM=high DURATION=60 OUT=/tmp/fo-v3-ts
make scenario SCENARIO=hls_output DURATION=60 OUT=/tmp/fo-v3-hls
make load SCENARIO=load CLIENTS=4 STREAMS=3 STEPS="1 2 4" DURATION=60 OUT=/tmp/fo-v3-load
```

Each run builds the binaries, starts isolated sources and a real daemon, checks
readiness, reads the native client/control interfaces, saves diagnostics and stops
its own processes. Use a fresh `OUT` for each run: an existing `results.json`
prevents reuse. The default receive window is 60 seconds on one TS connection.

Open `OUT/charts.html`. `PASS` means the selected checks passed; `FAIL` means a
behavior/threshold failed; `BLOCKED` means a required setup or topology is unavailable;
`N/A` means not applicable. Python exits 0/1/2 for success/failure/blockage.
GNU Make usually returns 2 for a failed recipe, including a Python exit of 1:
use the scenario status and JSON to distinguish the causes.

## Targeted scenarios

`SCENARIO` selects only the named checks and their shared setup. Without it, the
whole profile runs. Multiple IDs are separated by spaces:

```bash
make scenario SCENARIO="hls_ts_input hls_fmp4_input" DURATION=60 OUT=/tmp/fo-hls-inputs
make scenario SCENARIO=reconnect STREAM=high DURATION=60 OUT=/tmp/fo-reconnect
make scenario SCENARIO=parallel_clients STREAM=high CLIENTS=4 DURATION=60 OUT=/tmp/fo-parallel
make scenario SCENARIO=source_pause DURATION=60 OUT=/tmp/fo-pause
make scenario SCENARIO=source_drop DURATION=60 OUT=/tmp/fo-drop
make scenario SCENARIO=source_corrupt DURATION=60 OUT=/tmp/fo-corrupt
make scenario SCENARIO=hls_ts_playlist_freeze DURATION=60 OUT=/tmp/fo-hls-freeze
make scenario SCENARIO=hls_fmp4_segment_repeat DURATION=60 OUT=/tmp/fo-fmp4-repeat
make scenario SCENARIO=negative_stale_frame DURATION=60 OUT=/tmp/fo-negative
```

| ID | Checks | Window / expected result |
|---|---|---|
| `direct_ts` | Continuous TS input to `/live/<id>`: decoding, motion, PTS and viewer uuid cleanup. `STREAM` selects the source. | One `DURATION` session; `PASS` requires all normal-session gates. |
| `reconnect` | Two sequential sessions on `STREAM`, each validated and closed. | Two full windows; at least 120 s when `DURATION=60`. |
| `hls_output` | Poll `/hls/control/index.m3u8`, check increasing latest-segment sequence, decode segments and reject repeated latest-segment picture hashes. | At least `DURATION`; completing the last poll may overrun. |
| `hls_ts_input` | HLS with TS segments through the daemon to a continuous TS client. | One full `DURATION` session. |
| `hls_fmp4_input` | HLS with fMP4 segments through the daemon to a continuous TS client. | One full `DURATION` session. |
| `second_stream` | Output from the fixed `high` 1080p/6 Mbit/s source. | One full window. |
| `parallel_clients` | All `CLIENTS` viewers of `STREAM` appear in `/connections`, share one upstream reader, pass video checks and release their uuids. | Concurrent full windows. |
| `freeze_and_recover` | Detect a fixed picture, clear the fault and require clean moving video. | Short fault observation, readiness probes, full recovery window; expected scenario result is `PASS`. |
| `source_pause` / `source_drop` / `source_corrupt` | Pause, disconnect or damage the source; observe control/client behavior, verify an independent healthy viewer and recovery. | Full healthy/recovery windows plus fault handling; can take several minutes. |
| `idle_stop_restart` | An unwatched puller stops after grace; a new viewer restarts it and receives moving video. | Idle-stop wait, then a full session. |
| `graceful_restart` / `hard_restart` | SIGTERM/SIGKILL, start the daemon, register sources again and validate output. | Startup plus a full post-restart session. |
| `load` | Hold the total viewer count at each `STEPS` level, distributing viewers over the source count. | `DURATION` per step, plus setup, analysis and cleanup. |
| `soak` | Repeated sessions/reconnects and freeze/recovery after every third cycle. | Total target `DURATION`, windows `SESSION_SECONDS`; a final cycle/fault can overrun. |
| `negative_stale_frame` | A frozen picture must fail the ordinary freshness gate even with live HTTP. | **Expected `FAIL` and nonzero exit**. |
| `agent_main_unconfigured` | An unconfigured MAIN relay rejects a request with HTTP 503; needs `TOPOLOGY=cluster`. | Short refusal check; a pass does not establish cluster video delivery. |
| `cluster_registration` | Records the need for installed XC_VM MAIN, enrolment and signed state. | Currently `BLOCKED` in this autonomous bench. |

HLS fault IDs are `hls_ts_playlist_freeze`, `hls_ts_segment_missing`,
`hls_ts_segment_delay`, `hls_ts_segment_repeat`, and the four equivalents with
`hls_fmp4_` instead of `hls_ts_`. Each checks an independent healthy stream and
affected-stream recovery. Passing a fault scenario establishes its specific
isolation/recovery checks, not uninterrupted affected-client delivery during the
fault. Restart scenarios validate delivery after restart; they do not measure
migration of an existing TCP viewer or automatic failover.

## Profiles and parameters

| Profile | Scope |
|---|---|
| `smoke` | TS, reconnect, HLS output, freeze/recovery and parallel clients when selected by the client count. |
| `regression` | Functional checks plus HLS inputs/faults, source delivery faults, idle stop and process restarts. |
| `load` | Functional checks, then configurable concurrency steps. `SCENARIO=load` omits the functional prelude. |
| `soak` | Functional checks, then repeated sessions/faults at fixed concurrency. `SCENARIO=soak` omits the prelude. |

Use `make smoke`, `make regression`, `make load` or `make soak`. For a long run:

```bash
make soak SCENARIO=soak CLIENTS=4 STREAMS=3 DURATION=14400 SESSION_SECONDS=60 OUT=/tmp/fo-soak
```

| Make parameter | Default / meaning |
|---|---|
| `SCENARIO` | Empty: whole profile. Space-separated IDs: only those scenarios. `make scenarios` lists IDs. |
| `STREAM` | `control`; source for `direct_ts`, `reconnect`, `parallel_clients`. HLS scenarios keep their named input. |
| `STREAMS` | `2`; load/soak use the first 1–3 of `control`, `high`, `silent`. |
| `CLIENTS` | `2`; total viewers, not viewers per channel. A load step uses at most `min(clients, streams)` channels. |
| `STEPS` | Derived from `CLIENTS` when omitted; explicit load viewer counts, e.g. `"1 2 4"`. |
| `DURATION` | `60` s: session window; load: each step; soak: total target. Post-capture analysis adds wall time. |
| `SESSION_SECONDS` | `60` s: soak windows and functional checks inside load/soak. |
| `OUT` | Unique `/tmp/fanout-run-*`; artifacts survive cleanup. |
| `BIN_DIR` | `/tmp/fanout-bin`; locally built binaries. |
| `SOURCES_OUT` | Per-user `/tmp/fanout-sources-UID`; persistent catalog state. Use a fresh directory after stopping it. |
| `BASELINE` | Empty; directory of a comparable previous run. |
| `THRESHOLDS` | Default [limits file](../../test/bench_thresholds.json); alternate JSON path. |
| `TOPOLOGY` | `single`; `cluster` additionally attempts the available relay check and records registration limitations. |

Python accepts repeated `--scenario ID`, `--stream`, `--streams`, `--clients`,
`--steps`, `--duration`, `--session-seconds`, `--out`, `--baseline`, `--thresholds`
and `--topology`. Example using already-built binaries:

```bash
python3 test/bench.py run --scenario direct_ts --stream high --duration 60 --fanout-bin /tmp/fanout-bin/xc_fanout --out /tmp/fo-python
```

Explicit short durations remain available for debugging; TS still allows at least
one GOP plus 3 s. Full load/soak profiles use `SESSION_SECONDS` for their functional
checks. Reconnect has two full sessions. Fault scenarios include observation,
short recovery probes, then a full verified recovery window; their runtime can
exceed several minutes. Soak may overrun its total target by a final window/fault.

## Managed source catalog

The same generators serve automatic runs and manual debugging. IDs and URLs remain
stable for the catalog lifetime; encoders generate continuously, even with no HTTP
viewers. There is no prerecorded loop. Visible labels carry ID and frame number.

```bash
make sources-start
make sources-catalog
make sources-status
make sources-fault STREAM=control MODE=freeze
make sources-fault STREAM=control MODE=normal
make sources-fault STREAM=hls_ts MODE=playlist_freeze
make sources-fault STREAM=hls_ts MODE=normal
make sources-fault STREAM=hls_fmp4 MODE=segment_missing
make sources-fault STREAM=hls_fmp4 MODE=normal
make sources-stop
```

| ID | Container / picture | Video target / GOP | Audio |
|---|---|---|---|
| `control` | HTTP MPEG-TS, 640×360, 25 fps | 1.5 Mbit/s; 25 frames / 1 s | AAC 128 kbit/s, 880 Hz |
| `high` | HTTP MPEG-TS, 1920×1080, 25 fps | 6 Mbit/s; 50 frames / 2 s | AAC 128 kbit/s, 440 Hz |
| `silent` | HTTP MPEG-TS, 1280×720, 25 fps | 3 Mbit/s; 100 frames / 4 s | None |
| `hls_ts` | HLS with TS segments; control picture | Control settings; 2 s target segments | Control audio |
| `hls_fmp4` | HLS with fMP4 segments; control picture | Control settings; 2 s target segments | Control audio |

Video uses libx264 ultrafast, CBR HRD, repeated headers and two encoder threads;
actual TS bitrate includes mux/audio overhead. Source changes invalidate older
baselines. TS modes: `normal`, `freeze`, `pause`, `drop`, `corrupt`. Freeze restarts
the encoder with a fixed picture and a new timestamp epoch while HTTP can remain
open; pause/drop/corrupt leave the encoder running. Normal reconnect preserves its
PID/epoch/PTS. `/stats` reports encoders, readers and fault modes.

Reader queues are bounded to 2048 × 1316 bytes; overflow closes that origin reader
without holding the encoder or other readers. HLS uses bounded segment windows.
HLS modes: `playlist_freeze`, `segment_missing`, `segment_delay` (3 s per request),
`segment_repeat`. Snapshots are capped at 10 MB per format. Actual fault events are
timestamped in the source event log. An existing `address.json` prevents starting
a duplicate catalog in the same directory.

## Acceptance and measurement limits

A normal TS session passes only if the entire requested receive interval completes,
at least five decoded 2-fps control samples exist, the tail moves, the retained
complete video interval decodes strictly, PTS stays within limits, no excessive
freeze occurs anywhere in that interval, and its uuid disappears from `/connections`
after close. An early EOF, timeout or byte limit fails even if the earlier video
decoded. Normal sessions never reconnect/retry. HLS output polls every 0.5 s,
fetches/decodes new segments and rejects repeated content across the observation
window. Playlist warmup/progress is bounded; raw responses are retained in JSONL.

The live FFmpeg decoder observes the session while it is received. A separate
post-capture check preserves the original PAT/PMT, starts at the first keyframe
and excludes the last PES of unknown completeness, then uses FFmpeg `-xerror`.
FFprobe checks video packet PTS; the fixtures have no B-frames. Original bytes are
never repaired. This does not establish audio integrity, bit-perfect forwarding,
exact source frame identity/age or validity of discarded edges. First-frame time
includes the measurement decoder/probe, not a physical player's presentation.
Observed pauses can include measurement-host CPU stalls.

Default [thresholds](../../test/bench_thresholds.json): 10 s to the first live frame,
3 s without new hashes (wall/media time), 0.5 s forward PTS gap, 0.1 s backstep,
256 MiB recording per session. These are local-fixture tolerances, not production
SLAs. `THRESHOLDS=/path/limits.json` or `--thresholds` overrides them. Actual limits
are copied into `environment.json`.

After an injected fault, short probes wait for a clean epoch. Once ready, a full
window must pass without errors; a failure in that window fails recovery. Short
attempts are marked `expected_recovery`; they never excuse a failing ordinary
session. The budget is the full window plus 30 s, not a production failover promise.

## Reports, charts and raw data

`OUT/charts.html` and SVG charts are generated in English. HTML works offline
with a pinned local Chart.js copy. Tooltips show
values, legends toggle series and filters select measured/unavailable charts.
HTML embeds `data/charts.json`; SVG uses the same points/axes/phases. The plot is
520 px tall on desktop; long legends scroll separately below it. Use `Zoom in`,
`Zoom out` and `Reset view`, and select X, Y or both axes. `Ctrl` + wheel zooms
around the cursor; drag the zoomed plot to pan. A focused canvas also accepts
`+`/`−`, arrows and `0` to reset. Wheel scrolling without `Ctrl` keeps normal page
scrolling. Legend checkboxes hide individual series. Navigation changes only the view, not recorded
points or full-range SVG exports.

In series names, `PID` is the process ID and `n` the number of plotted points.
`fanout` is the daemon; `generator` is an FFmpeg source; `client-decoder` is the
measurement client's FFmpeg; `bench` is the Python runner; `agent` is xc_agent.
`control`, `high`, `silent`, `hls_in` and `fmp4_in` identify test sources; session
suffixes distinguish their viewer connections. Tooltips explain the role, axis
units and observation number. Memory charts show each process's RSS in KiB
(1024 KiB ≈ 1 MiB). Inspect `fanout` for daemon memory; other series belong to
separate bench components.

Regenerate:

```bash
make plot OUT=/tmp/fo-v3-load
```

Asset provenance and licenses: [test/report_assets/README.md](../../test/report_assets/README.md).

| Directory | Contents |
|---|---|
| `data/` | Environment, catalog, scenario results, summary, raw `metrics.jsonl`, chart/scaling JSON and self-check results. |
| `logs/` | `fanout.log`, `agent-main.log`, timestamped `source-events.jsonl`. |
| `svg/` | TTFB, first-frame, media bitrate/pauses, CPU/RSS/FD and load scaling; source clock/freshness for relevant self-checks. |
| `media/` | Offline detector samples, latest original diagnostic TS and extracted complete interval per stream. |
| `runtime/` | Daemon config/sockets, HLS source segments and process state. |
| `assets/` | Chart.js, its license, report JavaScript and CSS. |

`AVAILABLE` means actual observations; `BLOCKED`/`N/A` charts have explanations, not
invented zeroes. End-to-end media latency lacks a paired source clock; cluster
recovery lacks enrolled nodes/measurements. Source-clock self-check charts show
observed PTS ranges; gaps between observations do not measure recovery. Unit plot
fixtures are not performance results. Old reports retain their original validation
label; replotting does not add measurements. Completed flat-layout reports can be
organized by `make plot`; conflicts stop migration. Do not migrate a running report.

Console colors: green `PASS`, red `FAIL`, yellow `WARN`/`BLOCKED`, grey `N/A`.
TTY detection is automatic; `FORCE_COLOR=1` enables color in a pipe, `NO_COLOR`
disables it. Raw recording-edge messages stay in technical details; errors in the
complete interval fail normal delivery. The final summary repeats failing IDs.

| Field | Unit / interpretation |
|---|---|
| `ttfb_ms` | Request start to first response body byte; HTTP 200 alone does not establish media. |
| `first_frame_ms` | Request start to first frame from the live measurement decoder. |
| `sample_seconds`, `capture_budget_s` | Actual and required receive duration, seconds. |
| `capture_complete`, `end_reason` | Whether the whole interval completed; duration, EOF, timeout, byte cap or decoder close. |
| `decoded_frames` | Post-capture 2-fps control samples, not source frame count. |
| `live_decoded_frames`, `live_frame_samples` | All live-decoded frames and the approximately 2-fps observations retained in JSONL. |
| `max_fresh_gap_s` | Largest observed wall-time gap without new picture content after the first frame. |
| `max_media_freeze_s` | Longest unchanged sampled content anywhere in the retained media interval. |
| `video_pts_backsteps`, `max_video_pts_gap_s` | Backstep count and largest forward video timestamp gap, seconds. |
| `bytes` | Client HTTP media bytes; bitrate excludes network headers. |
| `rss_kb`, `cpu_percent`, `fd` | RSS in KiB, CPU percent of one core, open descriptor count. |
| `session_id` | Distinguishes concurrent/repeated viewer sessions. |
| `video_validation` | Excluded edge byte counts, validated size, exported interval path and SHA-256 when retained. |

`decode_class` is `clean`, `capture_boundary`, `core_error` or `insufficient_video`.
`capture_boundary` means the raw timed recording emitted diagnostics while its
retained complete interval decoded cleanly; it does not itself guarantee a session
pass. `decode_error` is the strict-interval error, `raw_decode_error` preserves raw
messages. The latest original diagnostic TS is atomically saved to
`media/<stream>-latest.ts`; verify `capture_sha256` because later samples replace it.
The adjacent `media/<stream>-complete.ts` contains exactly the interval submitted
to the strict decoder. Its path and SHA-256 are in `video_validation`; it can also
be damaged when the class is `core_error`. At most five pairs are kept, each file
bounded by the recording cap. Temporary files are deleted; allow a peak of about
three times the cap per active client plus retained diagnostics. Hitting the cap
fails the scenario. Old reports have no complete-interval export.

`non-existing PPS`/`no frame` can occur before the first keyframe on a cold join;
`Invalid level prefix`/`corrupted macroblock` can result from cutting the last PES
at the capture deadline. Error text alone cannot establish a boundary issue:
the complete interval must pass strict decoding. Recheck a saved TS, including
recordings from older runs:

```bash
make check-capture CAPTURE=/path/run/media/control-latest.ts OUT=/tmp/fo-capture-control
ffmpeg -v error -xerror -i /tmp/fo-capture-control/media/complete.ts -map 0:v:0 -an -f null -
```

The first command saves `data/capture-check.json` with the original SHA-256,
excluded bytes, PTS, raw diagnostics and verdict, plus `media/complete.ts`. Exit
`0` means moving video passed strict checks, `1` means a failed check, and `2`
means a setup problem. The second command should exit `0` without diagnostics.
The input, original run report and its verdicts are unchanged. This is an offline
video check: it does not measure HTTP-session stalls, first-frame timing, source
clock freshness or audio integrity. To test a live session, use
`make scenario SCENARIO=direct_ts STREAM=control DURATION=60`.

The 1-second resource sampler separates daemon, agent, generators, Python bench
and live decoder PIDs. Inspect their CPU to establish measurement capacity;
offline integrity-analysis CPU is not a steady-state measurement. Queue occupancy,
ingress/network bitrate and exact source-frame age remain unmeasured.

## Baseline comparison

```bash
make load SCENARIO=load CLIENTS=4 STREAMS=3 STEPS="1 2 4" DURATION=60 OUT=/tmp/fo-baseline
make load SCENARIO=load CLIENTS=4 STREAMS=3 STEPS="1 2 4" DURATION=60 BASELINE=/tmp/fo-baseline OUT=/tmp/fo-current
```

Use the same hardware, conditions, sources and configuration for the compared
builds. Automatic comparison checks host/profile/topology, selection, counts,
durations, steps, sources, thresholds and capture policy. It requires at least
three client samples and compares p95 TTFB; the default maximum ratio is 1.5
(`--max-ttfb-ratio`). This diagnostic threshold is not a project SLA. Repeat runs
and keep sample size/spread; a small sample does not establish tail performance.
Without another build, keep the current run as a future reference. Chart axes are
computed independently per report; use identical scales for a manual comparison.

## Self-checks and coverage boundaries

```bash
make selftest OUT=/tmp/fo-selftest
make catalog-selftest OUT=/tmp/fo-catalog-check
make detector-negative OUT=/tmp/fo-negative-offline
make test-core OUT=/tmp/fo-core
```

`selftest` runs Python client/report tests, moving/frozen generators and catalog
checks without listeners. `catalog-selftest` checks real encoder PID/epoch/PTS
continuity, reader isolation and TS/fMP4 fault snapshots. The offline negative
control intentionally exits nonzero; these checks do not prove daemon delivery.
`test-core` writes Go race JSONL for buffer/config/media/shared and selected
in-memory handlers, not the entire Go suite. `make doctor` separately checks socket
permissions and amd64 binaries under `dist/`; it does not inspect `BIN_DIR` builds.

`TOPOLOGY=cluster` currently launches only an unconfigured MAIN relay for the 503
check. Full registration is `BLOCKED`: actual LB agents require enrolled identity
and signed state from XC_VM MAIN, which this repo does not implement as a standalone
test server. See [cluster roles](10-cluster-roles.md) for a prepared MAIN/LB setup.

Remaining gaps: sustained slow-reader isolation through the daemon, ingest/UDP/RTP/
file and broader codecs, timed timestamp/format fault schedules, exact frame IDs/age,
multi-agent partition/failover, bounded daemon logs and multi-hour verification.
Source self-checks and an unconfigured relay pass do not close these gaps. A host
that forbids socket creation records `BLOCKED` during setup; use a suitable PC for
the actual daemon scenarios above.
