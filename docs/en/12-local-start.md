# 12. Local start and operations

Use Linux, Go matching [`go.mod`](../../go.mod), Python 3.10+, curl and
FFmpeg/FFprobe with libx264, AAC and drawtext. Local TCP and Unix socket listeners
must be permitted. This chapter covers manual setup and diagnosis; automatic
runs are described in [chapter 13](13-testing.md).

## Single-daemon quick start

Run from the repository root in bash. `mktemp` chooses a short, isolated directory;
leaving the shell stops its own processes while keeping artifacts.

```bash
GOWORK=off go build -o /tmp/xc_fanout-local ./cmd/xc_fanout
RUN_DIR=$(mktemp -d /tmp/fo.XXXXXX)
DAEMON_PID=
cleanup() {
  if [ -n "$DAEMON_PID" ]; then kill -TERM "$DAEMON_PID" 2>/dev/null; wait "$DAEMON_PID" 2>/dev/null; fi
  python3 test/bench.py sources stop --out "$RUN_DIR/origin"
}
trap cleanup EXIT
python3 test/bench.py sources start --out "$RUN_DIR/origin"
python3 test/bench.py sources catalog --out "$RUN_DIR/origin"
printf '%s\n' '{"hls_target_sec":2,"hls_window":4,"grace_sec":10,"source_backend":"auto"}' > "$RUN_DIR/config.json"
/tmp/xc_fanout-local -sock "$RUN_DIR/http.sock" -ctl "$RUN_DIR/ctl.sock" \
  -ingestdir "$RUN_DIR/ingest" -config "$RUN_DIR/config.json" > "$RUN_DIR/daemon.log" 2>&1 &
DAEMON_PID=$!
for attempt in {1..50}; do
  curl -fsS --unix-socket "$RUN_DIR/http.sock" http://localhost/healthz && break
  sleep .2
done
ORIGIN_PORT=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["port"])' "$RUN_DIR/origin/address.json")
curl -fsS --unix-socket "$RUN_DIR/ctl.sock" -X PUT http://localhost/streams/control \
  -H 'Content-Type: application/json' --data "{\"urls\":[\"http://127.0.0.1:$ORIGIN_PORT/ts/control\"]}"
curl -fsS --unix-socket "$RUN_DIR/ctl.sock" 'http://localhost/probe/control?wait=5000'
# curl's exit 28 here means the deliberately bounded live capture ended.
curl -sS --max-time 8 --unix-socket "$RUN_DIR/http.sock" \
  'http://localhost/live/control?prebuffer=0' -o "$RUN_DIR/client.ts"
ffmpeg -v error -i "$RUN_DIR/client.ts" -map 0:v:0 -vf fps=2 -f framemd5 "$RUN_DIR/frames.md5"
cat "$RUN_DIR/frames.md5"
```

Expected: `/healthz` answers `ok`, registration returns HTTP 204, `/probe` reports
`has_data:true`, and FFmpeg decodes changing frame hashes. This is a sampled content
check: `has_data` measures recent bytes and does not detect a frozen picture.
Automatic acceptance gates are in [chapter 13](13-testing.md#acceptance-and-measurement-limits).
HLS may initially return 404 until segments close; poll `/hls/control/index.m3u8`
and verify sequence advancement.

```bash
python3 test/bench.py sources fault --out "$RUN_DIR/origin" --stream control --mode freeze
python3 test/bench.py sources status --out "$RUN_DIR/origin"
python3 test/bench.py sources fault --out "$RUN_DIR/origin" --stream control --mode normal
python3 test/bench.py sources fault --out "$RUN_DIR/origin" --stream hls_ts --mode playlist_freeze
python3 test/bench.py sources fault --out "$RUN_DIR/origin" --stream hls_ts --mode normal
# Graceful shutdown now; artifacts remain in RUN_DIR.
exit
```

## Agent and autonomous-cluster boundary

Build with `GOWORK=off go build -o /tmp/xc_agent-local ./cmd/xc_agent`.
A real LB starts as `/tmp/xc_agent-local run -role lb -state /path/to/installed/agent.json -fanout-ctl /path/to/control.sock`.
Use a separate state directory per node. `agent.json` holds identity, keys and MAIN
addresses prepared through the standard `keygen`/`install`/`enrol` flow; an empty
JSON file is not a substitute. Installation and flows are implemented by XC_VM's
`LbInstallFlow` and require a test MAIN.

This repository has no standalone production MAIN API for enrolment and signed
replicas. `run -role main` is a data-plane relay, not that API. The local runner
therefore records full registration as `BLOCKED` with `--topology cluster`.
Existing interoperability checks on a prepared PC:

```bash
XCVM_PANEL_DIR=/path/to/XC_VM GOWORK=off go run ./internal/tests test -count=1 ./internal/agent/runtime/
```

Supply the panel test dependencies, including database/Redis where used. These
checks do not establish fresh decoded video across two LBs. See the
[roles](10-cluster-roles.md) and [diagrams](11-diagrams.md) for connections and ownership.

## Diagnostics

| Symptom | Checks | Limit of the conclusion |
|---|---|---|
| Daemon will not start | Inspect `daemon.log`, directory/socket permissions and a conflicting listener; then `/healthz`. | A socket file alone does not establish a running process. |
| Source disconnected | `GET /streams/id`: `running`, `has_data`, `since_data_ms`; `puller` logs; read the origin directly. | `running` may stay true while reconnecting. |
| HTTP answers but video is frozen | Capture/decode new TS/HLS, compare recent frame hashes and source ID/time. | Byte counters do not establish fresh pictures; hashes do not measure absolute age. |
| HLS does not advance | Compare media sequence/segment names in two playlists, fetch and decode segments. | HTTP 200 and one old segment do not establish ongoing delivery. |
| Agent stalled or MAIN unavailable | Agent logs, `GET /v1/status` on `agent.sock`, lease/replica age and signed MAIN health. | MAIN relay 503 without identity is not readiness. |
| Nodes stop exchanging state | Flows, assigned `replica/streams` records, tickets/generation; separately test the actual client route. | Existing viewer TCP sessions are not promised to migrate between LBs. |
| RSS/FD grows | `/memory`, `/connections?detail=1`, `/monitors/state`, `/proc/PID/status` and `/proc/PID/fd` after warmup and cooldown. | Go's soft memory limit is not a hard RSS cap; compare equal loads. |

Control requests use `curl --unix-socket /path/to/control.sock http://localhost/...`.
Enable selected log categories with JSON `debug_cats`, e.g. `puller,viewer,reaper`,
and wait for the next config poll. CLI/environment debug has priority. Keep the
control socket private: it allows stream deletion and supervisor commands.

## Automatic checks

Profile commands, the source catalog, targeted scenarios, thresholds and report
format are maintained in [13. Local media test bench](13-testing.md).
