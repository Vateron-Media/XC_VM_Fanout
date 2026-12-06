# 11. Fanout internals and XC_VM integration

Code references: fanout `7d923493e6fc4085b8b9d0b3913275ce7d276541` and XC_VM `fa07065ebcdd83d8532bf95e4f26f13d682dac84`. These are architecture figures, not measurements. Arrow labels specify dependencies, requests or media. In media diagrams, green arrows carry media and dashed arrows show control; line width does not mean throughput.

## Binaries and components

![Binaries and internal components](../assets/architecture/en/01-components.png)

`xc_node` selects the fanout or agent entry point; it does not create a third cluster service. Separate daemon and agent processes communicate over local sockets. See [`cmd/xc_node/main.go`](../../cmd/xc_node/main.go), [`internal/README.md`](../../internal/README.md), [`agentcmd.go`](../../internal/agent/app/agentcmd.go).

## The media path

![Media inside the daemon](../assets/architecture/en/02-media-path.png)

`Manager` owns the stream registry; each `Stream` owns lifecycle state and one `Hub`. Incoming TS passes through `ingest.Copy` and `Stream.Publish`, which records byte freshness and updates the shared ring. Source selection and native/FFmpeg fallback are in [`puller.go`](../../internal/fanout/puller/puller.go); [`server.go`](../../internal/fanout/server/server.go) owns registration and serving. RTMP/SRT/RTSP pull URLs fail the HTTP probe before fallback; an external producer may instead feed TS through ingest. `/file` for VOD/timeshift uses a separate path.

### HLS with fMP4/CMAF input

![Reading fMP4 and remuxing it into MPEG-TS](../assets/architecture/en/10-fmp4-source.png)

[Open the SVG to zoom](../assets/architecture/en/10-fmp4-source.svg).
The native HLS reader fetches the `EXT-X-MAP` init, parses track descriptions and
`moof`/`mdat` fragments, converts H.264 to Annex-B and wraps AAC in ADTS. Samples
are ordered by DTS and handed to the TS muxer with PTS/DTS on a 90 kHz clock.
This path does not re-encode. The ring and standard streaming outputs contain
MPEG-TS packets. The implementation covers an HLS/fMP4 subset, not arbitrary MP4.

Code: [`ParseInit`](../../internal/media/fmp4/init.go),
[`ParseFragment`](../../internal/media/fmp4/fragment.go),
[`AnnexB / ADTS`](../../internal/media/fmp4/tsform.go),
[`hlsPuller.remuxFragment`](../../internal/media/source/hls.go),
[`ts/mux`](../../internal/media/ts/mux/),
[`serveLive / serveHLS`](../../internal/fanout/server/server.go).
An unsupported variant falls back to FFmpeg in `auto`, or is refused in `native`.
A separate fMP4 audio rendition is one native-path limitation. This is a code
diagram, not measured throughput or latency. Client check on a PC:

```bash
make scenario SCENARIO=hls_fmp4_input DURATION=60 OUT=/tmp/fo-fmp4-diagram-check
```

## One GOP ring, multiple reader cursors

![Shared ring and reader cursors](../assets/architecture/en/03-ring.png)

`Join` returns PAT/PMT and a starting cursor. `Follow` pins borrowed ring parts; `writeRun` writes outside `Hub.mu`, then `Release` unpins them. A cursor older than the retained tail reports `behind=true`, disconnecting that viewer. HLS uses a GOP-range index over the same TS ring; the assembled segment cache is not a second TS ring. See [`hub.go`](../../internal/fanout/hub/hub.go), [`tsjoin.go`](../../internal/media/ts/join/tsjoin.go).

## XC_VM: classic live TS delivery

![Classic control and media paths](../assets/architecture/en/04-xcvm-ts.png)

`live.php` authenticates and registers/probes proxy sources through `FanoutClient`. X-Accel then transfers the byte path to nginx and the daemon's client socket. Non-proxy producers feed the registered ingest socket. Daemon TS rows use `pid=0`; `fanout_sync` reconciles UUIDs and rates. In XC_VM see `src/Public/stream/live.php`, `src/Streaming/Fanout/FanoutClient.php`, `src/Cli/Commands/FanoutSyncCommand.php` and `src/bin/nginx/conf/nginx.conf`. A down daemon with fanout enabled does not automatically select legacy delivery.

## XC_VM: HLS playlist and segments

![HLS playlist and segment paths](../assets/architecture/en/05-xcvm-hls.png)

PHP fetches and tokenizes the playlist; authorized segment requests pass through nginx to the daemon without PHP carrying their video bytes. XC_VM paths: `src/Public/stream/live.php`, `src/Public/stream/segment.php`. The daemon handler is in [`server.go`](../../internal/fanout/server/server.go).

## Configuration and encoder supervision

![Configuration, encoder and status](../assets/architecture/en/06-supervision.png)

XC_VM builds commands and owns database writes. The daemon executes supplied supervisor specs and watches its media counters. Config changes apply on the next mtime poll. The daemon's built-in `supervise=false` differs from the panel's default-on setting. See [`config.go`](../../internal/fanout/config/config.go), [`monitor.go`](../../internal/fanout/server/monitor.go), XC_VM `src/Streaming/Fanout/FanoutConfig.php` and `src/Domain/Stream/StreamProcess.php`.

## Serve-only LB and MAIN

![Serve-only LB control and data](../assets/architecture/en/07-cluster.png)

This shows an enrolled LB with the relevant flows and `SeedFanout` enabled. The agent validates assigned records and applies them through the control socket. A changed daemon boot ID triggers re-seeding held streams; periodic reconciliation repairs drift. The front and gateway run inside the fanout process. A transitional nginx backend is optional; existing TCP sessions are not promised to migrate between LB nodes. See [`streams.go`](../../internal/agent/runtime/streams.go), [`streamregister.go`](../../internal/agent/runtime/streamregister.go), [`fanout.go`](../../internal/agent/runtime/fanout.go), [`front/server.go`](../../internal/fanout/front/server.go).

MAIN's `xc_agent run -role main` is a data-plane relay, not the production MAIN API for enrollment and assignments. Without an identity, its 503 response is not cluster readiness. See [`mainrole.go`](../../internal/agent/runtime/mainrole.go).

## Pull-stream lifecycle

![Control-managed pull stream lifecycle](../assets/architecture/en/08-lifecycle.png)

TS viewers hold `refs`; HLS requests update `lastAccess`. With no interest for `grace_sec`, the reaper stops a control-managed puller and flushes its ring, retaining registration. The optional idle buffer gate applies only while a stream is still fed. Ingest and supervised encoders have different stop rules. See [`server.go`](../../internal/fanout/server/server.go), [lifecycle](05-lifecycle.md).

## Recovery milestones

![Distinct source recovery milestones](../assets/architecture/en/09-recovery.png)

Detection, state change/retry, first new bytes and the first fresh decoded frame are different observations. An open HTTP response does not prove media progress. Direct TS has an 8-second idle-read bound; HLS bounds depend on target duration. These figures do not claim measured cluster failover. See [`puller.go`](../../internal/fanout/puller/puller.go), [`source.go`](../../internal/media/source/source.go).

Figures are embedded as PNG. [SVG assets](../assets/architecture/en/) are available for zooming; [editable DOT sources and instructions](../diagrams/README.md) rebuild with `make diagrams` (Python 3 + Graphviz). See the [PC media bench](13-testing.md) for executable checks.
