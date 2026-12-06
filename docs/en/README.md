# xc_fanout documentation

**Language:** [Русский](../ru/README.md) · English

`xc_fanout` is XC_VM's native live-stream **fan-out** daemon:
**one process pulls each source exactly once** and fans it out to many viewers
through nginx, keeping PHP out of the byte path, and produces HLS
(including AES-128 encrypted) **entirely in memory**.

The docs are split by topic — each file covers one thing. If you're new to the
project, read in order: 01 → 02 → then whatever interests you.

| # | File | About |
|---|------|-------|
| 01 | [what-is-it.md](01-what-is-it.md) | **What it is and why.** The problem the daemon solves, in plain terms. Start here. |
| 02 | [architecture.md](02-architecture.md) | **Architecture and data flow.** What it's built from, how bytes travel from source to viewer. |
| 03 | [endpoints.md](03-endpoints.md) | **HTTP endpoints.** Main contracts and route inventory for both Unix-socket surfaces; some secondary routes still need full examples. |
| 04 | [internals.md](04-internals.md) | **Internal mechanisms.** How the TS fan-out, clean join, prebuffer, HLS segmentation, encryption and source acquisition work. |
| 05 | [lifecycle.md](05-lifecycle.md) | **Stream lifecycle.** On-demand start/stop, pull/push/launch modes, the reaper. |
| 06 | [configuration.md](06-configuration.md) | **Parameters and configuration.** The daemon's two input surfaces: the launch-time CLI flags and the panel-editable JSON config file (buffer/HLS/idle tuning, applied live), plus the 0.10.0→0.11.1 flag migration. |
| 07 | [integration.md](07-integration.md) | **Integration with the XC_VM panel.** How nginx, PHP, `fanout_sync` and binary install work with it. |
| 08 | [build-release.md](08-build-release.md) | **Build, test, release.** How to build, run the tests, cut a version. |
| 09 | [encoder-supervision.md](09-encoder-supervision.md) | **Encoder supervision (runbook).** Letting the daemon run and watch stream encoders instead of the panel's per-stream PHP watchdog: turning it on, rolling it back, restarts and adoption, health checks. |
| 10 | [cluster-roles.md](10-cluster-roles.md) | **Agent and cluster roles.** What the binaries do and which XC_VM MAIN state a working cluster requires. |
| 11 | [diagrams.md](11-diagrams.md) | **Architecture figures.** Internal components, shared ring, TS/HLS, XC_VM control, agents and lifecycle. |
| 12 | [local-start.md](12-local-start.md) | **Local start and operations.** Dependencies, readiness, diagnostic interfaces and cluster prerequisites. |
| 13 | [testing.md](13-testing.md) | **Local media test bench.** Source catalog, minute-long scenarios, load/soak, acceptance, charts and baseline. |

The [architecture figures](11-diagrams.md) map the internal data path and XC_VM integration as PNG images with editable DOT sources.


## Terms in one line

- **Stream** — one live source with an `<id>`, which the daemon fans out.
- **Fan-out** — serving one incoming stream to many viewers at once.
- **Puller** — the part that pulls the source (fetches the data itself).
- **Ingest** — the reverse mode: a producer pushes data to the daemon.
- **Client surface** — Unix-socket HTTP for media delivery; nginx uses it in the classic mode, while the optional Go front serves public requests.
- **Control surface** — HTTP for the local PHP panel and node agent (stream registration, status).
- **MPEG-TS** — the transport video format, made of 188-byte packets; the daemon's base byte-path format.
- **HLS** — streaming by cutting the stream into short segments + an `.m3u8` playlist.
