# 07. Integration with the XC_VM panel

> How the daemon is embedded in the system: who talks to it, who carries the bytes, how the
> binary is installed and updated. The address reference lives in [03. Endpoints](03-endpoints.md).

The daemon is not a standalone product but a load-bearing "muscle" inside the XC_VM panel.
Around it are four participants: nginx, the PHP panel, the `fanout_sync` daemon, and the
binary-installation mechanism.

## Who talks to whom

![fanout / XC_VM](../assets/architecture/en/04-xcvm-ts.png)

## nginx — carries the bytes out

nginx proxies viewer requests to the **client socket** (`-sock`). The key trick is
`X-Accel-Redirect`: `live.php` authorizes the viewer and **hands nginx an internal URL** of the form

```text
/xc_fanout/<id>?c=<uuid>&prebuffer=<sec>
```

It is precisely `/xc_fanout/<id>` that PHP emits; in an internal `location` nginx rewrites this
path into the daemon's `/live/<id>` and proxies it to `-sock`. After that **nginx carries the
bytes**, and the PHP process is freed: it made the "let in / don't let in" decision and exited.

> ⚠️ The X-Accel target must be **2-segment** (`/xc_fanout/<id>`). The server-wide catch-all
> `rewrite ^/(user)/(pass)/(stream)` in nginx fires on internal redirects too — and a
> 3-segment path (e.g. `/xc_fanout/live/<id>`) it would intercept and parse as
> `user=xc_fanout`/`pass=live` → `INVALID_CREDENTIALS`.

**HLS works differently — the playlist does NOT go through X-Accel.** Segments are
`X-Accel`-redirected to the daemon (`segment.php` → internal `/xc_fanout_hls/<id>_<seq>`), but
the **playlist `index.m3u8` is built by PHP**: `live.php` fetches it from the daemon's client
socket itself (`FanoutClient::hlsPlaylist`), rewrites the relative `<seq>.ts` into tokenized
authorized URLs (`HLSGenerator::tokenizeDaemonPlaylist`, adding `#EXT-X-KEY` when encryption is
in play) and **serves** the result itself. The playlist is polled and small, so PHP is involved
on every poll here — only the segments leave the byte path.

![HLS: playlist and segments](../assets/architecture/en/05-xcvm-hls.png)

## The PHP panel — manages, but doesn't carry video

PHP talks to the **control socket** (`-ctl`):

- **Source registration.** For a pull/proxy channel — `PUT /streams/<id>` with the URL,
  User-Agent, proxy, cookie, and, if needed, the HLS encryption key. For a push channel —
  `PUT /ingest/<id>` (the panel's `StreamProcess` obtains the ingest-socket path before starting
  the ffmpeg-tee stream).
- **Off-air detection.** `GET /streams/<id>` (status) and `GET /probe/<id>?wait=<ms>` (warming
  up the source and waiting for data). If there is no data, the panel shows a "not on air" page,
  replicating the legacy `startProxy` behavior but without letting the viewer hang on a dead
  source.
- **Tearing down channels.** `DELETE /streams/<id>` or `DELETE /ingest/<id>`.
- **"Send message" overlay.** The admin action posts `POST /signal/<uuid>` (via
  `FanoutClient::sendSignal`) to queue a one-shot `drawtext` banner for one viewer; the daemon
  burns it onto that viewer's next HLS segment / a short TS window. Replaces the legacy PHP
  byte-path overlay removed in Phase E.

## fanout_sync — reconciles the viewer list

Under X-Accel, PHP **does not see the moment a viewer disconnects** (the connection is held by
nginx, not PHP). Because of this, `lines_live` rows (the accounting of active views) could
"hang" open.

The solution: `live.php` creates a `lines_live` row with `pid=0` and passes the viewer a
connection-uuid via `?c=<uuid>`. The `fanout_sync` daemon periodically reads
`GET /connections` (the list of uuids of all active live-TS viewers across all streams) and
**closes rows** whose uuid is no longer in that list. The daemon, for its part, reliably detects
disconnects — including by dropping "stuck" viewers on `write_timeout_sec`
(see [04](04-internals.md#guarding-against-stalled-and-idle-viewers)).

> **Closing is not instantaneous.** In the reviewed XC_VM code a pass runs every 10 s,
> and a row has a 20 s connect grace **from creation**. A pass closes it when both
> conditions hold: grace has expired and the uuid is absent from `/connections`.
> For example, a session ending after 3 s may leave its row until roughly age 20–30 s.
> A clean close removes the uuid immediately; a stalled write first needs
> `write_timeout_sec`. Reconciliation skips an unreachable daemon or database, so this
> is not an unconditional cleanup deadline. Conditions were checked against
> [`FanoutSyncCommand` at fa07065](https://github.com/Vateron-Media/XC_VM/blob/fa07065ebcdd83d8532bf95e4f26f13d682dac84/src/Cli/Commands/FanoutSyncCommand.php#L49).
>
> **On an off-air stream the bound is `viewer_idle_timeout_sec`** (30 s) instead of
> `write_timeout_sec`: with nothing being written, the write deadline never arms. Before 0.11.4
> there was no bound at all in that case and the ghost was permanent — see
> [04, "Guarding against stalled and idle viewers"](04-internals.md#guarding-against-stalled-and-idle-viewers).

## Early live-TS closure

Response size alone does not identify a disconnect's cause. For example, the sizes in
[#530](https://github.com/Vateron-Media/XC_VM/issues/530) match complete `Follow` run
boundaries: `1048852 = 376 + 1048476`, `3145804 = 376 + 3 × 1048476`.
Here 376 is two TS packets for PAT/PMT, and 1048476 is 1 MiB rounded down to 188 bytes.
This explains the boundary for that header; it does not prove a session byte limit.

1. Record the **running** daemon's version and configuration: the XC_VM version does
   not determine the fanout version. The installed file answers
   `/home/xc_vm/bin/xc_fanout/xc_fanout -version`; also check `/proc/PID/exe -version`
   for the daemon PID launched with `-sock`, rather than a `remux` process.
2. Enable `viewer` through the panel's `fanout_debug` setting, or a standalone daemon's
   `debug_cats`. CLI flags and `XC_FANOUT_DEBUG` take priority. Repeat the request and
   find `live detach` by stream ID and uuid in
   `/home/xc_vm/bin/xc_fanout/xc_fanout.log` with the standard XC_VM launcher.
3. Distinguish `write stalled past timeout`, `fell behind the ring`,
   `no data for …`, `dropped by panel` and `client closed`: each requires different
   action. nginx's one-hour timeout does not override the daemon's write deadline
   or the ring's retention.
4. Compare `curl --limit-rate` with the source's sustained bitrate: reading slower
   than the source eventually exhausts history. Keep timing, size, curl exit code,
   prebuffer, timeouts and `/connections` snapshots.

## Installing and updating the binary

The sources live in this repository; **compiled binaries are GitHub Release assets** (they are
not committed to the tree, `dist/` is in `.gitignore`). The panel installs and updates the
daemon with the command:

```bash
console.php fanout_binary          # install/update to the latest release
console.php fanout_binary force     # reinstall the same version
```

What happens inside:

1. the version of the installed binary is read (`xc_fanout -version`);
2. it is compared against the tag of the latest release on GitHub;
3. the asset for the machine's architecture is downloaded;
4. its **SHA-256** is verified;
5. the binary is installed **atomically**, and the service keepalive restarts the daemon.

> ⚠️ Restarting the daemon (this update included) **resets its in-memory stream registry**.
> pull streams will be restored on the next viewer, but push/ingest streams will not — not until
> their ffmpeg restarts and calls `PUT /ingest` again. Details and how to force a re-warm —
> [05, "Restart and state recovery"](05-lifecycle.md#restart-and-state-recovery).

More on version releases — [08. Build and release](08-build-release.md).

## Related project documentation

- `XC_VM/docs/xc_fanout.md` in the panel repository — the overall design and the phased cutover
  plan.
- ADR 0002 — phases P2–P3 (fan-out TS, in-memory HLS).
- ADR 0003 — off-air detection and encrypted HLS.
