// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

// Command xc_fanout is the native live-stream fan-out daemon (ADR 0002, P2–P3).
//
// One process serves many streams: it pulls each live source once and fans it
// out to many viewers over GET /live/<id>, and produces HLS in memory. This
// keeps PHP out of the byte path — a viewer is a cheap connection, not a pinned
// worker.
//
// Two HTTP surfaces on separate unix sockets:
//   - -sock (client, nginx-facing): /live/<id>, /hls/<id>/index.m3u8, /hls/<id>/<seq>.ts
//   - -ctl  (control, PHP-only):    PUT/DELETE /streams/<id>  → register/unregister a
//     source; the puller starts on the first viewer and stops after the last leaves.
//
// -id/-source and -id/-in remain for isolated testing (feed one stream at launch).
//
// `xc_fanout remux -i <url> … <playlist>` is a separate mode: the native remuxer
// the panel runs, under this daemon's supervisor, in place of a copy-only ffmpeg.
package fanoutcmd

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/config"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/defaults"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/gateway"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/ingest"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/puller"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/server"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/supervisor"
)

// version is stamped at build time via -ldflags "-X main.version=...".
var version = "dev"

// OS boundaries stay replaceable so failures can be exercised without filesystem races.
var (
	readBuildInfo      = debug.ReadBuildInfo
	readMemoryInfo     = os.ReadFile
	detectMemoryBudget = memoryBudget
	statConfigFile     = os.Stat
	listenUnixSocket   = net.Listen
	chmodUnixSocket    = os.Chmod
	mkdirSocketDir     = os.Mkdir
	shutdownHTTP       = (*http.Server).Shutdown
)

// attribution is the notice required by LICENSE-ADDITIONAL-TERMS.md (§7(b)/(c)
// of the AGPL): printed by -version and at the top of -h, and it must be
// preserved in modified versions.
const attribution = "XC_VM_Fanout — Copyright (C) 2026 Vateron Media — https://github.com/Vateron-Media/XC_VM_Fanout — Licensed under AGPL-3.0"

func Main(ver string) {
	version = ver
	// `xc_fanout remux …` is the native remuxer the panel runs in place of a
	// copy-only ffmpeg (see internal/media/remux). It is a separate process with its
	// own flags, dispatched before the daemon's are parsed.
	if len(os.Args) > 1 && os.Args[1] == "remux" {
		os.Exit(runRemux(os.Args[2:]))
	}
	// The daemon creates control sockets, config/state and operator logs. Start
	// private; the nginx-facing sockets are widened explicitly after bind.
	syscall.Umask(0o077)

	sock := flag.String("sock", "/home/xc_vm/bin/xc_fanout/sockets/http.sock", "client unix socket (nginx-facing)")
	ctl := flag.String("ctl", "", "control unix socket (PHP-only), e.g. /home/xc_vm/bin/xc_fanout/sockets/control.sock; empty = no control API")
	ingestDir := flag.String("ingestdir", "", "dir for per-stream push-fed ingest sockets (non-proxy tee); empty = <sock dir>/ingest")
	filesDir := flag.String("filesdir", "", "dir the panel writes VOD/timeshift file manifests to; empty = <sock dir>/files")
	fileRoots := flag.String("fileroots", "/home/xc_vm/content", "comma-separated dirs a file manifest's parts may lie under (the panel's VOD and archive)")
	id := flag.String("id", "", "stream id to feed at launch (testing; empty = serve only)")
	in := flag.String("in", "", "input file for -id, or - for stdin (testing)")
	source := flag.String("source", "", "comma-separated source URLs for -id (testing)")
	ua := flag.String("ua", "", "source User-Agent")
	proxy := flag.String("proxy", "", "source HTTP proxy host:port")
	cookie := flag.String("cookie", "", "source Cookie header")
	ffmpeg := flag.String("ffmpeg", "ffmpeg", "ffmpeg binary path (for the admin \"send message\" overlay)")
	font := flag.String("font", "", "font file for the admin \"send message\" drawtext overlay; empty disables the overlay")
	debug := flag.Bool("debug", false, "verbose debug log: narrate stream/puller/viewer/HLS/ingest/monitor activity and periodic per-stream state (also enabled by XC_FANOUT_DEBUG=1)")
	debugCats := flag.String("debug-cats", "", "limit the debug log to these categories, comma-separated (e.g. \"puller,monitor\"); empty means every category. Also settable as XC_FANOUT_DEBUG=puller,monitor")
	statsEvery := flag.Int("debug-stats", 5, "seconds between periodic per-stream state snapshots in debug mode (0 disables the snapshot)")
	// Operator tuning (prebuffer, HLS window, grace, write timeout, chunk, maxgop,
	// TLS) is NOT flags any more — the panel never set them. It lives in the JSON
	// config below, which the daemon self-creates, self-heals (backfills missing
	// keys), and polls. See internal/fanout/config.
	configPath := flag.String("config", "/home/xc_vm/bin/xc_fanout/config.json", "operator-tuning JSON (prebuffer_max_sec, hls_target_sec, hls_window, grace_sec, write_timeout_sec, chunk_bytes, max_gop_bytes, source_insecure, source_backend). Self-created with defaults if absent; missing keys backfilled; polled and applied live. Empty disables the file (built-in defaults are used)")
	configInterval := flag.Int("config-interval", 60, "seconds between config-file reloads (re-read only when the file's mtime changes)")
	driverConfig := flag.String("driver-config", "/etc/xc_vm/fanout-drivers.json", "root-owned JSON map of structured driver IDs to absolute executable paths; missing or empty disables module drivers")
	encoderConfig := flag.String("encoder-config", "/etc/xc_vm/fanout-encoders.json", "root-owned JSON map of encoder IDs to trusted absolute ffmpeg paths; missing or empty allows only -ffmpeg")
	gw := flag.String("gw", "", "segment gateway unix socket (nginx-only, Phase 12), e.g. /home/xc_vm/bin/xc_fanout/sockets/gw.sock; empty = no gateway")
	gwPolicy := flag.String("gw-policy", "/home/xc_vm/tmp/gateway/policy.json", "the panel's segment gateway policy (written every minute by cron:cache)")
	gwState := flag.String("gw-state", "/home/xc_vm/bin/xc_fanout/gateway_shadow.json", "where the gateway keeps its shadow comparison with PHP across restarts; empty = in memory")
	frontAddr := flag.String("front", "", "enable the single-binary LB front (serve-only, replaces nginx); any non-empty value enables it and the ports come from -front-ports-http/-https; empty = no front (nginx serves)")
	frontCert := flag.String("front-cert", "/home/xc_vm/bin/nginx/conf/server.crt", "TLS certificate for -front (certbot's)")
	frontKey := flag.String("front-key", "/home/xc_vm/bin/nginx/conf/server.key", "TLS private key for -front")
	frontNginx := flag.String("front-nginx", "http://127.0.0.1:8080", "backend the front reverse-proxies non-serve requests to during the nginx transition")
	frontWebroot := flag.String("front-webroot", "/home/xc_vm/certbot-webroot", "certbot webroot the front serves /.well-known/acme-challenge/ from")
	frontRealip := flag.String("front-realip", "/home/xc_vm/bin/nginx/conf/realip_cdn.conf,/home/xc_vm/bin/nginx/conf/realip_cloudflare.conf,/home/xc_vm/bin/nginx/conf/realip_xc_vm.conf", "comma-separated nginx set_real_ip_from conf files the front trusts to resolve the viewer IP")
	frontPortsHTTP := flag.String("front-ports-http", "/home/xc_vm/bin/nginx/conf/ports/http.conf", "nginx ports/http.conf the front reads its plain-HTTP listen ports from")
	frontPortsHTTPS := flag.String("front-ports-https", "/home/xc_vm/bin/nginx/conf/ports/https.conf", "nginx ports/https.conf the front reads its TLS listen ports from")
	frontImages := flag.String("front-images", "/home/xc_vm/storage/images/", "dir the front serves /images/ from in-process (nginx's storage/images alias); empty proxies /images to nginx")
	frontStreams := flag.String("front-streams", "/home/xc_vm/content/streams/", "STREAMS_PATH dir the front writes /progress files (<id>_.progress) under; empty leaves /progress to nginx")
	frontAgentSock := flag.String("front-agent-sock", "", "agent unix socket the front proxies /xfile to (the Go owner side); empty leaves /xfile to nginx during the transition")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Usage = func() {
		out := flag.CommandLine.Output()
		fmt.Fprintln(out, attribution)
		fmt.Fprintf(out, "\nUsage of %s:\n", os.Args[0])
		flag.PrintDefaults()
	}
	flag.Parse()

	// A leftover positional word is never a daemon launch — refuse it instead of
	// silently ignoring it. flag.Parse stops at the first non-flag argument, so
	// `xc_fanout version`, `xc_fanout status`, or the panel's
	// `xc_fanout remux -i … <playlist>` line handed to a binary from BEFORE the
	// native remuxer, all used to fall straight through into a full daemon on the
	// DEFAULT -sock path. On a production node that second instance took the
	// running daemon's client socket (see listenUnix) and the whole node went
	// dark. Exit 2, the same "bad usage" status the remux mode uses.
	if flag.NArg() > 0 {
		out := flag.CommandLine.Output()
		fmt.Fprintf(out, "%s: unknown command %q — this binary takes flags only (and `remux`, see -h)\n", os.Args[0], flag.Arg(0))
		flag.Usage()
		os.Exit(2)
	}

	if *showVersion {
		fmt.Println(buildVersion())
		return
	}
	if err := restrictDaemonLog(os.Stderr); err != nil {
		log.Fatalf("daemon log permissions: %v", err)
	}

	// Debug mode: -debug/-debug-cats, or XC_FANOUT_DEBUG. When on, switch the
	// standard logger to microsecond timestamps so the timing of events (a slow
	// probe, a stalled viewer, reconnect backoff) is legible.
	//
	// The environment variable carries either meaning: "1" is every category, as
	// it always was, and a category list narrows it. That matters on a node with
	// hundreds of channels, where the full narration is too much to read and the
	// interesting subsystem is buried in it.
	// debugPinned records that the CLI or environment asked for debug. When set,
	// the panel's debug_cats config key is ignored, so a developer running with
	// -debug is never quietly turned off by whatever the node's config says.
	debugPinned := false
	if cats := debugSpec(*debug, *debugCats, os.Getenv("XC_FANOUT_DEBUG")); cats != "" {
		dlog.EnableCats(cats)
		debugPinned = true
		log.SetFlags(log.LstdFlags | log.Lmicroseconds)
		if on := dlog.Cats(); len(on) > 0 {
			dlog.Logf("boot", "debug mode on (categories: %s); version=%s pid=%d", strings.Join(on, ","), buildVersion(), os.Getpid())
		} else {
			dlog.Logf("boot", "debug mode on (all categories); version=%s pid=%d", buildVersion(), os.Getpid())
		}
	}

	// Tighten GC growth so the heap tracks the working set instead of ballooning
	// between collections. The soft memory limit is applied once the config is
	// loaded below, since an operator may pin it there (mem_limit_mb).
	applyGCPercent()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Operator tuning comes from the panel-editable JSON config (the CLI no longer
	// carries these knobs). Load self-creates a missing file with the built-in
	// defaults and backfills any key an older panel omitted; an empty -config or a
	// malformed file falls back to the built-in defaults. The daemon then polls the
	// file and applies changes live (prebuffer/HLS retune existing streams).
	cfg := config.Defaults()
	var startupCfg *config.Values // the boot tuning, once it is known to be real
	if *configPath != "" {
		if v, wrote, err := config.Load(*configPath); err != nil {
			log.Printf("config: %v (using built-in defaults)", err)
		} else {
			cfg = v
			startupCfg = &cfg
			if wrote {
				log.Printf("config: seeded/backfilled %s", *configPath)
			}
		}
	}

	// Debug narration can be set by the panel through config.json (debug_cats),
	// so a fresh boot on a node the operator has left in debug comes up narrating
	// — no flag, no restart. Skipped when the CLI already pinned it.
	applyDebugCats(cfg.DebugCats, debugPinned)

	// Bound the runtime's memory footprint: a soft heap limit from the operator's
	// budget (or the cgroup/host one), plus the periodic idle-heap scavenge below
	// so freed pages actually return to the OS. Both are O(1) in stream count.
	applyMemLimit(cfg.MemLimitMB)
	drivers, err := supervisor.LoadDriverConfig(*driverConfig)
	if err != nil {
		log.Fatalf("driver config: %v", err)
	}
	encoders, err := supervisor.LoadEncoderConfig(*encoderConfig)
	if err != nil {
		log.Fatalf("encoder config: %v", err)
	}

	mgr := server.NewManager(cfg.MaxGOPBytes, int64(cfg.PrebufferMaxSec)*1000, cfg.HLSTargetSec, cfg.HLSWindow, time.Duration(cfg.GraceSec)*time.Second)
	mgr.ApplyConfig(cfg) // also stamps write-timeout, source-insecure and chunk from the config
	idir := *ingestDir
	if idir == "" {
		idir = filepath.Join(filepath.Dir(*sock), "ingest")
	}
	if err := os.MkdirAll(idir, 0o755); err != nil {
		log.Fatalf("create ingest directory %s: %v", idir, err)
	}
	mgr.SetIngestDir(idir)
	fdir := *filesDir
	if fdir == "" {
		fdir = filepath.Join(filepath.Dir(*sock), "files")
	}
	if err := os.MkdirAll(fdir, 0o750); err != nil {
		log.Fatalf("create manifest directory %s: %v", fdir, err)
	}
	mgr.SetFilesDir(fdir)
	mgr.SetFileRoots(strings.Split(*fileRoots, ","))
	mgr.SweepManifests(ctx.Done())
	mgr.SetOverlay(*ffmpeg, *font) // admin "send message" drawtext overlay (no font ⇒ disabled)
	// Encoder supervision is always wired, and does nothing on its own: a stream
	// is supervised only once the panel hands it over, and the daemon accepts a
	// hand-over only while config.json says `supervise: true` — a live setting,
	// so the panel can turn it on without a daemon restart dropping every viewer.
	mgr.EnableSupervisionWithDrivers(*ffmpeg, drivers, encoders)
	mgr.StartEvents(ctx)                                                                     // monitor transitions for the node's agent (GET /events)
	mgr.StartReaper(ctx)                                                                     // idle-stop sweep for control-managed streams (TS + HLS)
	mgr.StartMemoryScavenger(ctx, defaults.MemScavengeInterval, defaults.MemScavengeIdleMin) // return idle heap to the OS
	dlog.Logf("boot", "config: supervise=%v sock=%s ctl=%s ingestdir=%s prebuffer-max=%ds hls=%.1fs/%dseg grace=%ds write-timeout=%ds viewer-idle=%ds chunk=%dB maxgop=%dB insecure=%v backend=%s overlay=%v",
		cfg.Supervise, *sock, *ctl, idir, cfg.PrebufferMaxSec, cfg.HLSTargetSec, cfg.HLSWindow, cfg.GraceSec, cfg.WriteTimeoutSec, cfg.ViewerIdleTimeoutSec, cfg.ChunkBytes, cfg.MaxGOPBytes, cfg.SourceInsecure, cfg.SourceBackend, *font != "")
	mgr.StartDebugStats(ctx, time.Duration(*statsEvery)*time.Second) // periodic per-stream snapshot (debug only)

	if *configPath != "" {
		go pollConfig(ctx, *configPath, time.Duration(*configInterval)*time.Second, mgr, startupCfg, debugPinned)
	}

	clientSrv, cleanupClient := serveUnix(*sock, mgr.ClientHandler())
	ctlSrv, cleanupCtl := (*http.Server)(nil), func() {}
	if *ctl != "" {
		ctlSrv, cleanupCtl = serveUnixMode(*ctl, 0o600, mgr.ControlHandler())
	}
	// The segment gateway drives both surfaces below, so build it once if either
	// wants it: the unix socket nginx proxies to (-gw), and/or the public TLS
	// front that serves it in-process (-front).
	var gws *gateway.Server
	if *gw != "" || *frontAddr != "" {
		gws = gateway.NewServer(*gwPolicy, mgr.ClientHandler(), mgr)
		gws.KeepShadowIn(*gwState)
	}
	// The segment gateway is optional: without its socket nginx sends /hls/ and
	// /key/ to PHP as before, so a socket it cannot bind is logged, not fatal.
	gwSrv, cleanupGw := (*http.Server)(nil), func() {}
	if *gw != "" {
		if srv, cleanup, err := listenUnix(*gw, gws); err != nil {
			log.Printf("gateway: %v; PHP serves /hls/ and /key/", err)
		} else {
			gwSrv, cleanupGw = srv, cleanup
		}
	}
	// The public HTTPS front (single-binary LB) is opt-in and non-fatal the same
	// way: if it cannot start, nginx keeps serving the node.
	frontStop := func() {}
	if *frontAddr != "" {
		if stop, err := serveFront(gws, *frontNginx, *frontWebroot, *frontCert, *frontKey, *frontRealip, *frontImages, *frontStreams, *frontAgentSock, *frontPortsHTTP, *frontPortsHTTPS); err != nil {
			log.Printf("front: %v; nginx keeps serving", err)
		} else {
			frontStop = stop
		}
	}

	// Optional launch-time feed for isolated testing.
	if *id != "" {
		st := mgr.GetOrCreate(*id)
		switch {
		case *source != "":
			// Pinned launch feed: runs through the Manager like a control-managed
			// source (so status/running/reaper stay consistent), just without
			// waiting for a viewer.
			src := puller.Source{
				URLs:      splitCSV(*source),
				UserAgent: *ua,
				Proxy:     *proxy,
				Cookie:    *cookie,
				FfmpegBin: *ffmpeg,
			}
			mgr.RunPinned(ctx, *id, src, cfg.ChunkBytes)
		case *in != "":
			go func() {
				r := os.Stdin
				if *in != "-" {
					f, err := os.Open(*in)
					if err != nil {
						log.Fatalf("open %s: %v", *in, err)
					}
					defer dlog.Close("ingest", *in, f)
					if err := ingest.Copy(f, cfg.ChunkBytes, st.Publish); err != nil && !errors.Is(err, io.EOF) {
						dlog.Errorf("ingest", "id=%s read path=%s: %v", *id, *in, err)
					}
				} else {
					if err := ingest.Copy(r, cfg.ChunkBytes, st.Publish); err != nil && !errors.Is(err, io.EOF) {
						dlog.Errorf("ingest", "id=%s read stdin: %v", *id, err)
					}
				}
				log.Printf("ingest for id=%s finished", *id)
			}()
		}
	}

	<-ctx.Done()

	// Drain the public front first so no new viewer arrives while the surfaces
	// behind it are closing (frontStop ends the port watch and drains every
	// listener; it is a no-op when the front was not started).
	frontStop()
	if gwSrv != nil {
		gwCtx, gwCancel := context.WithTimeout(context.Background(), shutdownGrace)
		if err := shutdownHTTP(gwSrv, gwCtx); err != nil {
			dlog.Errorf("shutdown", "gateway: %v", err)
			dlog.Close("shutdown", "gateway", gwSrv)
		}
		gwCancel()
	}
	cleanupGw()
	shutdownDaemon(ctlSrv, clientSrv, func() {
		// Stop watching the encoders but LEAVE THEM RUNNING. They are orphaned, not
		// killed, and the next daemon adopts them (internal/fanout/supervisor/adopt.go), so a
		// restart or an upgrade costs the viewers nothing. Killing them here would take
		// every channel on this node off air for the length of the restart.
		if n := mgr.DetachSupervision(); n > 0 {
			log.Printf("monitor: detached %d encoder(s), left running for the next daemon to adopt", n)
		}
	}, shutdownGrace)
	cleanupClient()
	cleanupCtl()
}

// shutdownGrace is how long each HTTP surface is given to drain on the way out.
const shutdownGrace = 2 * time.Second

// shutdownDaemon stops the two HTTP surfaces and detaches encoder supervision,
// in the one order that cannot orphan an encoder: the CONTROL surface first,
// then supervision, then the client surface.
//
// Detaching first left the control socket accepting for as long as the rest of
// the shutdown took — the full grace period on a node with viewers, because a
// live-TS viewer is never idle. A DELETE /monitor/<id> arriving in that window
// found an already-emptied process table, so Release returned false and the
// handler still answered 204. The encoder is its own process group and is not
// tied to the daemon's context, so it kept running, with its pid file; the
// panel took the 204 for a stop and never handed the channel to the next
// daemon, and nothing adopted or reaped the process while it held the provider
// connection and went on writing HLS for a "stopped" channel.
//
// Each surface gets its own grace: the control API drains in milliseconds (the
// panel's requests are short), and giving it a share of the client's budget
// would only cut the drain viewers actually benefit from.
func shutdownDaemon(ctlSrv, clientSrv *http.Server, detach func(), grace time.Duration) {
	shutdown := func(srv *http.Server) {
		if srv == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), grace)
		defer cancel()
		if err := shutdownHTTP(srv, ctx); err != nil {
			dlog.Errorf("shutdown", "HTTP surface: %v", err)
			dlog.Close("shutdown", "HTTP surface", srv)
		}
	}
	shutdown(ctlSrv)
	detach()
	shutdown(clientSrv)
}

// pollConfig re-reads the operator-tuning file every `every` and applies it when
// the file changes. It is gated on (mtime, size), so a steady file costs one
// stat per tick. A read or parse error is logged and the current tuning kept —
// a bad config (or a mid-write torn read) never interrupts streaming — and the
// gate is left where it was so the next tick really does retry.
// If the file is deleted out from under a running daemon it is recreated,
// preserving the running tuning (or the built-in defaults if nothing has loaded
// yet), so the self-healing contract holds at runtime, not just at startup.
// `startup` is the tuning main loaded at boot, so that contract also holds in
// the first interval, before any tick has run.
// configApplier is the part of the Manager the poll loop drives. It is an
// interface so the loop's gating can be tested without a live stream registry.
type configApplier interface {
	ApplyConfig(config.Values)
}

func pollConfig(ctx context.Context, path string, every time.Duration, mgr configApplier, startup *config.Values, debugPinned bool) {
	stat := statConfigFile
	if every < time.Second {
		every = time.Second
	}
	t := time.NewTicker(every)
	defer t.Stop()
	var lastMod time.Time
	var lastSize int64
	current := startup // last applied tuning (the boot one to begin with), or nil
	if current != nil {
		// Seed the gate from the file the daemon booted with, so the first tick
		// is not a pointless re-apply of what is already in force.
		if fi, err := stat(path); err == nil {
			lastMod, lastSize = fi.ModTime(), fi.Size()
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fi, err := stat(path)
			if err != nil {
				if !os.IsNotExist(err) {
					dlog.Errorf("config", "stat config path=%s: %v", path, err)
					continue // unreadable (perms, etc.): keep current, retry next tick
				}
				// Deleted at runtime — recreate it so the self-healing contract
				// holds. Preserve the running tuning if we have it; otherwise fall
				// back to the built-in defaults (config.Load self-creates them).
				if current != nil {
					if werr := config.Save(path, *current); werr != nil {
						log.Printf("config: recreate %s failed: %v", path, werr)
						continue
					}
					dlog.Logf("config", "recreated %s after deletion (kept running tuning)", path)
				} else {
					v, _, lerr := config.Load(path)
					if lerr != nil {
						log.Printf("config: recreate %s failed: %v", path, lerr)
						continue
					}
					current = &v
					mgr.ApplyConfig(v)
					applyDebugCats(v.DebugCats, debugPinned)
					dlog.Logf("config", "recreated %s after deletion (defaults)", path)
				}
				if nfi, serr := stat(path); serr == nil {
					lastMod, lastSize = nfi.ModTime(), nfi.Size() // re-arm the gate on the recreated file
				}
				continue
			}
			if fi.ModTime().Equal(lastMod) && fi.Size() == lastSize {
				continue
			}
			v, _, err := config.Load(path)
			if err != nil {
				// Do NOT arm the gate here. The panel writes this file
				// non-atomically (truncate, then write) and Linux stamps mtime
				// from the coarse clock, so a poll landing mid-write read an
				// empty file, failed, and armed the gate with the very mtime the
				// completed write then carried — every later tick saw "no
				// change" and the admin's edit was lost until the next save.
				log.Printf("config reload: %v (keeping current tuning)", err)
				continue
			}
			lastMod, lastSize = fi.ModTime(), fi.Size()
			current = &v
			mgr.ApplyConfig(v)
			applyMemLimit(v.MemLimitMB)
			applyDebugCats(v.DebugCats, debugPinned)
			dlog.Logf("config", "applied %s: supervise=%v prebuffer-max=%ds hls=%.1fs/%dseg grace=%ds write-timeout=%ds viewer-idle=%ds backend=%s",
				path, v.Supervise, v.PrebufferMaxSec, v.HLSTargetSec, v.HLSWindow, v.GraceSec, v.WriteTimeoutSec, v.ViewerIdleTimeoutSec, v.SourceBackend)
		}
	}
}

// serveUnix starts an HTTP server on a fresh unix socket and returns it with a
// cleanup that removes the socket file. A socket the daemon cannot bind is
// fatal: without it nginx has nothing to reach.
func serveUnix(path string, h http.Handler) (*http.Server, func()) {
	return serveUnixMode(path, 0o660, h)
}

func serveUnixMode(path string, mode os.FileMode, h http.Handler) (*http.Server, func()) {
	srv, cleanup, err := listenUnixMode(path, mode, h)
	if err != nil {
		log.Fatal(err)
	}
	return srv, cleanup
}

// unixIdleTimeout is how long a unix-socket connection may sit idle between
// requests: longer than the agent's own idle close (clusteragent.
// FanoutIdleConn) and nginx's upstream keepalive, so a client normally closes
// first and this only reaps what a client abandoned.
var unixIdleTimeout = 2 * time.Minute

// listenUnix binds path and serves h on it, returning the server and a cleanup
// that removes the socket file.
//
// Binding a unix socket means unlinking whatever is at the path first, which is
// how the daemon heals after its own unclean exit: a SIGKILLed instance leaves
// the file behind and nothing else will ever remove it. Done blind, though, that
// unlink also takes the socket of a daemon that is still RUNNING and serving
// nginx — the whole node then reaches an instance with an empty registry, every
// /live and /hls request 404s, and when the impostor stops it takes the path
// with it. So probe first: if something ANSWERS on the path, another daemon owns
// it and this one refuses rather than evicting it. Only a dead file is removed.
func listenUnix(path string, h http.Handler) (*http.Server, func(), error) {
	return listenUnixMode(path, 0o660, h)
}

func listenUnixMode(path string, mode os.FileMode, h http.Handler) (*http.Server, func(), error) {
	if dir := filepath.Dir(path); dir != "" {
		if err := makeSocketDir(dir); err != nil {
			return nil, nil, fmt.Errorf("socket directory %s: %w", dir, err)
		}
	}
	if socketAnswers(path) {
		return nil, nil, fmt.Errorf("listen %s: another xc_fanout is already listening there; refusing to take its socket", path)
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, nil, fmt.Errorf("remove stale socket %s: %w", path, err)
	}
	ln, err := listenUnixSocket("unix", path)
	if err != nil {
		return nil, nil, fmt.Errorf("listen %s: %w", path, err)
	}
	if err := chmodUnixSocket(path, mode); err != nil {
		return nil, nil, errors.Join(fmt.Errorf("chmod %s: %w", path, err), ln.Close())
	}
	owned := &ownedListener{Listener: ln}

	// IdleTimeout closes a kept-alive connection no request came on for that
	// long. It runs only between requests, so neither a live-TS response nor
	// the agent's /events long-poll is cut by it; without it every connection
	// a client left idle (and never closed) held an fd and a goroutine here
	// for the daemon's life.
	srv := &http.Server{Handler: h, ReadHeaderTimeout: defaults.HTTPReadHeaderTimeout, IdleTimeout: unixIdleTimeout}
	go func() {
		if err := srv.Serve(owned); err != nil && err != http.ErrServerClosed {
			log.Fatalf("serve %s: %v", path, err)
		}
	}()
	log.Printf("xc_fanout listening on unix:%s", path)
	// Closing the listener is what unlinks the socket — it owns the file it
	// created — so once Shutdown has run there is nothing left to remove, and
	// removing the path BY NAME anyway is how an exiting daemon used to delete
	// its REPLACEMENT's socket: Shutdown gets two seconds, and a daemon still
	// inside it when the new instance binds the same path took the new socket
	// with it, leaving nginx with nothing to reach and a healthy daemon behind
	// it. So clean up only while we still hold the listener, when the path can
	// only be our own socket.
	return srv, func() {
		if !owned.closed.Load() {
			dlog.Remove("socket", path)
		}
	}, nil
}

// The launcher may have opened a regular log file before our private umask.
func restrictDaemonLog(f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Mode().IsRegular() {
		return f.Chmod(0o600)
	}
	return nil
}

// Set traversal permissions only on directories we create under the private umask.
func makeSocketDir(dir string) error {
	err := mkdirSocketDir(dir, 0o755)
	if errors.Is(err, os.ErrNotExist) {
		if err := makeSocketDir(filepath.Dir(dir)); err != nil {
			return err
		}
		err = mkdirSocketDir(dir, 0o755)
	}
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return os.Chmod(dir, 0o755)
}

// ownedListener records that the socket file has been unlinked — which is what
// closing a unix listener does — before it can happen, so the cleanup above can
// never race the close and delete a path that by then belongs to someone else.
type ownedListener struct {
	net.Listener
	closed atomic.Bool
}

func (l *ownedListener) Close() error {
	l.closed.Store(true)
	return l.Listener.Close()
}

// socketAnswers reports whether a connection can be made to path right now, i.e.
// whether a live daemon is serving it. A socket file with no listener behind it
// (an unclean exit) refuses the connection immediately and reads as free, which
// is what keeps the self-heal working.
func socketAnswers(path string) bool {
	c, err := net.DialTimeout("unix", path, defaults.SocketProbeTimeout)
	if err != nil {
		return false
	}
	dlog.Close("socket", path, c)
	return true
}

// buildVersion returns the ldflags-stamped version, or—when the binary was
// built without -ldflags "-X main.version=…" (a plain `go build`, so version is
// still "dev")—falls back to the VCS revision the Go toolchain embeds, so a
// hand-built binary still identifies its commit instead of a bare "dev".
func buildVersion() string {
	if version != "dev" {
		return version
	}
	bi, ok := readBuildInfo()
	if !ok {
		return version
	}
	var rev, dirty string
	for _, s := range bi.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			if s.Value == "true" {
				dirty = "-dirty"
			}
		}
	}
	if rev == "" {
		return version
	}
	if len(rev) > 12 {
		rev = rev[:12]
	}
	return "dev+" + rev + dirty
}

// applyGCPercent tightens GC growth (GOGC): the heap may grow this percent over
// the live set before a collection. The default 100 lets the heap reach ~2× live
// between GCs, which on a many-stream fan-out is a large RSS swing on top of a
// working set already inflated by GOP append-growth capacity. An explicit GOGC in
// the environment always wins. Set once at boot; it is not a per-config knob.
func applyGCPercent() {
	if os.Getenv("GOGC") != "" {
		return
	}
	debug.SetGCPercent(defaults.GCPercent)
	log.Printf("mem: GC target set to %d%% (GOGC) for a tighter heap", defaults.GCPercent)
}

// applyMemLimit sets the Go soft memory limit (debug.SetMemoryLimit / GOMEMLIMIT).
// It is a ceiling, not a reservation: the GC only intensifies as usage nears it,
// so a working set well under it never feels it. Skipped entirely when GOMEMLIMIT
// is set in the environment, so an explicit operator override always wins.
//
// The budget, in order: mem_limit_mb from the config when set, else the cgroup
// limit this process actually runs under, else a share of the box's RAM. The
// host fallback deliberately claims a smaller share than a cgroup one — a cgroup
// limit is this daemon's own budget, whereas the machine is shared with nginx,
// MySQL, PHP-FPM and one ffmpeg per stream, and taking 80% of it lets the fan-out
// grow until it starves the processes feeding it. Safe to call again on a config
// reload; the limit is re-applied live.
func applyMemLimit(explicitMB int) {
	if os.Getenv("GOMEMLIMIT") != "" {
		return // operator set it explicitly; the runtime already applied it
	}
	if explicitMB > 0 {
		if appliedMemLimit.Swap(int64(explicitMB)<<20) != int64(explicitMB)<<20 {
			debug.SetMemoryLimit(int64(explicitMB) << 20)
			log.Printf("mem: soft limit %d MiB (mem_limit_mb)", explicitMB)
		}
		return
	}
	budget, source, fraction := detectMemoryBudget()
	if budget <= 0 {
		log.Printf("mem: could not detect a memory budget; no soft limit set")
		return
	}
	limit := int64(float64(budget) * fraction)
	if appliedMemLimit.Swap(limit) == limit {
		return // unchanged: every config poll re-applies, but only a change is news
	}
	debug.SetMemoryLimit(limit)
	log.Printf("mem: soft limit %d MiB (%.0f%% of %d MiB %s); periodic idle-heap scavenge on",
		limit>>20, fraction*100, budget>>20, source)
}

// appliedMemLimit is the limit currently in force, so a config reload that does
// not change it is a no-op rather than a repeated log line.
var appliedMemLimit atomic.Int64

// memoryBudget returns the memory this process should size its soft limit
// against, a label for it, and the fraction of it to claim: the cgroup limit the
// daemon actually runs under when there is a finite one, else the physical RAM
// from /proc/meminfo. Returns 0 if neither can be read.
func memoryBudget() (int64, string, float64) {
	return memoryBudgetFrom(cgroupRoot, procSelfCgroup, physicalMemoryBytes())
}

// cgroupRoot and procSelfCgroup are where the cgroup facts live on a running
// node; a test points memoryBudgetFrom at a fixture tree instead.
const (
	cgroupRoot     = "/sys/fs/cgroup"
	procSelfCgroup = "/proc/self/cgroup"
)

func memoryBudgetFrom(root, procCgroup string, host int64) (int64, string, float64) {
	if v, src := cgroupMemoryLimit(root, procCgroup, host); v > 0 {
		return v, src, defaults.MemLimitFraction
	}
	if host > 0 {
		return host, "system RAM", defaults.MemLimitHostFraction
	}
	return 0, "", 0
}

// cgroupMemoryLimit is the tightest finite memory ceiling in force for this
// process, found by walking from its OWN cgroup up to the root.
//
// Reading only the root cgroup's files, as this used to, sees a limit only
// inside a container namespace where the root IS the container's cgroup. On an
// ordinary cgroup v2 host the root has no memory.max at all and a unit's
// MemoryMax lives at /sys/fs/cgroup/system.slice/<unit>/memory.max, so a daemon
// run under `MemoryMax=2G` on a 16 GB box was given a soft limit of 8 GB: the
// GC never tightened, and the kernel OOM-killed the daemon at 2 GB with every
// viewer on the node attached. A v1 parent-slice limit was missed the same way.
func cgroupMemoryLimit(root, procCgroup string, host int64) (int64, string) {
	v2, v1 := cgroupPaths(procCgroup)
	best, src := int64(0), ""
	take := func(v int64, label string) {
		if v > 0 && (best == 0 || v < best) {
			best, src = v, label
		}
	}
	// cgroup v2: a finite memory.max is the real ceiling the OOM killer enforces.
	for _, dir := range cgroupAncestors(v2) {
		if v, ok := readCgroupV2Max(filepath.Join(root, dir, "memory.max")); ok {
			take(v, "cgroup v2 limit")
		}
	}
	for _, dir := range cgroupAncestors(v1) {
		if v, ok := readCgroupV1Limit(filepath.Join(root, "memory", dir, "memory.limit_in_bytes"), host); ok {
			take(v, "cgroup v1 limit")
		}
	}
	return best, src
}

// cgroupPaths reads /proc/self/cgroup for this process's cgroup path on the
// unified (v2) hierarchy and on v1's memory controller. Either falls back to
// "/", which is the root-only lookup this did before and the right answer
// inside a cgroup namespace.
func cgroupPaths(procCgroup string) (v2, v1 string) {
	v2, v1 = "/", "/"
	b, err := os.ReadFile(procCgroup)
	if err != nil {
		return v2, v1
	}
	for _, line := range strings.Split(string(b), "\n") {
		// hierarchy-ID:controller-list:path — "0::/…" is the unified hierarchy.
		f := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(f) != 3 || f[2] == "" {
			continue
		}
		if f[1] == "" {
			v2 = f[2]
			continue
		}
		for _, c := range strings.Split(f[1], ",") {
			if c == "memory" {
				v1 = f[2]
			}
		}
	}
	return v2, v1
}

// cgroupAncestors lists a cgroup path and every parent up to the root, nearest
// first. A limit set on a parent slice binds this process just as much as one
// on its own cgroup.
func cgroupAncestors(p string) []string {
	if p == "" || p[0] != '/' {
		p = "/" + p
	}
	p = path.Clean(p)
	out := []string{p}
	for p != "/" {
		p = path.Dir(p)
		out = append(out, p)
	}
	return out
}

// readCgroupV2Max reads a v2 memory.max, where no limit is the word "max".
func readCgroupV2Max(path string) (int64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	s := strings.TrimSpace(string(b))
	if s == "" || s == "max" {
		return 0, false
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 {
		return 0, false
	}
	return v, true
}

// readCgroupV1Limit reads a v1 memory.limit_in_bytes. "unlimited" there is a
// sentinel near the int64 ceiling rather than a keyword, so treat any limit at
// or above physical RAM as no limit at all instead of reading it as a budget.
func readCgroupV1Limit(path string, host int64) (int64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	v, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil || v <= 0 {
		return 0, false
	}
	if host > 0 && v >= host {
		return 0, false
	}
	return v, true
}

// physicalMemoryBytes reads MemTotal (kB) from /proc/meminfo, or 0.
func physicalMemoryBytes() int64 {
	b, err := readMemoryInfo("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		f := strings.Fields(line) // ["MemTotal:", "4004156", "kB"]
		if len(f) >= 2 {
			if kb, err := strconv.ParseInt(f[1], 10, 64); err == nil && kb > 0 {
				return kb * 1024
			}
		}
	}
	return 0
}

// applyDebugCats sets the debug narration from the config file's debug_cats,
// unless the daemon was started with -debug/-debug-cats/XC_FANOUT_DEBUG, which
// pins the selection. It logs only a real transition — off→on, on→off, or a
// changed category set — so a steady config does not narrate on every poll, and
// it switches the standard logger to microsecond timestamps while debug is on so
// event timing (a slow probe, reconnect backoff, a stalled viewer) is legible.
func applyDebugCats(spec string, pinned bool) {
	if pinned {
		return
	}
	wasOn, before := dlog.On(), strings.Join(dlog.Cats(), ",")
	dlog.EnableCats(spec)
	nowOn, after := dlog.On(), strings.Join(dlog.Cats(), ",")
	if wasOn == nowOn && before == after {
		return // no change since last time
	}
	switch {
	case nowOn && len(dlog.Cats()) > 0:
		log.SetFlags(log.LstdFlags | log.Lmicroseconds)
		log.Printf("debug: enabled from config (categories: %s)", strings.Join(dlog.Cats(), ","))
	case nowOn:
		log.SetFlags(log.LstdFlags | log.Lmicroseconds)
		log.Printf("debug: enabled from config (all categories)")
	default:
		log.Printf("debug: disabled from config")
		log.SetFlags(log.LstdFlags)
	}
}

// isTruthy reports whether an env var value means "on" (1/true/yes/on).
// debugSpec resolves the three ways debug can be asked for into one category
// spec for dlog.EnableCats, or "" for off.
//
// Precedence runs most-specific first: an explicit -debug-cats list, then a
// category list in the environment, then the plain on/off forms. That way a
// systemd drop-in carrying XC_FANOUT_DEBUG=puller is not silently widened to
// everything by a -debug that someone left on the command line.
func debugSpec(debug bool, cats, env string) string {
	if s := strings.TrimSpace(cats); s != "" {
		return s
	}
	if s := strings.TrimSpace(env); s != "" && !isTruthy(s) {
		// A non-empty value that is not a boolean is a category list. An
		// explicitly false one ("0", "off") stays off unless -debug says
		// otherwise, which is what the flag is for.
		if !isFalsey(s) {
			return s
		}
	}
	if debug || isTruthy(env) {
		return "all"
	}
	return ""
}

func isFalsey(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "0", "false", "no", "off":
		return true
	}
	return false
}

func isTruthy(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
