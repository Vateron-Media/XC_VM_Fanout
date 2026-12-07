// SPDX-License-Identifier: AGPL-3.0-or-later
// XC_VM_Fanout — https://github.com/Vateron-Media/XC_VM_Fanout
// See LICENSE and LICENSE-ADDITIONAL-TERMS.md

// Package supervisor owns the lifetime of a stream's encoder process.
//
// It is the daemon-side half of XC_VM's per-stream watchdog (the panel's
// `console.php monitor <id>`, MonitorCommand.php): one long-lived PHP process
// per stream, started for every channel on the node, whose whole job was to
// start an ffmpeg, notice when it died or went bad, and start it again. On a
// 500-channel node that is 500 resident PHP processes doing what one supervisor
// can do here, next to the bytes it is already fanning out.
//
// The split with PHP is deliberate and is forced by a real constraint: the
// panel's database credentials live inside its compiled C extension and are
// never handed out (see docs/adr/0002-monitor-in-daemon.md), so this package
// cannot and does not read the panel's configuration. PHP keeps building the
// ffmpeg command line from the database — the daemon only ever RUNS a command
// it was handed, never composes one — and PHP stays the system of record for
// every database write. What moves here is the process and the watching of it.
package supervisor

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/shared/redact"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
)

// Event names, byte-identical to the actions MonitorCommand.php passes to
// StreamProcess::streamLog, so the panel's existing log drain keeps working
// without a PHP change. Only the ones M1 can emit are listed; the health and
// source-switch events arrive with their phases.
const (
	EventStreamStart     = "STREAM_START"
	EventStreamRestart   = "STREAM_RESTART"
	EventStreamFailed    = "STREAM_FAILED"
	EventStreamStartFail = "STREAM_START_FAIL"
)

// Source is one candidate feed for a stream: the panel's own label for it (the
// source URL, or "Loopback: #<id>" — whatever it wants echoed back in logs and
// in `streams_servers.current_source`) and the command that serves it.
//
// Cmd is the quoted argument line that StreamProcess::buildLive (ffmpeg) and
// StreamProcess::buildNativeLive (`xc_fanout remux`) produce. The daemon parses
// it without a shell and replaces argv[0] with its trusted binary path. It must arrive
// WITHOUT buildLive's trailing redirect-and-background tail: the daemon
// supervises the process, so it needs to be its parent and to reap it itself.
type Source struct {
	Label string `json:"label"`
	Cmd   string `json:"cmd"`
	// DriverID selects an executable from the root-owned daemon allowlist.
	// DriverArgs are passed as argv; no client executable or shell line is used.
	DriverID        string   `json:"driver_id,omitempty"`
	DriverArgs      []string `json:"driver_args,omitempty"`
	DriverProbeArgs []string `json:"driver_probe_args,omitempty"`
	// FallbackCmd is run in Cmd's place once Cmd has exited ExitUnsupported or
	// ExitCrashed — the same source, through a pipeline that can take it. The
	// panel sets it when Cmd is the native remuxer and the node's source backend
	// allows an ffmpeg fallback ("auto"); it is empty everywhere else, and then
	// either exit is an ordinary failure. The daemon never derives one.
	FallbackCmd string `json:"fallback_cmd,omitempty"`
	// ProbeCmd tests whether this source is reachable WITHOUT starting it, for
	// the priority-backup check. Optional: a source without one is never
	// switched TO speculatively, only used when the list is walked on failure.
	ProbeCmd string `json:"probe_cmd,omitempty"`
}

// Policy carries the panel settings the restart loop obeys. The names mirror the
// panel settings they come from so an operator can trace a behaviour back to the
// knob that caused it.
type Policy struct {
	// StopFailures is how many consecutive failed starts end the supervision
	// (0 = never give up), from the `stop_failures` setting.
	StopFailures int `json:"stop_failures"`
	// StreamFailSleepSec is the wait between start attempts (`stream_fail_sleep`).
	StreamFailSleepSec int `json:"stream_fail_sleep"`
	// OnDemand marks a stream started for a viewer rather than kept up, and
	// OnDemandFailureExit (`on_demand_failure_exit`) gives up on the first failed
	// start of one instead of retrying at a viewer's expense.
	OnDemand            bool `json:"on_demand"`
	OnDemandFailureExit bool `json:"on_demand_failure_exit"`
	// StartTimeoutSec bounds how long a freshly-started process has to actually
	// produce data before the start counts as failed. This replaces the panel's
	// "wait for the .m3u8 to appear, up to N checks" loop: the daemon does not
	// need a file to appear, it can see whether bytes arrived.
	StartTimeoutSec int `json:"start_timeout_sec"`
	// PriorityBackupSec is how often to check whether a higher-priority source
	// has come back, so a stream running on a backup returns to its preferred
	// feed (0 = off). The panel's `priority_backup`, whose interval was 300s.
	//
	// It also decides what a failed start falls back to: with priority backup on
	// the list stays in priority order and a retry starts from the top; without
	// it the retry rotates past the source that just failed. See
	// selectNextOnFailure, and StreamProcess::rotateSourcesPastCurrent.
	PriorityBackupSec int `json:"priority_backup_sec"`
}

// Spec is what PHP PUTs to /monitor/<id> to hand a stream over.
type Spec struct {
	Sources []Source `json:"sources"`
	Policy  Policy   `json:"policy"`
	// Health is the watchdog policy applied while the encoder runs. Omitted or
	// zero means the process is supervised and nothing about its OUTPUT is
	// judged, which is the safe default for a stream whose panel settings have
	// not been mapped over yet.
	Health Health `json:"health"`

	// PIDPath is the panel's `<streams>/<id>_.pid`. The daemon keeps writing it
	// because ProcessManager::isStreamRunning and stopStream still read it, so a
	// supervised stream stays visible to every PHP path that has not moved yet.
	PIDPath string `json:"pid_path"`
	// ErrorsPath is the panel's `<streams>/<id>.errors`, where buildLive used to
	// append ffmpeg's stderr. Keeping it means existing ops tooling still works.
	ErrorsPath string `json:"errors_path"`
	// LogPath is the panel's `<logs>/stream_log.log`. StreamProcess::streamLog
	// appends base64'd JSON lines there and a cron drains them into the database,
	// which is how the daemon emits events without a database connection.
	LogPath string `json:"log_path"`
	// ServerID is stamped into those events (the panel's SERVER_ID).
	ServerID int `json:"server_id"`

	// AdoptMatch lets the daemon resume watching an encoder that outlived a
	// daemon restart instead of starting a second one alongside it: the pid in
	// PIDPath is adopted when it is alive AND its command line contains this
	// string. The panel supplies it because it knows the paths that identify
	// this stream's encoder; empty disables adoption entirely, which is the
	// safe default. See adopt.go.
	AdoptMatch string `json:"adopt_match,omitempty"`
}

// normalise fills in the defaults the panel would otherwise have to repeat and
// clamps the values a typo could make pathological.
func (s *Spec) normalise() {
	if s.Policy.StreamFailSleepSec <= 0 {
		s.Policy.StreamFailSleepSec = 5
	}
	if s.Policy.StartTimeoutSec <= 0 {
		s.Policy.StartTimeoutSec = 30
	}
	if s.Policy.StopFailures < 0 {
		s.Policy.StopFailures = 0
	}
}

// valid reports whether a spec can be supervised at all.
func (s *Spec) valid() error {
	if len(s.Sources) == 0 {
		return errors.New("spec carries no sources")
	}
	for i, src := range s.Sources {
		if src.DriverID != "" {
			if src.Cmd != "" || src.FallbackCmd != "" || src.ProbeCmd != "" {
				return fmt.Errorf("source %d mixes a structured driver with client commands", i)
			}
			if len(src.DriverArgs) > 256 || len(src.DriverProbeArgs) > 256 {
				return fmt.Errorf("source %d carries too many driver arguments", i)
			}
			continue
		}
		if len(src.DriverArgs) != 0 || len(src.DriverProbeArgs) != 0 {
			return fmt.Errorf("source %d carries driver arguments without a driver id", i)
		}
		if src.Cmd == "" {
			return fmt.Errorf("source %d has an empty command", i)
		}
	}
	return nil
}

// State is the answer to GET /monitor/<id>: what PHP needs to reconcile
// `streams_servers` without owning the process any more.
type State struct {
	Supervised bool `json:"supervised"`
	Running    bool `json:"running"`
	// Confirmed means the running producer has actually delivered bytes to
	// this daemon — the start was confirmed, not merely launched. Running
	// without Confirmed is a start in progress: the panel's "starting" state.
	Confirmed bool   `json:"confirmed"`
	PID       int    `json:"pid"`
	Source    string `json:"source"`
	SourceIdx int    `json:"source_idx"`
	Restarts  int    `json:"restarts"`
	Failures  int    `json:"failures"`
	UptimeMS  int64  `json:"uptime_ms"`
	GaveUp    bool   `json:"gave_up"`
	// Adopted means this encoder was inherited from a previous daemon life
	// rather than started by this one.
	Adopted bool `json:"adopted"`
	// Fallback means the running process is the current source's FallbackCmd:
	// its Cmd declared it could not serve the source (ExitUnsupported).
	Fallback  bool   `json:"fallback"`
	LastError string `json:"last_error"`
	// DaemonPID is this daemon's own pid. The panel records it as the stream's
	// monitor_pid — the daemon is the monitor now — so its "is anything
	// watching this stream?" bookkeeping has a live process to point at.
	DaemonPID int `json:"daemon_pid"`
}

// ExitUnsupported is the exit status by which a command declares that it cannot
// serve its source AT ALL — as opposed to failing to reach it. `xc_fanout remux`
// exits with it for a source its native reader does not take (fMP4 HLS, RTMP…),
// and within a second or two of starting, so the decision costs no start timeout.
//
// It is one of the two exit statuses the supervisor reads (ExitCrashed is the
// other), and only when the source has a FallbackCmd: that source switches to the
// fallback for the rest of this spec's life, without the failure counting towards
// stop_failures. Any other exit is an ordinary failure and walks the source list
// as before.
const ExitUnsupported = 3

// ExitCrashed is the status of a Go program that panicked (the runtime's exit
// status for an unrecovered panic or a fatal error), which is also the remuxer's
// bad-usage status. Either way the native command cannot run this source, so
// with a FallbackCmd it is handled as ExitUnsupported: restarting it would only
// repeat the same crash while ffmpeg could be serving the channel.
const ExitCrashed = 2

// Process is a running encoder. It exists so the restart loop can be tested
// without spawning anything: the real implementation wraps exec.Cmd, and tests
// supply one that is entirely in-process.
type Process interface {
	// Pid is the process id to publish (to the panel's pid file, and to anything
	// still reconciling on it).
	Pid() int
	// Wait blocks until the process exits and reports why. It MUST be safe to
	// call more than once and MUST return the same answer each time: the watch
	// loop waits on the process, and a health verdict then kills it and waits
	// again to reap it. A one-shot Wait deadlocks the second caller.
	Wait() error
	// Kill ends it, and must be safe to call after it has already exited.
	Kill()
}

// Launcher starts one encoder. stderrPath, when set, is opened in append mode
// and given to the process, matching where buildLive used to redirect it.
type Launcher func(ctx context.Context, cmdline, stderrPath string) (Process, error)

type DriverLauncher func(ctx context.Context, id string, args []string, stderrPath string) (Process, error)
type DriverProber func(ctx context.Context, id string, args []string) bool

// Supervisor holds every stream this node is supervising.
type Supervisor struct {
	mu    sync.Mutex
	procs map[string]*stream
	// idLocks orders the control operations on one stream (Supervise, Release).
	// A hand-over stops the old loop with s.mu released — stopping waits for the
	// loop to unwind — and a second PUT or a Release in that window used to find
	// the slot empty: the PUT installed a stream the first one then overwrote,
	// orphaning a loop and its encoder (two feeding one ingest, one nobody could
	// release), and the Release was silently undone. Per stream, so a cron pass
	// handing over a whole node does not queue its streams behind one another.
	idLocks map[string]*sync.Mutex

	launch   Launcher
	validate func(Source) error
	// hasData reports whether bytes arrived for the stream AFTER since — the
	// moment this start was launched. "Has this stream ever had data" is not the
	// question: the daemon's Stream outlives every encoder, so once a channel had
	// data at all, every later start would be confirmed on its first poll — a
	// dead source then never counts as a failed start, stop_failures never fires
	// and the backup source is never tried.
	hasData      func(id string, since time.Time) bool
	vitals       VitalsFunc // what the output looks like right now
	probe        Prober     // is a source reachable, without starting it
	drivers      map[string]string
	driverLaunch DriverLauncher
	driverProbe  DriverProber
	find         ProcessFinder // is this pid alive, and what is it running
	killPID      func(pid int) // end an adopted (non-child) process
	now          func() time.Time
	sleep        func(context.Context, time.Duration) bool

	// healthTick is how often a running stream is judged. A minute is the
	// coarsest it may be: the panel's scheduled auto-restart matches on HH:MM, so
	// a slower tick would step over the minute it is meant to fire in.
	healthTick time.Duration
	// audioLossRetry is the shortest interval between two AUDIO_LOSS restarts of
	// the same stream. See stream.audioLossDue.
	audioLossRetry time.Duration
}

// audioLossRetryDefault paces repeated AUDIO_LOSS restarts at the rate the panel
// re-probed for audio: MonitorCommand.php only looked again once 300s had passed
// since the last look, so a channel whose audio never comes back cost one
// restart per five minutes there. Detecting the loss stays as fast as
// audio_restart_loss asks for; only doing it AGAIN is paced.
const audioLossRetryDefault = 300 * time.Second

// New returns a Supervisor. hasData is how a start is confirmed — the daemon
// asks its own registry whether the stream has produced bytes, which is the
// direct form of the question the panel could only answer by polling for a
// playlist file. A nil hasData treats a live process as started.
func New(launch Launcher, hasData func(id string, since time.Time) bool) *Supervisor {
	if hasData == nil {
		hasData = func(string, time.Time) bool { return true }
	}
	s := &Supervisor{
		procs:          make(map[string]*stream),
		idLocks:        make(map[string]*sync.Mutex),
		launch:         launch,
		hasData:        hasData,
		now:            time.Now,
		sleep:          sleepCtx,
		healthTick:     5 * time.Second,
		audioLossRetry: audioLossRetryDefault,
		probe:          CommandProber("ffmpeg"),
		find:           findProcess,
		killPID:        killProcess,
	}
	if launch == nil {
		exe, err := supervisorExecutable()
		if err != nil {
			dlog.Errorf("monitor", "resolve native fanout executable: %v", err)
		}
		s.WithCommands("ffmpeg", exe)
	}
	return s
}

// WithCommands installs trusted launch/probe paths and rejects unsupported
// commands before a hand-over replaces a running stream or its PHP monitor.
func (s *Supervisor) WithCommands(encoder, fanout string, additionalEncoders ...string) *Supervisor {
	s.launch = CommandLauncher(encoder, fanout, additionalEncoders...)
	s.probe = CommandProber(encoder)
	s.validate = commandValidator(encoder, fanout, additionalEncoders...)
	return s
}

// WithVitals supplies the stream-health source the watch loop judges against.
// Without it the supervisor still starts, watches and restarts encoders — it
// just cannot see whether the output is any good, so every Health rule is inert.
func (s *Supervisor) WithVitals(v VitalsFunc) *Supervisor {
	s.vitals = v
	return s
}

// WithProber supplies the source-reachability check the priority-backup switch
// needs. Without one, a stream never leaves a working source speculatively — it
// still fails over when a start fails, which needs no probe.
func (s *Supervisor) WithProber(p Prober) *Supervisor {
	s.probe = p
	return s
}

// WithDrivers installs the root-owned executable allowlist used by structured
// module sources. Unknown IDs are rejected before supervision starts.
func (s *Supervisor) WithDrivers(drivers map[string]string) *Supervisor {
	s.drivers = drivers
	s.driverLaunch = CommandDriverLauncher(drivers)
	s.driverProbe = CommandDriverProber(drivers)
	return s
}

// sleepCtx waits for d, or returns false as soon as ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// stream is one supervised stream: its spec, the goroutine running the restart
// loop, and the state that loop publishes.
type stream struct {
	id     string
	sup    *Supervisor
	cancel context.CancelFunc
	done   chan struct{}
	// killOnExit tells the loop that its cancellation is a stop, not a detach:
	// it must end its encoder on the way out (see stop).
	killOnExit atomic.Bool

	mu   sync.Mutex
	spec Spec
	proc Process
	pid  int
	// audioLossAt is when an AUDIO_LOSS verdict last restarted this stream. It
	// outlives the encoder it condemned, because the fault it paces — a channel
	// that declares an audio PID and carries nothing on it — outlives it too.
	audioLossAt time.Time

	// autoRestartAt is when the scheduled restart last fired. The schedule
	// matches on HH:MM, so without this it keeps matching for the rest of that
	// minute and the stream restarts in a tight loop until the clock moves on.
	// (MonitorCommand.php has the same shape and only escaped it because its
	// restart path was slow enough to usually leave the minute — luck, not
	// design, and the daemon restarts far too quickly to rely on it.)
	autoRestartAt time.Time

	// lastTick/lastVitals/fpsPeak are the most recent health judgement's INPUTS,
	// kept so the debug snapshot can report what the watchdog is actually
	// seeing. Without them the monitor is only visible when it acts, so "is it
	// running at all, and what does it think?" has no answer short of waiting
	// for a restart.
	lastTick   time.Time
	lastVitals Vitals
	fpsPeak    float64

	// srcIdx is the source the next start uses; forced is a queued switch from
	// ForceSource (-1 = none); backupCheckedAt paces the priority-backup probe.
	// srcTried is how far the current run of failed starts has walked the source
	// list, so one pass tries every source before the policy picks where the
	// next pass begins (see advanceAfterFailure).
	srcIdx          int
	srcTried        int
	forced          int
	backupCheckedAt time.Time

	// adopted records that the RUNNING encoder was inherited, not started here.
	adopted bool
	// fallback holds the source indexes whose Cmd exited ExitUnsupported and
	// which now run their FallbackCmd; usingFallback says the RUNNING process is
	// one of those. Sticky for the life of the spec: a source that could not be
	// served natively once will not start being servable on a retry, and
	// re-trying it on every restart would add a failed start to each of them.
	fallback      map[int]bool
	usingFallback bool
	// confirmed: the running producer's start was confirmed by data arriving.
	confirmed bool
	source    string
	started   time.Time
	running   bool
	gaveUp    bool
	fails     int
	starts    int
	lastErr   string
}

// Supervise takes over (or re-takes) a stream. Re-supervising a stream that is
// already running replaces its spec and restarts it, which is what a PUT after a
// source change means. Returns an error only for a spec that cannot be run.
func (s *Supervisor) Supervise(id string, spec Spec) error {
	spec.normalise()
	if err := spec.valid(); err != nil {
		return err
	}
	for i, src := range spec.Sources {
		if src.DriverID != "" {
			if _, ok := s.drivers[src.DriverID]; !ok {
				return fmt.Errorf("source %d names unknown driver %q", i, src.DriverID)
			}
		} else if s.validate != nil {
			if err := s.validate(src); err != nil {
				return fmt.Errorf("source %d: %w", i, err)
			}
		}
	}

	l := s.idLock(id)
	l.Lock()
	defer l.Unlock()

	s.mu.Lock()
	if old := s.procs[id]; old != nil {
		delete(s.procs, id)
		s.mu.Unlock()
		old.stop() // outside s.mu: stop() waits for the loop to unwind
		s.mu.Lock()
	}
	ctx, cancel := context.WithCancel(context.Background())
	// forced starts at -1: zero is a valid source index, so it cannot double as
	// "nothing queued".
	st := &stream{id: id, sup: s, cancel: cancel, done: make(chan struct{}), spec: spec, forced: -1}
	s.procs[id] = st
	s.mu.Unlock()

	dlog.Logf("monitor", "id=%s supervising: %d source(s), stop_failures=%d fail_sleep=%ds start_timeout=%ds",
		id, len(spec.Sources), spec.Policy.StopFailures, spec.Policy.StreamFailSleepSec, spec.Policy.StartTimeoutSec)
	go st.run(ctx)
	return nil
}

// idLock is the lock that orders control operations on one stream.
func (s *Supervisor) idLock(id string) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.idLocks[id]
	if l == nil {
		l = &sync.Mutex{}
		s.idLocks[id] = l
	}
	return l
}

// Release stops supervising a stream and kills its process. Idempotent.
func (s *Supervisor) Release(id string) bool {
	l := s.idLock(id)
	l.Lock()
	defer l.Unlock()

	s.mu.Lock()
	st := s.procs[id]
	delete(s.procs, id)
	s.mu.Unlock()
	if st == nil {
		return false
	}
	st.stop()
	dlog.Logf("monitor", "id=%s released", id)
	return true
}

// DetachAll stops watching every stream WITHOUT stopping its encoder, for a
// daemon shutdown or upgrade.
//
// This is the counterpart to adoption and the reason it is worth having. Killing
// the encoders on the way out would take every channel on the node off air for
// the length of a restart; leaving them running means the next daemon adopts
// them and the viewers never notice. The pid files are left in place because
// that is how the next daemon finds them.
func (s *Supervisor) DetachAll() int {
	s.mu.Lock()
	all := make([]*stream, 0, len(s.procs))
	for _, st := range s.procs {
		all = append(all, st)
	}
	s.procs = make(map[string]*stream)
	s.mu.Unlock()
	for _, st := range all {
		st.detach()
	}
	return len(all)
}

// ReleaseAll stops every supervised stream AND kills its encoder. For tests and
// explicit teardown; a shutdown wants DetachAll.
func (s *Supervisor) ReleaseAll() {
	s.mu.Lock()
	all := make([]*stream, 0, len(s.procs))
	for _, st := range s.procs {
		all = append(all, st)
	}
	s.procs = make(map[string]*stream)
	s.mu.Unlock()
	for _, st := range all {
		st.stop()
	}
}

// State reports a stream's supervision state; Supervised is false when this node
// is not supervising it at all.
func (s *Supervisor) State(id string) State {
	s.mu.Lock()
	st := s.procs[id]
	s.mu.Unlock()
	if st == nil {
		return State{}
	}
	return st.state()
}

// IDs lists the supervised stream ids.
func (s *Supervisor) IDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.procs))
	for id := range s.procs {
		out = append(out, id)
	}
	return out
}

func (st *stream) state() State {
	st.mu.Lock()
	defer st.mu.Unlock()
	out := State{
		Supervised: true,
		Running:    st.running,
		Confirmed:  st.running && st.confirmed,
		PID:        st.pid,
		Source:     st.source,
		SourceIdx:  st.srcIdx,
		Restarts:   st.starts,
		Failures:   st.fails,
		GaveUp:     st.gaveUp,
		Adopted:    st.adopted,
		Fallback:   st.usingFallback,
		LastError:  st.lastErr,
		DaemonPID:  os.Getpid(),
	}
	if st.running && !st.started.IsZero() {
		out.UptimeMS = st.sup.now().Sub(st.started).Milliseconds()
	}
	return out
}

// detach stops the watch loop and leaves the encoder running. The pid file stays
// too: it is what the next daemon reads to find the survivor.
func (st *stream) detach() {
	st.cancel()
	<-st.done
}

// stop cancels the loop, kills the process and waits for the loop to finish, so
// a caller that stops a stream knows nothing of it is still running afterwards.
//
// The kill is the LOOP's to make, on its way out: stop only asks for it. Killing
// from here raced the loop — cancel wakes it, it clears st.proc as it leaves, and
// a stop that read st.proc a moment later found nothing to kill, while the
// launcher deliberately does not tie the process to the context (a detach must
// leave it running). The encoder then outlived its stream: still holding the
// source, still feeding the ingest, and — on a re-hand-over — running beside
// the new one, with its pid file already gone so no one would ever adopt it.
func (st *stream) stop() {
	st.killOnExit.Store(true)
	st.cancel()
	<-st.done
	st.clearPIDFile()
}

// run is the restart loop, structurally the same decision tree as
// MonitorCommand's: start, confirm the start really produced output, watch until
// the process exits, then start again — with the panel's give-up rules
// (stop_failures, and on_demand_failure_exit for a stream nobody asked to keep
// up) deciding when to stop trying.
func (st *stream) run(ctx context.Context) {
	defer close(st.done)

	consecutiveFails := 0
	// shortRuns counts the encoders that came up and were gone again before the
	// start had proved itself. Each one moves the stream to the next source, so
	// the count also says how far round the list the flap has been — which is
	// what stop_failures needs to mean for a stream that half-works: see the
	// give-up below.
	shortRuns := 0
	first := true

	for ctx.Err() == nil {
		// An operator's forced source outranks the loop's own failover choice,
		// and has to be honoured HERE as well as in watch(): watch is reached
		// only once a start has worked, so a stream that cannot start — exactly
		// when the manual rescue is reached for — would never look at it.
		//
		// Only when it CHANGES something, the same guard watch() has. A force
		// naming the index the failing loop is already sitting on is queued on
		// purpose (the walk would otherwise carry the stream off it), but acting
		// on it writes a FORCE_SOURCE into the panel's log for a switch that did
		// not happen, and restarts the failure pass.
		forced := -1
		if idx := st.takeForced(); idx >= 0 && idx != st.sourceIndex() {
			forced = idx
			st.switchTo(idx)
			if next, ok := st.sourceAt(idx); ok {
				st.emit(EventForceSource, next.Label)
			}
			dlog.Logf("monitor", "id=%s operator forced source %d for the next start", st.id, idx)
		}
		src := st.currentSource()

		proc, confirmed, err := st.startOnce(ctx, src)
		if err != nil {
			// WE ended the start — a DELETE, a re-PUT after a source change, or a
			// shutdown — so there is no failure here to report or to act on.
			// Charging it walked the source list, counted towards stop_failures
			// (with on_demand_failure_exit, gave up on the spot) and wrote a
			// STREAM_START_FAIL into the panel's stream log, which its cron copies
			// into the database: every stop of a stream that was still starting
			// left the operator a failed start that never happened.
			if ctx.Err() != nil {
				return
			}
			// The command could not serve this source at all, and the panel gave
			// it a fallback: that is a choice of pipeline, not a failed start, so
			// it neither counts towards stop_failures nor waits out the fail sleep.
			if errors.Is(err, errUnsupported) && st.switchToFallback(src) {
				dlog.Logf("monitor", "id=%s %v; switching source %q to its fallback command", st.id, err, redact.URL(src.Label))
				continue
			}
			consecutiveFails++
			st.note(err.Error(), consecutiveFails)
			st.emit(EventStreamStartFail, src.Label)
			// Try a different feed next time rather than hammering the one that
			// just failed — which of them depends on the priority-backup mode.
			//
			// Except for the FIRST failure of a run on a source that still
			// answers its probe. The walk is what makes failover work, but it
			// moves on the strength of one launch error, and under priority
			// backup that costs a stream five minutes on a lesser feed plus two
			// extra restarts for a blip the primary has already recovered from.
			// PHP did not pay that: startStream probed each source in turn
			// inside one attempt, so a primary that answered again was used on
			// the very next retry. A source with no probe command cannot be
			// asked, and one that does not answer is walked past at once.
			if consecutiveFails == 1 && st.sourceStillProbes(ctx, src) {
				dlog.Logf("monitor", "id=%s source %q still answers its probe; retrying it before walking the list",
					st.id, redact.URL(src.Label))
			} else {
				st.advanceAfterFailure()
			}
			dlog.Errorf("monitor", "id=%s start failed (%d): %v", st.id, consecutiveFails, err)

			pol := st.policy()
			if pol.OnDemand && pol.OnDemandFailureExit {
				dlog.Logf("monitor", "id=%s on-demand start failed; giving up", st.id)
				st.giveUp()
				return
			}
			if pol.StopFailures > 0 && consecutiveFails >= pol.StopFailures {
				dlog.Logf("monitor", "id=%s failure limit %d reached; giving up", st.id, pol.StopFailures)
				st.giveUp()
				return
			}
			if !st.sup.sleep(ctx, time.Duration(pol.StreamFailSleepSec)*time.Second) {
				return
			}
			continue
		}

		consecutiveFails = 0
		// An adopted encoder may be serving a different source from the one this
		// attempt picked — its command line is what decided — so take the source
		// back from the stream before anything is logged against it.
		src = st.currentSource()
		if forced >= 0 && st.sourceIndex() != forced {
			// Adoption overruled the operator: the survivor is on the source it
			// is on, and killing it to obey would take the channel off air
			// before anything else had been tried. The choice is not dropped
			// either — it goes back on the queue, and watch() carries it out on
			// its next tick, by which time the stream is up to be switched.
			st.requeueForce(forced)
			dlog.Logf("monitor", "id=%s adoption landed on source %d; the forced switch to %d is still queued",
				st.id, st.sourceIndex(), forced)
		}
		st.beginSourceWalk() // this source starts: the failure pass is over
		if confirmed {
			st.markConfirmed()
		}
		if first {
			st.emit(EventStreamStart, src.Label)
			first = false
		} else {
			st.emit(EventStreamRestart, src.Label)
		}
		dlog.Logf("monitor", "id=%s started pid=%d source=%q", st.id, proc.Pid(), redact.URL(src.Label))

		// Watch until the encoder exits or a health rule condemns it.
		verdict := st.watch(ctx, proc)
		ranFor := st.sup.now().Sub(st.startTime())
		st.markStopped(nil)

		if ctx.Err() != nil {
			// We ended it (Release / shutdown), not a fault. A stop ends the
			// encoder with it; a detach leaves it for the next daemon to adopt,
			// and stops watching it — an adopted encoder is watched by a
			// goroutine polling its liveness, which would otherwise outlive the
			// supervision it belonged to.
			if st.killOnExit.Load() {
				proc.Kill()
				proc.Wait()
			} else {
				stopWatching(proc)
			}
			return
		}
		if verdict.failed() {
			// Condemned rather than crashed: kill it before restarting, or the
			// old encoder keeps running and two of them fight over the source.
			proc.Kill()
			proc.Wait()
			st.note(verdict.reason, 0)
			// A source switch is logged against the source being switched TO,
			// which is what the panel records in current_source; every other
			// verdict is about the source that just failed.
			logSource := src.Label
			if verdict.switchSource {
				if next, ok := st.sourceAt(verdict.switchTo); ok {
					logSource = next.Label
				}
				st.switchTo(verdict.switchTo)
			}
			st.emit(verdict.event, logSource)
			dlog.Logf("monitor", "id=%s %s: %s; restarting", st.id, verdict.event, verdict.reason)
		} else {
			// Exited on its own. A remuxer can only discover some sources are not
			// servable once it is reading them (an HLS that turns fMP4 mid-life);
			// it says so the same way it does at startup.
			werr := proc.Wait()
			if isUnsupportedExit(werr) && st.switchToFallback(src) {
				dlog.Logf("monitor", "id=%s source %q became unservable by its command; switching to its fallback", st.id, redact.URL(src.Label))
				continue
			}
			// Why it ended is the first thing an operator asks, and the exit
			// status is the only evidence there is of it. It used to be dropped:
			// the state explained the restart only when the run had been too
			// short to count as healthy.
			why := "encoder exited"
			if werr != nil {
				why = fmt.Sprintf("encoder exited: %v", werr)
			}
			st.note(why, 0)
			st.emit(EventStreamFailed, src.Label)
			dlog.Logf("monitor", "id=%s process exited; restarting", st.id)

			// It ended before the run could be called healthy: an ordinary
			// failure, which walks the source list exactly as a failed start
			// does. Without this, a source that accepts the connection, sends a
			// few seconds of TS and drops — an upstream connection limit, a
			// short error clip — flaps on that one source forever while a
			// working backup sits unused. A run that LASTED is a source that
			// works and merely ended; it keeps the stream where it is.
			if ranFor < st.minHealthyRun() {
				st.note(fmt.Sprintf("%s after %s, before the start had proved itself", why, ranFor.Round(time.Second)), 0)
				shortRuns++
				st.advanceAfterFailure()
				dlog.Logf("monitor", "id=%s exited after %s (short of %s); trying the next source",
					st.id, ranFor.Round(time.Second), st.minHealthyRun())

				// stop_failures is the operator's "stop trying", and a stream
				// where every source in turn accepts the connection, delivers a
				// few seconds and drops never reached it: only a start that
				// produced nothing at all was counted, so the walk went round
				// and round for ever with GaveUp false whatever the limit said.
				// It counts here too — but only once the flap has been round the
				// WHOLE list (each short run moves to the next source, so the
				// tally says how far it has got), because a stream still looking
				// for a source that lasts is not flapping yet. Never for a
				// single source: there is nothing to switch to, and a few
				// seconds of picture every so often beats none at all.
				pol, n := st.policy(), st.sourceCount()
				if pol.StopFailures > 0 && n > 1 && shortRuns >= pol.StopFailures && shortRuns >= n {
					st.note(fmt.Sprintf("no source lasted %s in %d attempts", st.minHealthyRun(), shortRuns), shortRuns)
					dlog.Logf("monitor", "id=%s no source lasted %s in %d attempts; giving up",
						st.id, st.minHealthyRun(), shortRuns)
					st.giveUp()
					return
				}
			} else {
				// A start that lasted: the flap tally is about a RUN of them.
				shortRuns = 0
			}
		}

		if !st.sup.sleep(ctx, time.Duration(st.policy().StreamFailSleepSec)*time.Second) {
			return
		}
	}
}

// watch blocks until the encoder exits on its own (a zero verdict) or a health
// rule fires (a verdict naming it). It is the daemon-side replacement for the
// inner monitoring loop of MonitorCommand.php — the same conditions, judged
// against bytes the daemon has already parsed instead of against ffprobe runs,
// playlist hashes and a progress file on disk.
func (st *stream) watch(ctx context.Context, proc Process) healthVerdict {
	exited := make(chan error, 1)
	go func() { exited <- proc.Wait() }()

	health := st.spec_().Health
	base := &fpsBaseline{}
	startedAt := st.startTime()
	sup := st.sup

	// Nothing to judge: just wait for the process.
	if sup.vitals == nil {
		select {
		case <-exited:
		case <-ctx.Done():
		}
		return healthVerdict{}
	}

	tick := time.NewTicker(sup.healthTick)
	defer tick.Stop()
	for {
		select {
		case <-exited:
			return healthVerdict{}
		case <-ctx.Done():
			return healthVerdict{}
		case <-tick.C:
		}

		now := sup.now()

		// A start whose data arrived late — an adopted survivor whose feed into
		// this daemon came back after the start window closed — is a confirmed
		// start all the same. Without this it would stay "starting" to the panel
		// for as long as it ran.
		st.confirmLate()

		// The scheduled restart is not a fault, but it is a restart, and the
		// panel logs it as its own action. Once per window: see autoRestartAt.
		if health.AutoRestart.due(now) && !st.autoRestartedIn(now) {
			st.markAutoRestart(now)
			return healthVerdict{event: EventAutoRestart, reason: "scheduled auto-restart"}
		}

		// An operator asked for a specific source: that outranks everything,
		// including whether the current one looks healthy. A choice the stream
		// has since landed on by itself — the failover walk reached it while the
		// starts were failing — is dropped instead: killing a healthy encoder to
		// restart the same command is an outage for nothing, and the panel would
		// be told it was a FORCE_SOURCE.
		if idx := st.takeForced(); idx >= 0 && idx != st.sourceIndex() {
			return healthVerdict{
				event:        EventForceSource,
				reason:       fmt.Sprintf("forced switch to source %d", idx),
				switchSource: true,
				switchTo:     idx,
			}
		}

		// Running on a backup: has the preferred feed come back?
		if st.dueForBackupCheck(now) {
			spec := st.spec_()
			if idx := backupSwitch(ctx, sup.probeSource, spec.Sources, st.sourceIndex()); idx >= 0 {
				return healthVerdict{
					event:        EventPrioritySwitch,
					reason:       fmt.Sprintf("higher-priority source %d is reachable again", idx),
					switchSource: true,
					switchTo:     idx,
				}
			}
		}

		v, ok := sup.vitals(st.id)
		if !ok {
			continue // the stream is not registered with the daemon (yet)
		}
		st.recordTick(now, v, base.peak)
		if v.LastAudio.After(startedAt) {
			// Audio is flowing under THIS encoder, so a later silence is a fresh
			// fault rather than the same permanently-silent channel: the pacing
			// below starts again from nothing.
			st.clearAudioLoss()
		}
		if verdict := health.check(now, startedAt, v, base); verdict.failed() {
			// A restart that does not bring the audio back must not be repeated
			// every audio window, or a channel whose audio is broken upstream is
			// taken off air every ~40s for ever. See stream.audioLossDue.
			if verdict.event == EventAudioLoss && !st.audioLossDue(now, sup.audioLossRetry) {
				dlog.Logf("monitor", "id=%s %s, but the last AUDIO_LOSS restart did not help; leaving it up",
					st.id, verdict.reason)
				// Only the audio rule is paced. check returns the FIRST rule
				// that fires, and on a permanently silent channel that is this
				// one on every tick — so skipping the tick would switch off the
				// rules behind it (the frame rate, and the baseline it is judged
				// against) for as long as the silence lasted. A silent channel
				// that then freezes is still a frozen channel. Judge it again
				// with the paced rule taken out.
				muted := health
				muted.AudioLossSec = 0
				if verdict := muted.check(now, startedAt, v, base); verdict.failed() {
					return verdict
				}
				continue
			}
			return verdict
		}
	}
}

// errUnsupported marks a start that failed because the command exited
// ExitUnsupported: it cannot serve this source, as distinct from not reaching it.
var errUnsupported = errors.New("command cannot serve this source")

// isUnsupportedExit reports whether a process's exit error carries
// ExitUnsupported or ExitCrashed. exec.ExitError exposes the status through
// ExitCode, and so may a test Process's error.
func isUnsupportedExit(err error) bool {
	var ec interface{ ExitCode() int }
	if !errors.As(err, &ec) {
		return false
	}
	switch ec.ExitCode() {
	case ExitUnsupported, ExitCrashed:
		return true
	}
	return false
}

// commandFor picks what to run for src: its FallbackCmd once its Cmd has
// declared the source unservable, otherwise its Cmd. Reports which it chose.
func (st *stream) commandFor(src Source) (string, bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if src.FallbackCmd != "" && st.fallback[st.srcIdx] {
		return src.FallbackCmd, true
	}
	return src.Cmd, false
}

// switchToFallback moves the current source onto its FallbackCmd, reporting
// false when there is nothing to switch to — no fallback, or already on it — in
// which case the caller treats the exit as the ordinary failure it then is.
func (st *stream) switchToFallback(src Source) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	if src.FallbackCmd == "" || st.fallback[st.srcIdx] {
		return false
	}
	if st.fallback == nil {
		st.fallback = make(map[int]bool)
	}
	st.fallback[st.srcIdx] = true
	return true
}

// audioLossDue reports whether an AUDIO_LOSS verdict may restart this stream
// now, and records that it did.
//
// The first one always may: a channel that loses its audio is restarted as fast
// as audio_restart_loss asks. What is paced is doing it AGAIN when the restart
// changed nothing. A stream whose PMT declares an audio PID that carries no
// packets — audio broken upstream, an encoder that lost the track — fires this
// verdict every audio_loss_sec (the panel hardcodes 30) for the whole life of
// every replacement, and each restart is a real outage: the ring is reset and
// every viewer rebuffers. The panel had the same fault at a twentieth of the
// rate, because MonitorCommand.php only re-probed a segment for audio once 300s
// had passed. This keeps its detection speed and its restart rate.
//
// clearAudioLoss undoes it as soon as audio is seen flowing under the current
// encoder, so a channel that really did recover is judged fresh.
func (st *stream) audioLossDue(now time.Time, every time.Duration) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	if every > 0 && !st.audioLossAt.IsZero() && now.Sub(st.audioLossAt) < every {
		return false
	}
	st.audioLossAt = now
	return true
}

func (st *stream) clearAudioLoss() {
	st.mu.Lock()
	st.audioLossAt = time.Time{}
	st.mu.Unlock()
}

// markFallback records whether the RUNNING process is a fallback command.
func (st *stream) markFallback(v bool) {
	st.mu.Lock()
	st.usingFallback = v
	st.mu.Unlock()
}

// rememberFallback leaves the same sticky note switchToFallback does — source
// idx is served by its FallbackCmd from now on — for a conclusion reached
// another way. A survivor found running a source's FallbackCmd is proof that the
// previous daemon had already run that source's own Cmd and been told, with
// ExitUnsupported, that it cannot serve it; that does not become untrue because
// this daemon did not witness it.
func (st *stream) rememberFallback(idx int) {
	st.mu.Lock()
	if st.fallback == nil {
		st.fallback = make(map[int]bool)
	}
	st.fallback[idx] = true
	st.mu.Unlock()
}

// recordTick stores what the watchdog just measured, for DebugLines.
func (st *stream) recordTick(now time.Time, v Vitals, peak float64) {
	st.mu.Lock()
	st.lastTick, st.lastVitals, st.fpsPeak = now, v, peak
	st.mu.Unlock()
}

// DebugLines narrates every supervised stream: how it is being produced, and
// what the watchdog is measuring against which rules.
//
// This exists because supervision is otherwise only visible when it ACTS. A
// healthy node logs nothing, which is indistinguishable from a watchdog that
// has silently stopped ticking — and the two call for opposite responses. The
// tick age is the load-bearing field: a stale one says the loop is stuck, not
// that the stream is fine.
func (s *Supervisor) DebugLines() []string {
	s.mu.Lock()
	all := make([]*stream, 0, len(s.procs))
	for _, st := range s.procs {
		all = append(all, st)
	}
	s.mu.Unlock()

	sort.Slice(all, func(i, j int) bool { return all[i].id < all[j].id })
	out := make([]string, 0, len(all))
	for _, st := range all {
		out = append(out, st.debugLine(s.now()))
	}
	return out
}

func (st *stream) debugLine(now time.Time) string {
	st.mu.Lock()
	defer st.mu.Unlock()

	producer := "cmd"
	switch {
	case st.adopted:
		producer = "adopted"
	case st.usingFallback:
		producer = "fallback"
	}
	uptime := "-"
	if st.running && !st.started.IsZero() {
		uptime = now.Sub(st.started).Round(time.Second).String()
	}

	var b strings.Builder
	fmt.Fprintf(&b, "id=%s producer=%s running=%v pid=%d src=%d:%q up=%s starts=%d fails=%d",
		st.id, producer, st.running, st.pid, st.srcIdx, st.source, uptime, st.starts, st.fails)
	if st.gaveUp {
		b.WriteString(" GAVE_UP")
	}
	if st.lastErr != "" {
		fmt.Fprintf(&b, " last_err=%q", st.lastErr)
	}

	if st.lastTick.IsZero() {
		b.WriteString(" | watchdog: no tick yet")
		return b.String()
	}
	h := st.spec.Health
	fmt.Fprintf(&b, " | tick_age=%s", now.Sub(st.lastTick).Round(time.Second))
	fmt.Fprintf(&b, " data_age=%s/%s", since(now, st.lastVitals.LastData), limitOrOff(h.StallSec))
	fmt.Fprintf(&b, " audio_age=%s/%s", since(now, st.lastVitals.LastAudio), limitOrOff(h.AudioLossSec))
	if h.FPSThreshold > 0 {
		fmt.Fprintf(&b, " fps=%.1f/%.1f×%.0f%%", st.lastVitals.FPS, st.fpsPeak, h.FPSThreshold*100)
	} else {
		fmt.Fprintf(&b, " fps=%.1f/off", st.lastVitals.FPS)
	}
	return b.String()
}

// since renders an age, or "never" for a zero timestamp — which is NOT the same
// as a long age: a stream that never had audio has none to lose.
func since(now, t time.Time) string {
	if t.IsZero() {
		return "never"
	}
	return now.Sub(t).Round(time.Second).String()
}

// limitOrOff renders a threshold in seconds, or "off" for a disabled check, so
// a line shows which rules are actually armed.
func limitOrOff(sec int) string {
	if sec <= 0 {
		return "off"
	}
	return strconv.Itoa(sec) + "s"
}

// startOnce launches the encoder and confirms it actually began producing. A
// process that starts and then sits there yielding nothing is a failed start,
// not a running stream — the panel learned this by waiting for a playlist file
// to appear; here the daemon asks whether bytes arrived, which is the same
// question without the filesystem in the middle.
//
// The second result says whether the start was CONFIRMED by data. It is always
// true for a launch that returns without an error; an adopted encoder can come
// back unconfirmed, because it is not ours to shoot for failing to reach us.
func (st *stream) startOnce(ctx context.Context, src Source) (Process, bool, error) {
	spec := st.spec_()

	// An encoder that outlived a previous daemon is resumed rather than
	// duplicated. Launching alongside it would put two encoders on one source,
	// and killing it on sight would take the channel off air for the length of
	// every daemon restart.
	if pid, cmdline, ok := adoptable(spec, st.sup.find); ok {
		dlog.Logf("monitor", "id=%s adopting encoder pid=%d that outlived the daemon", st.id, pid)
		proc := &adoptedProcess{
			pid:   pid,
			find:  st.sup.find,
			sleep: st.sup.sleep,
			kill:  st.sup.killPID,
			done:  make(chan struct{}),
		}
		st.markAdopted(true)
		// The survivor may be on a source the previous daemon failed it over to,
		// not on the one this spec starts at. Its command line says which.
		if idx, fb, ok := matchRunningSource(cmdline, spec.Sources); ok {
			st.switchTo(idx)
			st.markFallback(fb)
			if fb {
				// Not just "this process is a fallback": the source itself is
				// one from here on, or the next restart relaunches the command
				// the previous daemon had already proved cannot serve it.
				st.rememberFallback(idx)
			}
			if s, ok := st.sourceAt(idx); ok {
				src = s
			}
		} else {
			st.markFallback(false)
		}
		adoptedAt := st.sup.now()
		st.markStarted(proc, src.Label)

		exited := make(chan error, 1)
		go func() { exited <- proc.Wait() }()

		// A survivor is confirmed by the same evidence as any other start: bytes
		// arriving HERE. A daemon restart is exactly what breaks that feed —
		// buildLive's tee slave into our ingest carries onfail=ignore, so the
		// encoder keeps running with its output to us dead — and calling it
		// confirmed told the panel the channel was on air while nothing reached
		// this daemon at all. What must NOT follow is killing it over that: it is
		// still the only encoder on this source, and the health rules judge it
		// from here like any other.
		confirmed, err := st.awaitData(ctx, proc, exited, adoptedAt, spec.Policy.StartTimeoutSec, false)
		if err != nil {
			return nil, false, err
		}
		if !confirmed {
			dlog.Logf("monitor", "id=%s adopted encoder pid=%d has not fed this daemon within %ds; supervising it unconfirmed",
				st.id, pid, spec.Policy.StartTimeoutSec)
		}
		return newWaitedProcess(proc, exited), confirmed, nil
	}
	st.markAdopted(false)
	st.clearSegments()

	cmd, fallback := st.commandFor(src)
	launchedAt := st.sup.now()
	var proc Process
	var err error
	if src.DriverID != "" && !fallback {
		proc, err = st.sup.driverLaunch(ctx, src.DriverID, src.DriverArgs, spec.ErrorsPath)
	} else {
		proc, err = st.sup.launch(ctx, cmd, spec.ErrorsPath)
	}
	if err != nil {
		return nil, false, fmt.Errorf("launch: %w", err)
	}
	st.markFallback(fallback)

	// Publish the pid BEFORE announcing the state. PHP polls GET /monitor/<id>
	// and then reads <streams>/<id>_.pid; announcing "running" first leaves a
	// window where it sees a live stream whose pid file is not there yet.
	st.writePIDFile(proc.Pid())
	st.markStarted(proc, src.Label)

	// The process may die on its own during the confirmation window; watch for
	// that as well as for data, so a command that exits instantly is reported as
	// a failed start rather than waited out.
	exited := make(chan error, 1)
	go func() { exited <- proc.Wait() }()

	if _, err := st.awaitData(ctx, proc, exited, launchedAt, spec.Policy.StartTimeoutSec, true); err != nil {
		return nil, false, err
	}
	// Hand the already-running Wait to the caller rather than starting a second
	// one on the underlying process.
	return newWaitedProcess(proc, exited), true, nil
}

// awaitData waits for a start to prove itself: bytes that arrived after since.
// exited carries the process's own Wait, so an encoder that dies inside the
// window is reported as the failed start it is rather than waited out.
//
// killOnTimeout says what a start that never produced anything means. For an
// encoder we launched it is a failed start: the process is ended, reaped and
// reported. For an adopted survivor it is not — killing it would take the
// channel off air on the strength of a feed this daemon cannot see — so it comes
// back unconfirmed and the caller goes on supervising it.
func (st *stream) awaitData(ctx context.Context, proc Process, exited chan error, since time.Time, timeoutSec int, killOnTimeout bool) (bool, error) {
	// cancelled ends a start the daemon itself gave up on. Whether the encoder
	// dies with it is the SAME question the watch loop asks on its way out: a
	// stop kills it, a detach leaves it running for the next daemon to adopt.
	// Killing unconditionally broke that contract for every stream inside its
	// confirmation window — a daemon upgrade that landed on a slow start took the
	// channel off air and left a pid file naming a dead pid, so the next daemon
	// could not adopt it either. And a kill must be followed by the reap, or
	// stop() returns while the encoder it condemned is still alive and the
	// replacement comes up beside it.
	cancelled := func() (bool, error) {
		if st.killOnExit.Load() {
			proc.Kill()
			<-exited
		} else {
			// A detach leaves the encoder running, so nothing here waits for it
			// — but an adopted one is watched by a goroutine polling its
			// liveness, and that goroutine has nobody to report to any more.
			stopWatching(proc)
		}
		return false, ctx.Err()
	}

	deadline := st.sup.now().Add(time.Duration(timeoutSec) * time.Second)
	for {
		select {
		case werr := <-exited:
			st.markStopped(werr)
			if isUnsupportedExit(werr) {
				return false, fmt.Errorf("%w (exited during startup: %v)", errUnsupported, werr)
			}
			if werr == nil {
				// No error to report. One we launched exited cleanly without
				// producing anything; an adopted survivor never had a status to
				// give — its exit belongs to init, not to us — so its Wait
				// always says nil. Either way "<nil>" is not an explanation, and
				// an operator reading /monitor/<id> gets one sentence about this
				// start and it had better be true.
				if killOnTimeout {
					return false, errors.New("exited during startup without producing anything")
				}
				return false, errors.New("the adopted encoder is gone")
			}
			return false, fmt.Errorf("exited during startup: %v", werr)
		case <-ctx.Done():
			return cancelled()
		default:
		}

		if st.sup.hasData(st.id, since) {
			return true, nil
		}
		if !st.sup.now().Before(deadline) {
			if !killOnTimeout {
				return false, nil
			}
			proc.Kill()
			<-exited
			st.markStopped(nil)
			return false, fmt.Errorf("no data within %ds of start", timeoutSec)
		}
		if !st.sup.sleep(ctx, 200*time.Millisecond) {
			return cancelled()
		}
	}
}

// watchStopper is a Process whose WATCHER can be ended without ending the
// process. Only an adopted encoder has one to end: it is watched by a goroutine
// polling its liveness, where a child is watched by a blocking wait that costs
// nothing. stopWatching is the detach path's way of saying so through the
// Process interface, which deliberately knows nothing about either.
type watchStopper interface{ stopWatching() }

func stopWatching(p Process) {
	if s, ok := p.(watchStopper); ok {
		s.stopWatching()
	}
}

// waitedProcess adapts a process whose Wait is already in flight (started during
// the confirmation window) so later callers can still wait on it.
//
// The result is latched: the channel carries exactly one value, and both the
// watch loop and the post-kill reap wait on this. Reading the channel directly
// would let the first caller consume the only value and leave the second blocked
// forever — which is precisely the deadlock this shape exists to prevent.
type waitedProcess struct {
	Process
	wait chan error

	once sync.Once
	done chan struct{}
	err  error
}

func newWaitedProcess(p Process, wait chan error) *waitedProcess {
	return &waitedProcess{Process: p, wait: wait, done: make(chan struct{})}
}

// stopWatching passes the detach through to the process underneath: the wrapper
// exists to share one Wait, and it is that Wait's watcher being ended.
func (w *waitedProcess) stopWatching() { stopWatching(w.Process) }

func (w *waitedProcess) Wait() error {
	w.once.Do(func() {
		w.err = <-w.wait
		close(w.done)
	})
	<-w.done
	return w.err
}

// ── state helpers ──────────────────────────────────────────────────────────

func (st *stream) spec_() Spec {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.spec
}

func (st *stream) policy() Policy {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.spec.Policy
}

// minHealthyRun is how long an encoder has to stay up for its start to count as
// having worked. An exit before that walks the source list, the same as a start
// that never produced anything; an exit after it leaves the stream on a source
// that was plainly working.
//
// It is the start timeout because that is the daemon's existing statement of how
// long a start may take to prove itself: a process that confirmed inside that
// window and was gone again before it closed never delivered a stream, it
// delivered a few seconds of one. No new setting — the panel already tunes this
// through start_timeout_sec.
func (st *stream) minHealthyRun() time.Duration {
	return time.Duration(st.policy().StartTimeoutSec) * time.Second
}

// currentSource is the source the next start should use.
func (st *stream) currentSource() Source {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.srcIdx < 0 || st.srcIdx >= len(st.spec.Sources) {
		st.srcIdx = 0
	}
	return st.spec.Sources[st.srcIdx]
}

func (st *stream) markStarted(p Process, label string) {
	st.mu.Lock()
	st.proc, st.pid, st.source = p, p.Pid(), label
	st.started, st.running, st.confirmed = st.sup.now(), true, false
	st.starts++
	// Landing on anything but the top source starts the priority-backup clock,
	// exactly as MonitorCommand.php stamped $rBackupsChecked at every (re)start.
	// Without it the clock was still zero when an operator forced a backup, so
	// the first health tick probed the preferred source, found it answering and
	// undid the force within seconds of a 300s interval.
	if st.srcIdx > 0 {
		st.backupCheckedAt = st.started
	}
	st.mu.Unlock()
}

// markConfirmed records that the running producer's start was confirmed.
func (st *stream) markConfirmed() {
	st.mu.Lock()
	st.confirmed = true
	// The run of failed starts is over, so the tally the panel reads goes with
	// it. Leaving it standing reported failures=N for a channel that had been up
	// for days, and PHP writes "not running WITH failures" as stream_status=1
	// (failed) — so every later restart gap of a stream that once stumbled on
	// the way up was recorded as a failure rather than as a start in progress.
	st.fails = 0
	st.mu.Unlock()
}

// confirmLate confirms a running-but-unconfirmed producer once its bytes do
// reach this daemon. Only an adopted encoder can be in that state — a launched
// one that produced nothing inside its window is a failed start and is gone —
// and its feed can come back after the window closed.
func (st *stream) confirmLate() {
	st.mu.Lock()
	pending, since := st.running && !st.confirmed, st.started
	st.mu.Unlock()
	if !pending {
		return
	}
	if st.sup.hasData(st.id, since) {
		st.markConfirmed()
	}
}

func (st *stream) markStopped(err error) {
	st.mu.Lock()
	st.running, st.proc, st.pid, st.confirmed = false, nil, 0, false
	if err != nil {
		st.lastErr = err.Error()
	}
	st.mu.Unlock()
}

// autoRestartedIn reports whether the scheduled restart has already fired in the
// same minute as now — the granularity the panel's schedule is expressed at.
func (st *stream) autoRestartedIn(now time.Time) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return !st.autoRestartAt.IsZero() && st.autoRestartAt.Truncate(time.Minute).Equal(now.Truncate(time.Minute))
}

func (st *stream) markAutoRestart(now time.Time) {
	st.mu.Lock()
	st.autoRestartAt = now
	st.mu.Unlock()
}

// sourceAt returns source idx, if it exists.
func (st *stream) sourceAt(idx int) (Source, bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if idx < 0 || idx >= len(st.spec.Sources) {
		return Source{}, false
	}
	return st.spec.Sources[idx], true
}

func (st *stream) sourceCount() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return len(st.spec.Sources)
}

func (st *stream) sourceIndex() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.srcIdx
}

func (st *stream) markAdopted(v bool) {
	st.mu.Lock()
	st.adopted = v
	st.mu.Unlock()
}

func (st *stream) startTime() time.Time {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.started
}

// note records why something happened. fails <= 0 leaves the failure tally
// alone, so a health verdict can explain itself without resetting the
// consecutive-start-failure count that stop_failures is counting.
func (st *stream) note(msg string, fails int) {
	st.mu.Lock()
	st.lastErr = msg
	if fails > 0 {
		st.fails = fails
	}
	st.mu.Unlock()
}

func (st *stream) giveUp() {
	st.mu.Lock()
	st.gaveUp = true
	st.mu.Unlock()
	st.clearPIDFile()
}

// ── panel-visible side effects ─────────────────────────────────────────────

// writePIDFile publishes the encoder's pid where the panel still looks for it.
func (st *stream) writePIDFile(pid int) {
	p := st.spec_().PIDPath
	if p == "" || pid <= 0 {
		return
	}
	if err := os.WriteFile(p, []byte(strconv.Itoa(pid)), 0o644); err != nil {
		dlog.Errorf("monitor", "id=%s could not write pid file %s: %v", st.id, p, err)
	}
}

func (st *stream) clearPIDFile() {
	if p := st.spec_().PIDPath; p != "" {
		dlog.Remove("monitor", p)
	}
}

// clearSegments runs only before a fresh launch: ffmpeg cannot prune a previous
// encoder's segments, while an adopted encoder still needs its live files.
func (st *stream) clearSegments() {
	p := st.spec_().PIDPath
	if p == "" {
		return
	}
	dir := filepath.Dir(p)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			dlog.Errorf("monitor", "id=%s could not list segments in %s: %v", st.id, dir, err)
		}
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, st.id+"_") || !strings.HasSuffix(name, ".ts") {
			continue
		}
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			dlog.Errorf("monitor", "id=%s could not remove old segment %s: %v", st.id, name, err)
		}
	}
}

// logLine is one entry of the panel's stream log, in the shape
// StreamProcess::streamLog writes and StreamsLogsCronJob drains.
type logLine struct {
	ServerID int    `json:"server_id"`
	StreamID int    `json:"stream_id"`
	Action   string `json:"action"`
	Source   string `json:"source"`
	Time     int64  `json:"time"`
}

var openStreamLog = os.OpenFile
var marshalStreamLog = json.Marshal
var supervisorExecutable = os.Executable

// emit appends an event to the panel's stream log. The format is the panel's:
// one base64-encoded JSON object per line. Writing this file rather than a
// database row is what lets the daemon report events at all, since the panel's
// credentials are not available to it.
//
// Best-effort by design: a stream must never stop because its log could not be
// written.
func (st *stream) emit(action, source string) {
	spec := st.spec_()
	if spec.LogPath == "" {
		return
	}
	sid, err := strconv.Atoi(st.id)
	if err != nil {
		dlog.Errorf("monitor", "encode stream log invalid stream ID=%s: %v", st.id, err)
		return
	}
	b, err := marshalStreamLog(logLine{
		ServerID: spec.ServerID,
		StreamID: sid,
		Action:   action,
		Source:   redact.URL(source),
		Time:     st.sup.now().Unix(),
	})
	if err != nil {
		dlog.Errorf("monitor", "id=%s encode stream log path=%s: %v", st.id, spec.LogPath, err)
		return
	}
	f, err := openStreamLog(spec.LogPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		dlog.Errorf("monitor", "id=%s could not open stream log %s: %v", st.id, spec.LogPath, err)
		return
	}
	defer dlog.Close("monitor", spec.LogPath, f)
	if err := f.Chmod(0o600); err != nil {
		dlog.Errorf("monitor", "id=%s could not restrict stream log permissions: %v", st.id, err)
		return
	}
	if _, err := f.WriteString(base64.StdEncoding.EncodeToString(b) + "\n"); err != nil {
		dlog.Errorf("monitor", "id=%s could not append to stream log: %v", st.id, err)
	}
}
