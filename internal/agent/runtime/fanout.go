package clusteragent

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/shared/redact"
)

// Fanout events (plan, Phase 5): the node's xc_fanout publishes its supervised
// streams' monitor transitions on GET /events (control socket). While the
// STREAMS flow is on, the agent follows that feed and spools each transition
// as a P0 `stream.monitor` event, with the source redacted; MAIN derives the
// stream's row from it as PHP's reconcile does (StreamProcess::
// supervisedRowUpdate), within a second instead of the reconcile's cadence.
//
// Once the feed answers, the agent says so in flows.json ("features":
// ["fanout_events"]) and the node's PHP reconcile stops writing the same
// state; it keeps releasing streams nothing should produce.

// FlowStreams is the STREAMS flow bit (MAIN's NodeRegistry::FLOW_STREAMS).
const FlowStreams = 8

// FanoutWait is how long the fanout holds an /events poll with nothing to say.
var FanoutWait = 20 * time.Second

// FanoutIdle is how often the agent looks again while it does not follow the feed.
var FanoutIdle = 2 * time.Second

type fanoutEvent struct {
	Seq    uint64          `json:"seq"`
	Type   string          `json:"type"`
	Stream string          `json:"stream"`
	State  json.RawMessage `json:"state"`
	UUID   string          `json:"uuid"` // conn_close
}

type fanoutReply struct {
	Boot   string        `json:"boot"`
	Seq    uint64        `json:"seq"`
	Reset  bool          `json:"reset"`
	Events []fanoutEvent `json:"events"`
}

// FanoutIdleConn is how long a kept-alive connection to the fanout's control
// socket may sit unused before the agent closes it: under the daemon's own
// idle timeout, so the agent is the side that closes.
var FanoutIdleConn = 30 * time.Second

// FanoutReconcileEvery is how often a serve-only LB reconciles the fanout's
// registered set to its held proxies (register missing, clear stale), catching
// drift that pure event-driven seeding would leave until a record changed.
var FanoutReconcileEvery = 2 * time.Minute

// fanoutClients holds one client per control socket path, for the life of the
// process. A client of its own per call left each call's kept-alive
// connection open behind a transport nobody used again: an fd and a goroutine
// on both sides per GET /connections or conn.drop, never closed.
var fanoutClients sync.Map // socket path → *http.Client

// fanoutClient is the socket's client, shared by every call to it. It has no
// overall timeout: each request carries its own deadline (fanoutPoll's is
// the long-poll's).
func fanoutClient(sock string) *http.Client {
	if hc, ok := fanoutClients.Load(sock); ok {
		return hc.(*http.Client)
	}
	hc, _ := fanoutClients.LoadOrStore(sock, &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", sock)
			},
			// The /events long-poll, a /connections read and a conn.drop may
			// overlap; more than that is not kept.
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     FanoutIdleConn,
		},
	})
	return hc.(*http.Client)
}

// RunFanoutEvents follows the fanout's feed until ctx ends.
func (a *Agent) RunFanoutEvents(ctx context.Context) {
	a.runFanoutEvents(ctx, sleep)
}

func (a *Agent) runFanoutEvents(ctx context.Context, wait func(context.Context, time.Duration) bool) {
	hc := fanoutClient(a.FanoutCtl)
	boot, seq := "", uint64(0)
	backoff := time.Second
	// seedHeldProxies covers the first connect / restart; the periodic reconcile
	// (first one an interval from now) catches drift, so start the clock now.
	lastReconcile := time.Now()
	for ctx.Err() == nil {
		if a.flows.Load()&FlowStreams == 0 {
			a.setFanoutLive(false)
			if !wait(ctx, FanoutIdle) {
				return
			}
			continue
		}
		out, err := fanoutPoll(ctx, hc, boot, seq)
		if err != nil {
			a.setFanoutLive(false)
			if ctx.Err() != nil {
				return
			}
			logRuntimeError(a.Logf, "poll fanout events", err)
			if !wait(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, time.Minute)
			continue
		}
		backoff = time.Second
		if len(out.Events) > 0 {
			if err := a.spoolFanout(out); err != nil {
				a.logf("cluster: fanout events: %v", err)
				a.setFanoutLive(false)
				wait(ctx, backoff)
				continue // not advanced: the same events come again
			}
		}
		if out.Boot != boot {
			// The fanout (re)started: its in-memory stream registry is empty, so a
			// serve-only LB re-seeds every held proxy — no PHP re-registers per
			// request. No-op unless SeedFanout. Fires on the first connect too.
			a.seedHeldProxies(ctx)
		}
		if time.Since(lastReconcile) >= FanoutReconcileEvery {
			// Two-way reconcile: register held proxies the fanout lacks, clear
			// registrations that are no longer held proxies. Catches a failed
			// register/unregister or a bulk drain. No-op unless SeedFanout.
			a.reconcileFanout(ctx)
			lastReconcile = time.Now()
		}
		boot, seq = out.Boot, out.Seq
		a.setFanoutLive(true)
	}
}

var fanoutRequest = http.NewRequestWithContext

func fanoutPoll(ctx context.Context, hc *http.Client, boot string, seq uint64) (reply *fanoutReply, result error) {
	q := url.Values{"boot": {boot}, "since": {strconv.FormatUint(seq, 10)}, "wait": {strconv.Itoa(int(FanoutWait / time.Second))}}
	ctx, cancel := context.WithTimeout(ctx, FanoutWait+10*time.Second)
	defer cancel()
	req, err := fanoutRequest(ctx, http.MethodGet, "http://fanout/events?"+q.Encode(), nil)
	if err != nil {
		return nil, runtimeError("build fanout events request", err)
	}
	res, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { result = joinIOErrors(result, closeRuntimeResource(res.Body, "close HTTP response")) }()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fanout /events: HTTP %d", res.StatusCode) // an older daemon: 404
	}
	var out fanoutReply
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// spoolFanout hands on what the feed carried: the monitor transitions, then
// the daemon viewers that left (conn_close), which end in the connection
// registry while CONNECTIONS is on (Registry.FanoutClosed).
func (a *Agent) spoolFanout(out *fanoutReply) error {
	if err := a.spoolMonitor(out); err != nil {
		return err
	}
	if a.Registry == nil || a.flows.Load()&FlowConnections == 0 {
		return nil
	}
	var gone []string
	for _, e := range out.Events {
		if e.Type == "conn_close" && connUUID.MatchString(e.UUID) {
			gone = append(gone, e.UUID)
		}
	}
	if len(gone) == 0 {
		return nil
	}
	// A viewer that reconnected with the same uuid since is connected again:
	// only what the fanout no longer holds ends. Without an answer nothing
	// ends here; fanout_sync's reconcile catches it.
	live, err := fanoutConnections(a.FanoutCtl)
	if err != nil {
		return nil
	}
	still := gone[:0]
	for _, uuid := range gone {
		if _, on := live[uuid]; !on {
			still = append(still, uuid)
		}
	}
	n, err := a.Registry.FanoutClosed(still)
	if n > 0 {
		a.logf("cluster: %d daemon viewer(s) left the fanout", n)
	}
	return err
}

// fanoutConn is one live-TS viewer the fanout serves. StreamID and SinceMs
// are "" and 0 from a daemon that predates GET /connections?detail=1.
type fanoutConn struct {
	StreamID string
	SinceMs  int64
}

// fanoutConnections is the set of viewers connected to the fanout now, by
// uuid. It asks for the detailed shape and reads the bare uuid list an older
// daemon answers instead.
func fanoutConnections(sock string) (conns map[string]fanoutConn, result error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := fanoutRequest(ctx, http.MethodGet, "http://fanout/connections?detail=1", nil)
	if err != nil {
		return nil, runtimeError("build fanout connections request", err)
	}
	res, err := fanoutClient(sock).Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { result = joinIOErrors(result, closeRuntimeResource(res.Body, "close HTTP response")) }()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fanout /connections: HTTP %d", res.StatusCode)
	}
	var items []json.RawMessage
	if err := json.NewDecoder(res.Body).Decode(&items); err != nil {
		return nil, err
	}
	out := make(map[string]fanoutConn, len(items))
	for _, raw := range items {
		var uuid string
		if json.Unmarshal(raw, &uuid) == nil {
			out[uuid] = fanoutConn{}
			continue
		}
		var c struct {
			UUID     string `json:"uuid"`
			StreamID any    `json:"stream_id"`
			SinceMs  int64  `json:"since_ms"`
		}
		if json.Unmarshal(raw, &c) != nil || c.UUID == "" {
			continue
		}
		sid := ""
		if c.StreamID != nil {
			sid = fmt.Sprint(c.StreamID)
		}
		out[c.UUID] = fanoutConn{StreamID: sid, SinceMs: c.SinceMs}
	}
	return out, nil
}

// spoolMonitor writes the transitions as one P0 spool file.
func (a *Agent) spoolMonitor(out *fanoutReply) error {
	var events []map[string]any
	for _, e := range out.Events {
		id, err := strconv.Atoi(e.Stream)
		if e.Type != "monitor" || err != nil || id <= 0 {
			continue
		}
		var state map[string]any
		if json.Unmarshal(e.State, &state) != nil {
			continue
		}
		if src, ok := state["source"].(string); ok {
			state["source"] = redact.URL(src)
		}
		delete(state, "last_error") // free text from ffmpeg; may quote a URL
		events = append(events, map[string]any{"type": "stream.monitor", "d": map[string]any{"stream_id": id, "state": state}})
	}
	if len(events) == 0 {
		return nil
	}
	return spoolP0(a.SpoolDir, events)
}

func (a *Agent) setFanoutLive(on bool) {
	if a.fanoutLive.Swap(on) != on {
		a.logf("cluster: fanout events %s", map[bool]string{true: "followed", false: "not followed"}[on])
	}
}

// localExec runs the commands the agent can serve itself, within its own
// process: its control commands (fence.go), `conn.drop {uuid}` against the fanout's control socket (a daemon
// viewer, well under the plan's 1 s), and `conn.close {uuid, remove}` on the
// connection registry (a close MAIN decided). Anything else, or a fanout it cannot
// reach, goes to next (the node's PHP, cluster:exec).
func (a *Agent) localExec(next Executor) Executor {
	return func(ctx context.Context, cmd *Command, w WireCommand) (bool, []byte) {
		if handled, ok, result := a.controlExec(ctx, cmd); handled {
			return ok, result
		}
		if a.NodeRootGo && cmd.Type == "node.root" {
			// A PHP-free node runs the essential node.root commands in Go instead
			// of handing them to console.php cluster:exec (P6).
			return a.execNodeRootCmd(ctx, cmd)
		}
		if cmd.Type == "config.changed" && a.ReplicaDir != "" {
			// Another node's key changed hands: fetch the replica now, and
			// ack without waiting for the sync.
			a.ConfigChanged()
			return true, []byte(`{"result":true}`)
		}
		if cmd.Type == "conn.close" && a.Registry != nil {
			uuid, _ := cmd.Args["uuid"].(string)
			if !connUUID.MatchString(uuid) {
				return false, []byte("refused: bad uuid")
			}
			remove, _ := cmd.Args["remove"].(bool)
			if err := a.Registry.Close(uuid, remove); err != nil {
				return false, []byte(err.Error())
			}
			return true, []byte(`{"result":true}`)
		}
		if cmd.Type != "conn.drop" || a.FanoutCtl == "" {
			return next(ctx, cmd, w)
		}
		uuid, _ := cmd.Args["uuid"].(string)
		if !connUUID.MatchString(uuid) {
			return false, []byte("refused: bad uuid")
		}
		dctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		req, err := fanoutRequest(dctx, http.MethodDelete, "http://fanout/connections/"+uuid, nil)
		if err != nil {
			return false, []byte(runtimeError("build fanout disconnect request", err).Error())
		}
		res, err := fanoutClient(a.FanoutCtl).Do(req)
		if err != nil {
			return next(ctx, cmd, w)
		}
		if err := closeRuntimeResource(res.Body, "close fanout disconnect response"); err != nil {
			return false, []byte(err.Error())
		}
		switch res.StatusCode {
		case http.StatusNoContent, http.StatusOK:
			return true, []byte(`{"result":true}`)
		case http.StatusNotFound:
			return true, []byte(`{"result":false}`) // not connected here (any more)
		}
		return next(ctx, cmd, w)
	}
}
