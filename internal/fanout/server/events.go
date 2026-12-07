package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
)

// GET /events (control socket) is this daemon's feed of monitor transitions,
// for the node's xc_agent (cluster API plan, Phase 5): a supervised stream's
// state as GET /monitor/<id> reports it, each time it changes, in order.
//
//	GET /events?boot=<boot>&since=<seq>&wait=<sec>
//	→ {"boot", "seq", "reset", "events": [{"seq", "type": "monitor", "stream", "state"}
//	                                     | {"seq", "type": "conn_close", "stream", "uuid"}]}
//
// Events after `since` come back at once; with none, the request is held up
// to `wait` seconds (at most 25) for the next. A consumer that is new, behind
// the ring, or talking to another daemon life (`boot` differs) gets `reset`
// and every supervised stream's current state instead, then carries on from
// `seq`.
//
// conn_close (Phase 6): a live-TS viewer's last connection for its uuid left
// the stream (the client went, or the panel dropped it). The node's agent ends
// the viewer in its connection registry at once, instead of waiting for
// fanout_sync to find the row gone from GET /connections. A reset carries no
// past closes: fanout_sync's reconcile still catches any the agent missed.

// EventsRing is how many transitions the daemon keeps for consumers catching up.
var EventsRing = 4096

// EventsWatch is how often supervised streams are compared with what was last
// published.
var EventsWatch = 250 * time.Millisecond

// EventsMaxWait caps how long a request is held.
const EventsMaxWait = 25 * time.Second

type monitorEvent struct {
	Seq    uint64            `json:"seq"`
	Type   string            `json:"type"`
	Stream string            `json:"stream"`
	State  *monitorStateView `json:"state,omitempty"`
	UUID   string            `json:"uuid,omitempty"`
}

type eventLog struct {
	mu   sync.Mutex
	boot string
	seq  uint64
	// ring is a circular buffer of the last EventsRing events, oldest at
	// head, n of them held. Its seqs are consecutive (every seq is pushed), so
	// a consumer's place in it is arithmetic, and a push never copies it.
	ring   []monitorEvent
	head   int
	n      int
	wake   chan struct{} // closed and replaced on every append
	last   map[string]string
	latest map[string]monitorStateView
}

var eventRandom = rand.Read
var marshalFingerprint = json.Marshal

func newEventLog() *eventLog {
	b := make([]byte, 8)
	boot := ""
	if _, err := eventRandom(b); err != nil {
		dlog.Errorf("monitor", "create event instance ID: %v", err)
		// This identifies a monitoring instance; it is not an authentication token.
		boot = fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano())
	} else {
		boot = hex.EncodeToString(b)
	}
	return &eventLog{boot: boot, wake: make(chan struct{}), last: map[string]string{}, latest: map[string]monitorStateView{}}
}

// fingerprint is what counts as a transition: everything but the counters
// that move on their own (uptime, the sampled bitrate).
func fingerprint(v monitorStateView) (string, error) {
	v.UptimeMS = 0
	if v.Meta != nil {
		m := *v.Meta
		m.BitrateKbps = 0
		v.Meta = &m
	}
	b, err := marshalFingerprint(v)
	if err != nil {
		return "", fmt.Errorf("encode monitor fingerprint: %w", err)
	}
	return string(b), nil
}

// observe records the states seen now and publishes the ones that changed.
func (l *eventLog) observe(states map[string]monitorStateView) {
	l.mu.Lock()
	defer l.mu.Unlock()
	changed := false
	ids := make([]string, 0, len(states))
	for id := range states {
		ids = append(ids, id)
	}
	sort.Strings(ids) // one order for transitions seen in the same tick
	for _, id := range ids {
		v := states[id]
		fp, err := fingerprint(v)
		if err != nil {
			dlog.Errorf("monitor", "stream=%s observe state: %v", id, err)
			continue
		}
		l.latest[id] = v
		if l.last[id] == fp {
			continue
		}
		l.last[id] = fp
		l.seq++
		sv := v
		l.push(monitorEvent{Seq: l.seq, Type: "monitor", Stream: id, State: &sv})
		changed = true
	}
	for id := range l.last {
		if _, ok := states[id]; !ok {
			delete(l.last, id) // no longer supervised: PHP's reconcile releases it
			delete(l.latest, id)
		}
	}
	if changed {
		close(l.wake)
		l.wake = make(chan struct{})
	}
}

// connClosed publishes that a live-TS viewer uuid left a stream.
func (l *eventLog) connClosed(stream, uuid string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seq++
	l.push(monitorEvent{Seq: l.seq, Type: "conn_close", Stream: stream, UUID: uuid})
	close(l.wake)
	l.wake = make(chan struct{})
}

// push adds e as the newest event, overwriting the oldest once the ring is
// full: O(1), where trimming a slice copied the whole ring on every event.
// The ring is sized from EventsRing at the first push. The caller holds mu.
func (l *eventLog) push(e monitorEvent) {
	if l.ring == nil {
		l.ring = make([]monitorEvent, max(1, EventsRing))
	}
	if l.n < len(l.ring) {
		l.ring[(l.head+l.n)%len(l.ring)] = e
		l.n++
		return
	}
	l.ring[l.head] = e // the oldest goes, and with it its state
	l.head = (l.head + 1) % len(l.ring)
}

// at is the i-th event held, oldest first. The caller holds mu.
func (l *eventLog) at(i int) monitorEvent { return l.ring[(l.head+i)%len(l.ring)] }

type eventsReply struct {
	Boot   string         `json:"boot"`
	Seq    uint64         `json:"seq"`
	Reset  bool           `json:"reset"`
	Events []monitorEvent `json:"events"`
}

// since answers a consumer: what follows seq, a reset snapshot, or (nil, wake)
// when there is nothing yet.
func (l *eventLog) since(boot string, seq uint64) (*eventsReply, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	oldest := l.seq + 1
	if l.n > 0 {
		oldest = l.at(0).Seq
	}
	if boot != l.boot || seq > l.seq || seq+1 < oldest {
		out := &eventsReply{Boot: l.boot, Seq: l.seq, Reset: true, Events: []monitorEvent{}}
		for id, v := range l.latest {
			sv := v
			out.Events = append(out.Events, monitorEvent{Seq: l.seq, Type: "monitor", Stream: id, State: &sv})
		}
		return out, nil
	}
	if seq == l.seq {
		return nil, l.wake
	}
	// oldest-1 <= seq < l.seq here, and the seqs held are consecutive: the
	// last l.seq-seq events are the ones after seq.
	k := int(l.seq - seq)
	out := &eventsReply{Boot: l.boot, Seq: l.seq, Events: make([]monitorEvent, 0, k)}
	for i := l.n - k; i < l.n; i++ {
		out.Events = append(out.Events, l.at(i))
	}
	return out, nil
}

// StartEvents watches the supervised streams until ctx ends.
func (m *Manager) StartEvents(ctx context.Context) {
	go func() {
		t := time.NewTicker(EventsWatch)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			m.events.observe(m.supervisedStates())
		}
	}()
}

func (m *Manager) supervisedStates() map[string]monitorStateView {
	out := map[string]monitorStateView{}
	if m.sup == nil {
		return out
	}
	for _, id := range m.sup.IDs() {
		if st := m.sup.State(id); st.Supervised {
			out[id] = m.monitorState(id, st)
		}
	}
	return out
}

func (m *Manager) serveEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	seq, seqErr := strconv.ParseUint(q.Get("since"), 10, 64)
	if seqErr != nil && !errors.Is(seqErr, strconv.ErrRange) {
		seq = 0 // Optional missing/malformed cursor starts from the beginning.
	}
	wait, waitErr := strconv.Atoi(q.Get("wait"))
	if waitErr != nil && !errors.Is(waitErr, strconv.ErrRange) {
		wait = 0 // Optional missing/malformed wait does not long-poll.
	}
	// Range errors retain the parser's saturated values for compatibility.
	deadline := time.NewTimer(min(EventsMaxWait, time.Duration(max(0, wait))*time.Second))
	defer deadline.Stop()
	for {
		out, wake := m.events.since(q.Get("boot"), seq)
		if out == nil {
			select {
			case <-wake:
				continue
			case <-deadline.C:
				m.events.mu.Lock()
				out = &eventsReply{Boot: m.events.boot, Seq: m.events.seq, Events: []monitorEvent{}}
				m.events.mu.Unlock()
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, r.URL.Path, out)
		return
	}
}
