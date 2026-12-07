package server

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
)

type liveCoverageWriter struct {
	header  http.Header
	body    bytes.Buffer
	calls   int
	onWrite func(int, []byte) (int, error)
}

func (w *liveCoverageWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}
func (w *liveCoverageWriter) WriteHeader(int) {}
func (w *liveCoverageWriter) Write(b []byte) (int, error) {
	w.calls++
	n, err := len(b), error(nil)
	if w.onWrite != nil {
		n, err = w.onWrite(w.calls, b)
	}
	w.body.Write(b[:n])
	return n, err
}

type liveDeadlineWriter struct{ *liveCoverageWriter }

func (w liveDeadlineWriter) SetWriteDeadline(time.Time) error { return nil }
func (w liveDeadlineWriter) FlushError() error                { return nil }

func liveCoverageStream() (*Manager, *Stream) {
	m := NewManager(1<<20, 10000, 2, 6, time.Hour)
	m.viewerIdleNS.Store(0)
	st := m.GetOrCreate("coverage-live")
	feedStream(st)
	return m, st
}
func checkLiveCoverageDetached(t *testing.T, st *Stream) {
	t.Helper()
	st.mu.Lock()
	refs := st.refs
	st.mu.Unlock()
	if refs != 0 || len(st.connUUIDs()) != 0 {
		t.Fatalf("viewer leaked: refs=%d conns=%v", refs, st.connUUIDs())
	}
}

func TestServeLivePlainWritesTrackBytesAndReleaseViewer(t *testing.T) {
	for _, uuid := range []string{"", "plain-viewer"} {
		t.Run(uuid, func(t *testing.T) {
			m, st := liveCoverageStream()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			var account *connStat
			writer := &liveCoverageWriter{onWrite: func(call int, b []byte) (int, error) {
				if call == 1 && uuid != "" {
					st.connMu.Lock()
					account = st.conns[uuid]
					st.connMu.Unlock()
				}
				if call == 2 {
					cancel()
				}
				return len(b), nil
			}}
			req := httptest.NewRequest("GET", "/live/coverage-live?c="+uuid, nil).WithContext(ctx)
			m.serveLive(writer, req)
			if writer.calls != 2 || writer.body.Len() <= 376 {
				t.Fatalf("plain writer got %d writes, %d bytes", writer.calls, writer.body.Len())
			}
			if account != nil && account.bytes.Load() != int64(writer.body.Len()) {
				t.Fatalf("delivered bytes=%d want %d", account.bytes.Load(), writer.body.Len())
			}
			checkLiveCoverageDetached(t, st)
		})
	}
}

func TestServeLiveHeaderWriteFailureReleasesViewer(t *testing.T) {
	for _, deadlined := range []bool{false, true} {
		t.Run(map[bool]string{false: "unsupported deadline", true: "supported deadline"}[deadlined], func(t *testing.T) {
			m, st := liveCoverageStream()
			writer := &liveCoverageWriter{onWrite: func(int, []byte) (int, error) { return 7, errors.New("broken viewer") }}
			var response http.ResponseWriter = writer
			if deadlined {
				response = liveDeadlineWriter{writer}
			}
			m.serveLive(response, httptest.NewRequest("GET", "/live/coverage-live?c=failed", nil))
			if writer.calls != 1 || writer.body.Len() != 7 {
				t.Fatal("failed header continued streaming")
			}
			checkLiveCoverageDetached(t, st)
		})
	}
}

func TestServeLivePrunedJoinAndKickStopBeforeBurst(t *testing.T) {
	for _, kick := range []bool{false, true} {
		t.Run(map[bool]string{false: "pruned history", true: "panel kick"}[kick], func(t *testing.T) {
			m, st := liveCoverageStream()
			writer := &liveCoverageWriter{onWrite: func(_ int, b []byte) (int, error) {
				if kick {
					if !st.dropConn("evicted") {
						t.Fatal("viewer not registered before header")
					}
				} else {
					st.Hub.Flush()
					st.Publish(tsfixture.KeyframePCR(0x101, 900000, 900000))
				}
				return len(b), nil
			}}
			m.serveLive(liveDeadlineWriter{writer}, httptest.NewRequest("GET", "/live/coverage-live?c=evicted", nil))
			if writer.calls != 1 {
				t.Fatalf("invalidated join wrote %d times", writer.calls)
			}
			checkLiveCoverageDetached(t, st)
		})
	}
}

func TestServeLiveExpiredIdleTimerResetsAfterSlowHeader(t *testing.T) {
	// Legacy asynchronous timer channels retain an expired tick until resetIdle drains it.
	t.Setenv("GODEBUG", "asynctimerchan=1")
	probe := time.NewTimer(time.Hour)
	defer probe.Stop()
	if cap(probe.C) != 1 {
		t.Fatal("asynchronous timers not enabled")
	}
	m, st := liveCoverageStream()
	m.viewerIdleNS.Store(int64(time.Millisecond))
	ctx, cancel := context.WithTimeout(context.Background(), runResizeEvery+time.Second)
	defer cancel()
	writer := &liveCoverageWriter{onWrite: func(call int, b []byte) (int, error) {
		if call == 1 {
			time.Sleep(runResizeEvery + 10*time.Millisecond)
		} else {
			cancel()
		}
		return len(b), nil
	}}
	m.serveLive(liveDeadlineWriter{writer}, httptest.NewRequest("GET", "/live/coverage-live", nil).WithContext(ctx))
	if writer.calls != 2 {
		t.Fatalf("fresh data dropped by expired idle timer: writes=%d", writer.calls)
	}
	checkLiveCoverageDetached(t, st)
}

func TestServeLiveOverlayWriteFailureStopsSession(t *testing.T) {
	shortOverlayWindow(t, 100*time.Millisecond)
	m, st := liveCoverageStream()
	m.SetOverlay(catFFmpeg(t), "/font.ttf")
	m.signals.set("overlay-viewer", pendingSignal{text: "message"})
	writer := &liveCoverageWriter{onWrite: func(call int, b []byte) (int, error) {
		if call > 1 {
			return 0, errors.New("overlay viewer closed")
		}
		return len(b), nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	m.serveLive(liveDeadlineWriter{writer}, httptest.NewRequest("GET", "/live/coverage-live?c=overlay-viewer", nil).WithContext(ctx))
	if writer.calls != 2 {
		t.Fatalf("overlay failure writes=%d", writer.calls)
	}
	if m.signals.peek("overlay-viewer") {
		t.Fatal("failed overlay not consumed")
	}
	checkLiveCoverageDetached(t, st)
}
