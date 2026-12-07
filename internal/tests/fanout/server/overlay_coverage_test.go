package server

import (
	"bytes"
	"errors"
	"io"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/hub"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/join"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
)

type overlaySink struct {
	bytes.Buffer
	closed  bool
	onWrite func([]byte)
}

func (s *overlaySink) Write(b []byte) (int, error) {
	n, err := s.Buffer.Write(b)
	if s.onWrite != nil {
		s.onWrite(b)
	}
	return n, err
}
func (s *overlaySink) Close() error { s.closed = true; return nil }

func TestOverlayStoreZeroValueMissAndExpiredTake(t *testing.T) {
	var store signalStore
	store.set("viewer", pendingSignal{text: "message"})
	if sig, ok := store.take("viewer"); !ok || sig.text != "message" || sig.uuid != "viewer" {
		t.Fatalf("zero store=%+v %v", sig, ok)
	}
	store.set("other", pendingSignal{text: "keep"})
	if _, ok := store.take("missing"); ok || !store.peek("other") {
		t.Fatal("miss consumed another viewer's signal")
	}
	store.set("expired", pendingSignal{expires: time.Now().Add(-time.Hour)})
	if _, ok := store.take("expired"); ok || store.peek("expired") {
		t.Fatal("expired signal delivered")
	}
	if got := (&Stream{}).killChan("missing"); got != nil {
		t.Fatal("absent connection has kill channel")
	}
}

func TestOverlayDefaultsAndPipeSetupFailure(t *testing.T) {
	mgr := NewManager(1<<20, 30000, 2, 6, 0)
	mgr.SetOverlay(catFFmpeg(t), "/font.ttf")
	seg := []byte("original segment")
	if got := mgr.overlaySegment(seg, pendingSignal{}, ""); !bytes.Equal(got, seg) {
		t.Fatalf("default codec: %q", got)
	}
	st := mgr.GetOrCreate("coverage-overlay")
	cur := tsjoin.Cursor{GOP: 7, Off: 188}
	var original syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &original); err != nil {
		t.Fatal(err)
	}
	limit := original
	limit.Cur = 0
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	next, alive := mgr.overlayTSWindow(st, cur, func([]byte) error { t.Error("pipe failure wrote viewer bytes"); return nil }, pendingSignal{}, "")
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &original); err != nil {
		t.Fatal(err)
	}
	if next != cur || !alive {
		t.Fatalf("pipe setup failure=%+v,%v", next, alive)
	}
}

func overlayFeedStream() *Stream {
	st := &Stream{Hub: hub.New(1<<20, 2000)}
	st.Hub.Publish(tsfixture.PAT(0x100))
	st.Hub.Publish(tsfixture.PMT(0x100, 0x101))
	return st
}

func TestOverlayFeedStopsBeforeRingWithoutChangingCursor(t *testing.T) {
	st := overlayFeedStream()
	st.Hub.Publish(tsfixture.KeyframePCR(0x101, 0, 0))
	head, cur := st.Hub.Join(0)
	for _, stopMode := range []string{"cancelled", "deadline", "closed hub"} {
		t.Run(stopMode, func(t *testing.T) {
			shortOverlayWindow(t, time.Second)
			stop := make(chan struct{})
			if stopMode == "cancelled" {
				close(stop)
			}
			if stopMode == "deadline" {
				overlayTSDuration = -time.Second
			}
			if stopMode == "closed hub" {
				st.Hub.CloseAll()
			}
			sink := &overlaySink{}
			next := feedOverlayWindow(st, cur, 1<<20, sink, stop)
			if next != cur || !sink.closed || !bytes.Equal(sink.Bytes(), head) {
				t.Fatalf("stop=%s next=%+v closed=%v bytes=%d", stopMode, next, sink.closed, sink.Len())
			}
		})
	}
}

func TestOverlayFeedClosedHeaderPipeKeepsOriginalCursor(t *testing.T) {
	st := overlayFeedStream()
	_, cur := st.Hub.Join(0)
	cur.Off = 188
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := read.Close(); err != nil {
		t.Fatal(err)
	}
	if next := feedOverlayWindow(st, cur, 1<<20, write, nil); next != cur {
		t.Fatalf("header failed cursor=%+v", next)
	}
	if _, err := write.Write([]byte("x")); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("input not closed: %v", err)
	}
}

func TestOverlayFeedWriteFailureReleasesRingAndKeepsCursor(t *testing.T) {
	st := overlayFeedStream()
	st.Hub.Publish(tsfixture.KeyframePCR(0x101, 0, 0))
	head, cur := st.Hub.Join(0)
	read, write := io.Pipe()
	done := make(chan error, 1)
	go func() {
		got := make([]byte, len(head))
		_, err := io.ReadFull(read, got)
		if err == nil && !bytes.Equal(got, head) {
			err = errors.New("wrong program header")
		}
		read.CloseWithError(io.ErrClosedPipe)
		done <- err
	}()
	if next := feedOverlayWindow(st, cur, 1<<20, write, nil); next != cur {
		t.Fatalf("failed payload advanced cursor=%+v", next)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// A later publish/read must still work after the failed pinned run.
	st.Hub.Publish(tsfixture.KeyframePCR(0x101, 4*90000, 4*90000))
	b, _, _, _, behind, ended := st.Hub.Follow(tsjoin.Cursor{GOP: cur.GOP, Off: 188}, 1<<20)
	defer b.Release()
	if behind || ended || len(b.Parts) == 0 {
		t.Fatal("failed feed left the ring unusable")
	}
}

func TestOverlayFeedRecoversPrunedRewindAndStopsOnLostHistory(t *testing.T) {
	shortOverlayWindow(t, time.Second)
	st := overlayFeedStream()
	f := &ringFeeder{st: st}
	f.block()
	_, cur := st.Hub.Join(0)
	cur = followToEdge(t, st, cur)
	f.secs = 4
	first, last := f.block()
	stop := make(chan struct{})
	sink := &overlaySink{}
	writes := 0
	sink.onWrite = func([]byte) {
		writes++
		if writes == 2 {
			close(stop)
		}
	}
	next := feedOverlayWindow(st, cur, 1<<20, sink, stop)
	gens := videoGens(t, sink.Bytes())
	if next.GOP <= cur.GOP || !sink.closed || len(gens) == 0 || gens[0] != first || gens[len(gens)-1] != last {
		t.Fatalf("rewind recovery next=%+v gens=%v want %d..%d", next, gens, first, last)
	}
	// The same old block with unread bytes is genuinely lost and cannot be fed.
	stale := tsjoin.Cursor{GOP: cur.GOP}
	sink = &overlaySink{}
	if got := feedOverlayWindow(st, stale, 1<<20, sink, nil); got != stale || !sink.closed || len(videoGens(t, sink.Bytes())) != 0 {
		t.Fatalf("lost history fed or advanced: %+v", got)
	}
}

func TestOverlayFeedWakesForFreshPackets(t *testing.T) {
	shortOverlayWindow(t, time.Second)
	st := overlayFeedStream()
	f := &ringFeeder{st: st}
	f.block()
	_, cur := st.Hub.Join(0)
	stop := make(chan struct{})
	sink := &overlaySink{}
	writes := 0
	sink.onWrite = func([]byte) {
		writes++
		if writes == 2 {
			f.block()
		} else if writes == 3 {
			close(stop)
		}
	}
	next := feedOverlayWindow(st, cur, 1<<20, sink, stop)
	gens := videoGens(t, sink.Bytes())
	if len(gens) != 18 || gens[0] != 0 || gens[17] != 17 || next.GOP <= cur.GOP || !sink.closed {
		t.Fatalf("fresh feed next=%+v gens=%v", next, gens)
	}
}
