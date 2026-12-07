package nativesrc

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func TestIdleActivityUsesElapsedTime(t *testing.T) {
	r := newIdleTimeout(io.NopCloser(strings.NewReader("ab")), time.Hour)
	defer r.Close()
	origin := r.origin
	initial := time.Duration(r.last.Load())
	if origin.IsZero() || initial < 0 || initial > time.Since(origin) {
		t.Fatalf("initial activity is not relative elapsed time: origin=%v last=%v", origin, initial)
	}
	var b [1]byte
	for _, want := range []byte("ab") {
		n, err := r.Read(b[:])
		last := time.Duration(r.last.Load())
		if n != 1 || err != nil || b[0] != want {
			t.Fatalf("read %q, %d, %v", b, n, err)
		}
		if last < initial || last > time.Since(origin) {
			t.Fatalf("activity stored wall time instead of elapsed nanoseconds: %v", last)
		}
		if r.origin != origin || r.idle != time.Hour {
			t.Fatal("activity changed the immutable origin or configured idle bound")
		}
		initial = last
	}
	if _, err := r.Read(b[:]); err != io.EOF || time.Duration(r.last.Load()) != initial {
		t.Fatalf("EOF changed activity or its error: %v", err)
	}
}

func TestIdleActivitySurvivesTicksThenTimesOut(t *testing.T) {
	const idle = time.Second
	pr, pw := io.Pipe()
	defer pw.Close()
	r := newIdleTimeout(pr, idle)
	defer r.Close()
	writes := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(300 * time.Millisecond)
		defer ticker.Stop()
		for i := byte(0); i < 7; i++ {
			if i > 0 {
				<-ticker.C
			}
			if _, err := pw.Write([]byte{i}); err != nil {
				writes <- err
				return
			}
		}
		writes <- nil
	}()
	var b [1]byte
	for i := byte(0); i < 7; i++ {
		if _, err := io.ReadFull(r, b[:]); err != nil || b[0] != i {
			t.Fatalf("active source interrupted at byte%d: %q, %v", i, b, err)
		}
	}
	if err := <-writes; err != nil {
		t.Fatal(err)
	}
	if time.Duration(r.last.Load()) <= idle {
		t.Fatal("fixture did not keep the source active across a watchdog tick")
	}
	if _, err := r.Read(b[:]); !errors.Is(err, io.ErrClosedPipe) || !strings.Contains(err.Error(), "source idle for 1s") {
		t.Fatalf("silent source did not report its idle bound: %v", err)
	}
	if !r.stalled.Load() || time.Since(r.origin)-time.Duration(r.last.Load()) < idle {
		t.Fatal("watchdog closed the source before its configured idle period")
	}
}
