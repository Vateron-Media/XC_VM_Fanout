package remux

import (
	"bytes"
	"context"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/pes"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/segment"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
)

type ingestTestConn struct {
	net.Conn
	write func([]byte) (int, error)
}

func (c ingestTestConn) Write(b []byte) (int, error)      { return c.write(b) }
func (c ingestTestConn) SetWriteDeadline(time.Time) error { return nil }

func TestIngestQueueAndWriteFailures(t *testing.T) {
	w := newIngestWriter("", func(string, ...any) {})
	for i := 0; i <= ingestQueue; i++ {
		w.send([]byte{1})
	}
	if w.dropped.Load() != 1 {
		t.Fatal("full queue did not drop")
	}
	w.drain()
	if len(w.queue) != 0 || w.dropped.Load() != ingestQueue+1 {
		t.Fatal("queue not drained")
	}
	timeout := &net.DNSError{IsTimeout: true}
	for _, kind := range []string{"hard", "complete timeout", "cancel", "closed", "stall"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			writer := newIngestWriter("", func(string, ...any) {})
			hard := errors.New("broken pipe")
			c := ingestTestConn{write: func(b []byte) (int, error) { return 0, timeout }}
			switch kind {
			case "hard":
				c.write = func([]byte) (int, error) { return 0, hard }
			case "complete timeout":
				c.write = func(b []byte) (int, error) { return len(b), timeout }
			case "cancel":
				cancel()
			case "closed":
				writer.close()
			case "stall":
				c.write = func([]byte) (int, error) { time.Sleep(ingestStall + time.Millisecond); return 0, timeout }
			}
			err := writer.write(ctx, c, []byte{1})
			if kind == "complete timeout" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil {
				t.Fatal("write failure ignored")
			}
		})
	}
}

func TestIngestUnavailableShutdownPaths(t *testing.T) {
	for _, closed := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		w := newIngestWriter(filepath.Join(t.TempDir(), "missing.sock"), func(string, ...any) {})
		if closed {
			w.close()
		} else {
			cancel()
		}
		w.run(ctx)
		cancel()
	}
}

func TestInspectorMissingTablesAndAudioOnly(t *testing.T) {
	var notes []string
	i := newInspector("source", nil, collect(&notes), collect(&notes))
	i.feed(nil)
	i.started = time.Now().Add(-noTablesAfter - time.Second)
	i.feed(tsfixture.Fill(1))
	i.feed(tsfixture.Fill(1))
	if len(notes) != 1 || !strings.Contains(notes[0], "no PAT/PMT") {
		t.Fatalf("missing table warning: %v", notes)
	}
	i.report([]tspes.ES{{PID: 0x101, Type: 0x0f}})
	if !strings.Contains(strings.Join(notes, "\n"), "no video") {
		t.Fatal("audio-only warning missing")
	}
}

func TestProgressAndPumpFailures(t *testing.T) {
	p := newProgress(t.TempDir())
	p.winStart = time.Now().Add(-2 * time.Second)
	p.add(4000)
	p.report(tsseg.Stats{}, false)
	if p.kbps <= 0 || p.winBytes != 0 {
		t.Fatal("bitrate window not advanced")
	}
	if clock(-1) != "00:00:00.000000" {
		t.Fatal("negative clock")
	}
	if err := Run(context.Background(), Config{Input: "http://example.test/missing"}); err == nil {
		t.Fatal("invalid segment config accepted")
	}
	now := time.Now()
	seg, err := tsseg.New(tsseg.Config{Playlist: filepath.Join(t.TempDir(), "list"), SegPattern: filepath.Join(t.TempDir(), "s%d.ts"), Now: func() time.Time { now = now.Add(200 * time.Millisecond); return now }, MaxNoKeyframe: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()
	if err := pump(context.Background(), bytes.NewReader(bytes.Repeat(tsfixture.Fill(1), 5)), seg, nil, nil, nil); !errors.Is(err, tsseg.ErrNoKeyframe) {
		t.Fatalf("segment failure not returned: %v", err)
	}
	bad := errors.New("read failed")
	if err := pump(context.Background(), failingRemuxReader{bad}, seg, nil, nil, nil); err != bad {
		t.Fatalf("read failure: %v", err)
	}
	var unconfirmed aligner
	if got := unconfirmed.push(tsfixture.Fill(1), func([]byte) {}); len(got) != 0 {
		t.Fatal("single packet confirmed without next sync")
	}
	var a aligner
	b := append([]byte{0x47}, make([]byte, 188)...)
	b = append(b, tsfixture.Fill(1)...)
	b = append(b, tsfixture.Fill(1)...)
	if got := a.push(b, func([]byte) {}); len(got) != 376 {
		t.Fatalf("false sync accepted: %d bytes", len(got))
	}
}

type failingRemuxReader struct{ err error }

func (r failingRemuxReader) Read([]byte) (int, error) { return 0, r.err }
