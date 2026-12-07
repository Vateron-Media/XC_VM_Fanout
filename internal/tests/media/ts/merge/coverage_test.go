package tsmerge

import (
	"bytes"
	"io"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/mux"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/media/ts/pes"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/testkit/tsfixture"
)

type idleMergeInput struct {
	io.ReadCloser
	bound time.Duration
}

func (r idleMergeInput) IdleBound() time.Duration { return r.bound }

func bareMerge() *Merger {
	m := &Merger{done: make(chan struct{}), gens: make([]int, 2), pids: []map[uint16]uint16{{}}}
	m.pr, m.pw = io.Pipe()
	m.video = &input{r: io.NopCloser(bytes.NewReader(nil)), units: make(chan unit, 4), done: m.done}
	m.audio = []*input{{r: io.NopCloser(bytes.NewReader(nil)), units: make(chan unit, 4), done: m.done}}
	return m
}

func TestMergeInputBookkeepingAndClock(t *testing.T) {
	in := &input{units: make(chan unit)}
	in.setPMT(1, []byte{2})
	in.setPMT(1, []byte{2})
	if in.gen != 1 {
		t.Fatal("identical PMT increments generation")
	}
	in.end(nil)
	if in.ended() != io.EOF {
		t.Fatal("nil end was not EOF")
	}
	for _, b := range [][]byte{make([]byte, 188), append(make([]byte, 7), tsfixture.Fill(1)...)} {
		var p [188]byte
		err := next(bytes.NewReader(b), p[:])
		if len(b) == 188 && err == nil {
			t.Fatal("missing sync accepted")
		}
		if len(b) > 188 && (err != nil || p[0] != 0x47) {
			t.Fatalf("resync: %x %v", p[:4], err)
		}
	}
	p := tsfixture.Keyframe(0x101, 100)
	p[3] = 0x20
	if _, ok := dts(p); ok {
		t.Fatal("adaptation-only DTS")
	}
	mux := tsmux.NewAV()
	b := mux.WriteVideo(nil, []byte{1}, 200, 100, true)
	if got, ok := dts(b[:188]); !ok || got != 100 {
		t.Fatalf("DTS %d %v", got, ok)
	}
	m := bareMerge()
	defer m.Close()
	m.video.r = idleMergeInput{m.video.r, time.Second}
	m.audio[0].r = idleMergeInput{m.audio[0].r, 2 * time.Second}
	if m.IdleBound() != 2*time.Second {
		t.Fatal("maximum idle bound")
	}
	go func() { time.Sleep(time.Millisecond); m.stop() }()
	if _, ok, ended := m.wait(0, time.Now().Add(time.Second)); ok || !ended {
		t.Fatal("wait ignores cancellation")
	}
}

func TestMergeScannerCancellationAndPacketResync(t *testing.T) {
	for _, audio := range []bool{false, true} {
		body := append([]byte{9, 8, 7}, videoStream(0, 90000)...)
		if audio {
			body = append([]byte{9}, audioStream(0, 90000)...)
		}
		done := make(chan struct{})
		close(done)
		in := &input{r: io.NopCloser(bytes.NewReader(body)), units: make(chan unit), done: done}
		if audio {
			in.scanAudio()
		} else {
			in.scanVideo()
		}
	}
	// Leading untimed data can flush in bounded chunks even without a PES start.
	body := bytes.Repeat(tsfixture.Fill(1), maxUnitBytes/pktSize+2)
	done := make(chan struct{})
	close(done)
	in := &input{r: io.NopCloser(bytes.NewReader(body)), units: make(chan unit), done: done}
	in.scanVideo()
	// Null packets and empty final units are discarded.
	in = &input{r: io.NopCloser(bytes.NewReader(tsfixture.Fill(0x1fff))), units: make(chan unit, 1), done: make(chan struct{})}
	in.scanVideo()
	if len(in.units) != 0 || in.ended() != io.EOF {
		t.Fatal("null packet was retained")
	}
	// An untimed preamble is emitted when a real frame starts.
	in = &input{r: io.NopCloser(bytes.NewReader(append(bytes.Repeat(tsfixture.Fill(1), maxUnitBytes/pktSize+1), videoStream(0)...))), units: make(chan unit, 4), done: make(chan struct{})}
	in.scanVideo()
	if len(in.units) < 2 {
		t.Fatal("untimed video preamble was not flushed")
	}
}

func TestMergeRunFailurePaths(t *testing.T) {
	for _, kind := range []string{"nil end", "corrupt offsets", "reader gone", "cancel video", "cancel audio", "video budget", "audio budget", "finished audio"} {
		t.Run(kind, func(t *testing.T) {
			m := bareMerge()
			defer m.Close()
			v := unit{pkts: tsfixture.Fill(1), hasTS: true, ts: 0}
			switch kind {
			case "nil end":
				close(m.video.units)
				m.audio[0].end(io.EOF)
			case "corrupt offsets":
				v.pmtAt = []int{1000}
				m.video.units <- v
				close(m.video.units)
				m.audio[0].end(io.EOF)
			case "reader gone":
				m.pr.Close()
				m.video.units <- v
				m.audio[0].end(io.EOF)
			case "cancel video":
				m.audio[0].end(io.EOF)
				m.stop()
			case "cancel audio":
				m.stop()
			case "video budget":
				v.pkts = make([]byte, maxUnitBytes+1)
				m.video.units <- v
				m.audio[0].end(io.EOF)
			case "audio budget":
				m.video.units <- v
				m.audio[0].units <- unit{pkts: make([]byte, maxUnitBytes+1)}
				close(m.audio[0].units)
			case "finished audio":
				m.video.units <- v
				m.video.units <- unit{hasTS: true, ts: soundLess + 1}
				m.audio[0].units <- unit{pkts: tsfixture.Fill(1), hasTS: true}
				m.audio[0].end(io.EOF)
			}
			go m.run()
			_, err := io.ReadAll(m.pr)
			if kind == "reader gone" {
				select {
				case <-m.done:
				case <-time.After(time.Second):
					t.Fatal("writer ignored reader close")
				}
				return
			}
			if kind == "nil end" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil {
				t.Fatal("failure did not reach reader")
			}
			if kind == "corrupt offsets" && !strings.Contains(err.Error(), "panic") {
				t.Fatalf("panic not contained: %v", err)
			}
		})
	}
}

func TestPMTRebuildMalformedTablesAndLanguage(t *testing.T) {
	sec := func(pkt []byte) []byte { var a tspes.SectionAssembler; return a.Feed(pkt) }
	for _, which := range []string{"video overflow", "audio missing", "audio overflow", "audio descriptor overflow", "padding", "stable PID", "oversize section"} {
		t.Run(which, func(t *testing.T) {
			m := bareMerge()
			defer m.Close()
			v, a := sec(pmt(0x1b)), sec(pmt(aac))
			switch which {
			case "video overflow":
				v[1], v[2] = 15, 255
			case "audio missing":
				a = nil
			case "audio overflow":
				a[1], a[2] = 15, 255
			case "audio descriptor overflow":
				a[15], a[16] = 15, 255
			case "padding":
				a[12] = 0
			case "stable PID":
				m.pids[0][esPID] = 0x555
			case "oversize section":
				body := bytes.Repeat([]byte{0x0f, 0xe2, 0, 0xf0, 0}, 201)
				a = tsmux.Section(2, append(append([]byte(nil), a[3:12]...), body...))
			}
			m.video.setPMT(pmtPID, v)
			m.audio[0].setPMT(pmtPID, a)
			m.rebuild()
			if which == "video overflow" || which == "oversize section" {
				if m.built != nil {
					t.Fatal("invalid table replaced PMT")
				}
				return
			}
			if len(m.built) == 0 {
				t.Fatal("valid video table lost")
			}
			if which == "stable PID" && m.pids[0][esPID] != 0x555 {
				t.Fatal("playing PID moved")
			}
			m.rebuild()
		})
	}
	m := bareMerge()
	defer m.Close()
	m.pmtOut()
	if len(m.out) != 0 {
		t.Fatal("unbuilt PMT emitted")
	}
	e := []byte{aac, 0xe1, 0, 0xf0, 6, 0x0a, 4, 'e', 'n', 'g', 0}
	if got := withLanguage(e, "rus"); !bytes.Equal(got, e) {
		t.Fatal("existing language replaced")
	}
}

func TestRepeatedTablesAndIgnoredAudioPackets(t *testing.T) {
	body := tsfixture.Concat(tsfixture.PAT(pmtPID), pmt(0x1b))
	body = append(body, bytes.Repeat(pmt(0x1b), maxUnitBytes/pktSize+1)...)
	in := &input{r: io.NopCloser(bytes.NewReader(body)), units: make(chan unit, 2), done: make(chan struct{})}
	in.scanVideo()
	if err := in.ended(); err == nil || !strings.Contains(err.Error(), "table budget") {
		t.Fatalf("table budget: %v", err)
	}
	in = &input{r: io.NopCloser(bytes.NewReader(append(audioStream(0), tsfixture.Fill(0x777)...))), units: make(chan unit, 2), done: make(chan struct{})}
	in.scanAudio()
	if len(in.units) != 1 {
		t.Fatal("unrelated audio PID retained")
	}
	m := bareMerge()
	defer m.Close()
	var asm tspes.SectionAssembler
	v := asm.Feed(pmt(0x1b))
	asm.Reset()
	a := asm.Feed(pmt(aac))
	m.video.setPMT(pmtPID, v)
	m.audio[0].setPMT(pmtPID, a)
	m.rebuild()
	a = append([]byte(nil), a...)
	a[12] = 0x87
	m.audio[0].setPMT(pmtPID, a)
	m.rebuild()
	if m.ver != 1 {
		t.Fatal("changed table retained PMT version")
	}
}

func TestMergeCancellationWhileWaitingForVideo(t *testing.T) {
	m := bareMerge()
	defer m.Close()
	m.audio[0].units <- unit{hasTS: true}
	go m.run()
	go func() { time.Sleep(time.Millisecond); m.stop() }()
	if _, err := io.ReadAll(m.pr); err != io.ErrClosedPipe {
		t.Fatalf("video wait cancellation: %v", err)
	}
}

func TestMergeWaitReceivesAfterBlocking(t *testing.T) {
	for _, closeInput := range []bool{false, true} {
		t.Run(map[bool]string{false: "unit arrives", true: "input ends"}[closeInput], func(t *testing.T) {
			m := bareMerge()
			defer m.Close()
			type result struct {
				unit      unit
				ok, ended bool
			}
			started := make(chan string)
			finished := make(chan result, 1)
			go func() {
				var ownStack [128]byte
				n := runtime.Stack(ownStack[:], false)
				header := strings.Fields(string(ownStack[:n]))
				started <- header[0] + " " + header[1] + " "
				u, ok, ended := m.wait(0, time.Now().Add(10*time.Second))
				finished <- result{u, ok, ended}
			}()
			prefix := []byte(<-started + "[select")
			stack := make([]byte, 1<<20)
			deadline := time.Now().Add(5 * time.Second)
			for {
				n := runtime.Stack(stack, true)
				if at := bytes.Index(stack[:n], prefix); at >= 0 {
					frame := bytes.SplitN(stack[at:n], []byte("\n\n"), 2)[0]
					if bytes.Contains(frame, []byte("(*Merger).wait(")) {
						break
					}
				}
				if time.Now().After(deadline) {
					t.Fatal("audio waiter never blocked in its timed select")
				}
				runtime.Gosched()
			}
			// The fast nonblocking select cannot park a goroutine: this now reaches the timed receive.
			if closeInput {
				m.audio[0].end(io.EOF)
			} else {
				m.audio[0].units <- unit{ts: 90000, hasTS: true}
			}
			got := <-finished
			if closeInput {
				if got.ok || !got.ended {
					t.Fatalf("closed input: %+v", got)
				}
			} else if !got.ok || got.ended || !got.unit.hasTS || got.unit.ts != 90000 {
				t.Fatalf("delayed audio: %+v", got)
			}
		})
	}
}
