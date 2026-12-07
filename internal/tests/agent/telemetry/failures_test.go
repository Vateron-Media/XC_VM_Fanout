package telemetry

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSamplerMissingAndMalformedHostFiles(t *testing.T) {
	root := t.TempDir()
	s := NewSampler(filepath.Join(root, "agent.json"))
	s.Proc, s.SysNet, s.Home = filepath.Join(root, "missing"), root, filepath.Join(root, "missing")
	s.Sample(time.Now())
	got := s.Latest()
	if got["cpu_cores"] != 0 || got["mem_total_kb"] != int64(0) || got["stream_producers"] != 0 {
		t.Fatalf("missing host: %#v", got)
	}
	for _, body := range []string{"", "cpu 1 2", "other 1 2 3 4"} {
		writeFiles(t, root, map[string]string{"stat": body})
		s.Proc = root
		if _, ok := s.cpuTimes(); ok {
			t.Fatalf("accepted stat %q", body)
		}
	}
	writeFiles(t, root, map[string]string{"net/dev": "header\nheader\nmalformed\neth0: 1 2\n", "101/cmdline": ""})
	if len(s.netCounters()) != 0 {
		t.Fatal("malformed network counters accepted")
	}
	if n, _, _ := s.processes(); n != 0 {
		t.Fatal("empty process counted")
	}
	if err := os.Mkdir(filepath.Join(root, "102"), 0700); err != nil {
		t.Fatal(err)
	}
	s.processes()
	s.LocalFile = ""
	if s.local(time.Now()) != nil {
		t.Fatal("disabled local sample")
	}
	s.LocalFile = root
	if s.local(time.Now()) != nil {
		t.Fatal("directory accepted as local JSON")
	}
	for _, body := range []string{"{", strings.Repeat(" ", 65537)} {
		writeFiles(t, root, map[string]string{"local.json": body})
		s.LocalFile = filepath.Join(root, "local.json")
		if s.local(time.Now()) != nil {
			t.Fatal("invalid or oversized JSON accepted")
		}
	}
}

func TestSamplerCounterResetAndRunLifecycle(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, map[string]string{"net/dev": "header\nheader\neth0: 2 2 2 0 0 0 0 0 2 2 2 0 0 0 0 0\n"})
	s := &Sampler{Proc: root, Home: root, SysNet: root, prevNet: map[string]netCounters{"eth0": {rxBytes: 10, rxPackets: 10, rxErrs: 10, txBytes: 10, txPackets: 10, txErrs: 10}}, prevAt: time.Now().Add(-time.Second)}
	s.Sample(time.Now())
	if r := s.Latest()["net"].(map[string]NetRate)["eth0"]; r.InBytes != 0 || r.OutBytes != 0 {
		t.Fatalf("reset counters underflowed: %+v", r)
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() { s.Run(stop); close(done) }()
	deadline := time.Now().Add(4 * time.Second)
	initial := s.Latest()["at_ms"].(int64)
	for s.Latest()["at_ms"].(int64) < initial+900 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not stop")
	}
	if s.Latest()["at_ms"].(int64) < initial+900 {
		t.Fatal("ticker never sampled")
	}
}
