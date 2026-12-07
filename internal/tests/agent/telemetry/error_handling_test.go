package telemetry

import (
	"bytes"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func captureTelemetryErrors(t *testing.T) *bytes.Buffer {
	t.Helper()
	b := new(bytes.Buffer)
	old := log.Writer()
	log.SetOutput(b)
	t.Cleanup(func() { log.SetOutput(old) })
	return b
}
func validTelemetryFixture(t *testing.T) *Sampler {
	t.Helper()
	root := t.TempDir()
	writeFiles(t, root, map[string]string{
		"stat": "cpu 100 0 50 850\n", "cpuinfo": "processor: 0\nmodel name: Test CPU\n",
		"loadavg": "0.5 0.25 0.10\n", "uptime": "123.4 50\n", "meminfo": "MemTotal: 1000 kB\nMemAvailable: 600 kB\n", "sys/kernel/osrelease": "test-kernel\n",
		"net/dev": "header\nheader\neth0: 100 10 0 0 0 0 0 0 200 20 0 0 0 0 0 0\n",
	})
	return &Sampler{Proc: root, Home: root, SysNet: filepath.Join(root, "sysnet")}
}
func TestMalformedCountersNeverBecomeSuccessfulZeroMeasurements(t *testing.T) {
	logs := captureTelemetryErrors(t)
	s := validTelemetryFixture(t)
	now := time.Now()
	s.Sample(now)
	writeFiles(t, s.Proc, map[string]string{"stat": "cpu 100 bad 50 850\n", "net/dev": "header\nheader\neth0: 100 10 bad 0 0 0 0 0 200 20 0 0 0 0 0 0\n", "loadavg": "1 bad 3\n", "uptime": "bad 50\n", "meminfo": "MemTotal: broken kB\nMemAvailable: 600 kB\n"})
	s.Sample(now.Add(time.Second))
	got := s.Latest()
	for _, key := range []string{"cpu", "load", "uptime_s", "mem_total_kb", "mem_avail_kb"} {
		if _, ok := got[key]; ok {
			t.Fatalf("invalid %s reported: %#v", key, got[key])
		}
	}
	if rates := got["net"].(map[string]NetRate); len(rates) != 0 {
		t.Fatal("malformed interface counted", rates)
	}
	for _, operation := range []string{"parse CPU statistics", "parse network counters", "parse loadavg", "parse uptime", "parse memory statistics"} {
		if !strings.Contains(logs.String(), operation) {
			t.Fatalf("failure not observable: %s logs=%s", operation, logs)
		}
	}
	// The malformed sample must not replace the previous valid CPU baseline.
	writeFiles(t, s.Proc, map[string]string{"stat": "cpu 130 0 70 900\n", "net/dev": "header\nheader\neth0: 300 30 0 0 0 0 0 0 400 40 0 0 0 0 0 0\n", "loadavg": "1 2 3\n", "uptime": "124.9 50\n", "meminfo": "MemTotal: 1000 kB\nMemAvailable: 600 kB\n"})
	s.Sample(now.Add(2 * time.Second))
	if got := s.Latest()["cpu"]; got != 50.0 {
		t.Fatalf("recovery from last good counters: %v", got)
	}
	if len(s.Latest()["net"].(map[string]NetRate)) != 0 {
		t.Fatal("missing interface baseline produced a made-up rate")
	}
}
func TestMalformedFloatingPointStatisticsAreOmitted(t *testing.T) {
	captureTelemetryErrors(t)
	for _, value := range []string{"", "1 2", "NaN 2 3", "+Inf 2 3", "-1 2 3", "1e9999 2 3"} {
		s := validTelemetryFixture(t)
		writeFiles(t, s.Proc, map[string]string{"loadavg": value})
		s.Sample(time.Now())
		if _, ok := s.Latest()["load"]; ok {
			t.Fatalf("load %q accepted", value)
		}
	}
	for _, value := range []string{"", "NaN", "+Inf", "-1", "1e9999", "9223372036854775808"} {
		s := validTelemetryFixture(t)
		writeFiles(t, s.Proc, map[string]string{"uptime": value})
		s.Sample(time.Now())
		if _, ok := s.Latest()["uptime_s"]; ok {
			t.Fatalf("uptime %q accepted", value)
		}
	}
	s := validTelemetryFixture(t)
	writeFiles(t, s.Proc, map[string]string{"meminfo": "MemTotal: -1 kB\nMemAvailable: 600 kB\n"})
	s.Sample(time.Now())
	if _, ok := s.Latest()["mem_total_kb"]; ok {
		t.Fatal("negative memory accepted")
	}
	writeFiles(t, s.Proc, map[string]string{"meminfo": "MemTotal: 1000 kB\n"})
	s.Sample(time.Now())
	if _, ok := s.Latest()["mem_total_kb"]; ok {
		t.Fatal("incomplete memory sample accepted")
	}
}

type failedCPUFile struct {
	io.Reader
	closeErr error
}

func (f failedCPUFile) Close() error { return f.closeErr }

type failedCPUReader struct{}

func (failedCPUReader) Read([]byte) (int, error) { return 0, os.ErrPermission }
func TestCPUReadAndCloseFailuresAreObservable(t *testing.T) {
	logs := captureTelemetryErrors(t)
	old := openCPUStat
	defer func() { openCPUStat = old }()
	s := &Sampler{Proc: t.TempDir()}
	openCPUStat = func(string) (io.ReadCloser, error) {
		return failedCPUFile{Reader: failedCPUReader{}, closeErr: os.ErrPermission}, nil
	}
	if _, ok := s.cpuTimes(); ok {
		t.Fatal("read failure accepted")
	}
	if !strings.Contains(logs.String(), "read CPU statistics") || !strings.Contains(logs.String(), "close CPU statistics") {
		t.Fatal(logs.String())
	}
	logs.Reset()
	openCPUStat = func(string) (io.ReadCloser, error) {
		return failedCPUFile{Reader: strings.NewReader("cpu 1 2 3 4\n"), closeErr: os.ErrClosed}, nil
	}
	if _, ok := s.cpuTimes(); !ok {
		t.Fatal("valid CPU counters rejected")
	}
	if logs.Len() != 0 {
		t.Fatal("already closed reader logged", logs)
	}
	openCPUStat = func(string) (io.ReadCloser, error) {
		return failedCPUFile{Reader: strings.NewReader(strings.Repeat("x", 70<<10)), closeErr: nil}, nil
	}
	if _, ok := s.cpuTimes(); ok {
		t.Fatal("scanner overflow accepted")
	}
}
func TestOptionalMissingStatisticsAreQuietAndFailuresAreLogged(t *testing.T) {
	logs := captureTelemetryErrors(t)
	root := t.TempDir()
	s := &Sampler{Proc: root, SysNet: root, LocalFile: filepath.Join(root, "absent.json")}
	if s.local(time.Now()) != nil || s.speed("absent") != 0 {
		t.Fatal("optional fallback changed")
	}
	if err := os.Mkdir(filepath.Join(root, "123"), 0700); err != nil {
		t.Fatal(err)
	}
	s.processes() // A process can disappear after ReadDir, before cmdline is read.
	if logs.Len() != 0 {
		t.Fatal("normal optional absence logged", logs)
	}
	writeFiles(t, root, map[string]string{"eth0/speed": "malformed"})
	if s.speed("eth0") != 0 {
		t.Fatal("legacy unknown speed changed")
	}
	if !strings.Contains(logs.String(), "parse interface speed") {
		t.Fatal(logs.String())
	}
	if err := os.MkdirAll(filepath.Join(root, "eth1/speed"), 0700); err != nil {
		t.Fatal(err)
	}
	s.speed("eth1")
	if !strings.Contains(logs.String(), "read interface speed") {
		t.Fatal(logs.String())
	}
	writeFiles(t, root, map[string]string{"124/cmdline/not-a-file": ""})
	s.processes()
	if !strings.Contains(logs.String(), "read process command") {
		t.Fatal(logs.String())
	}
	loop := filepath.Join(root, "loop")
	if err := os.Symlink(loop, loop); err != nil {
		t.Fatal(err)
	}
	s.LocalFile = loop
	s.local(time.Now())
	if !strings.Contains(logs.String(), "stat local statistics") {
		t.Fatal(logs.String())
	}
}
