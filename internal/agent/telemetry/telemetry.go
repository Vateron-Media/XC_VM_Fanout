// Package telemetry samples node host statistics for agent heartbeats.
package telemetry

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Telemetry (plan, Phase 3): the node's host is sampled every second and the
// heartbeat carries the latest sample. MAIN turns it into the legacy
// servers.watchdog_data shape (HeartbeatService::toWatchdogData), so once the
// TELEMETRY flow is on the LB's watchdog, the stats part of cron:servers and
// network.py stop writing.
//
// What only PHP knows (nginx requests per second, the fanout daemon's
// status) the LB's watchdog keeps sampling and leaves in local.json beside
// the state; the sampler forwards it while it is fresh.

// TelemetryVersion is the telemetry document's format.
const TelemetryVersion = 1

type cpuTimes struct{ user, nice, sys, idle uint64 }

type netCounters struct{ rxBytes, rxPackets, rxErrs, txBytes, txPackets, txErrs uint64 }

// NetRate is one interface's traffic per second over the last sample.
type NetRate struct {
	InBytes    uint64 `json:"in_bytes"`
	InPackets  uint64 `json:"in_packets"`
	InErrors   uint64 `json:"in_errors"`
	OutBytes   uint64 `json:"out_bytes"`
	OutPackets uint64 `json:"out_packets"`
	OutErrors  uint64 `json:"out_errors"`
	RxTotal    uint64 `json:"rx_total"`
	TxTotal    uint64 `json:"tx_total"`
	Speed      int64  `json:"speed"`
}

// Sampler samples the host. Paths are fields so tests can point them at a
// fixture tree.
type Sampler struct {
	Proc      string // procfs mount, "/proc"
	SysNet    string // "/sys/class/net"
	Home      string // the deploy root whose filesystem is reported
	LocalFile string // PHP's local.json, "" for none

	mu      sync.Mutex
	prevCPU *cpuTimes
	prevNet map[string]netCounters
	prevAt  time.Time
	last    map[string]any
}

// NewSampler returns a sampler for this host, with local.json beside statePath.
func NewSampler(statePath string) *Sampler {
	return &Sampler{Proc: "/proc", SysNet: "/sys/class/net", Home: "/home/xc_vm", LocalFile: filepath.Join(filepath.Dir(statePath), "local.json")}
}

// Run samples every second until stop is closed.
func (s *Sampler) Run(stop <-chan struct{}) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	s.Sample(time.Now())
	for {
		select {
		case <-stop:
			return
		case now := <-t.C:
			s.Sample(now)
		}
	}
}

// Latest is the newest sample (nil before the first).
func (s *Sampler) Latest() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last
}

// Sample takes one sample.
func (s *Sampler) Sample(now time.Time) {
	out := map[string]any{"v": TelemetryVersion, "at_ms": now.UnixMilli()}

	cpu, cpuOK := s.cpuTimes()
	cores, name := s.cpuInfo()
	out["cpu_cores"], out["cpu_name"] = cores, name
	if b, ok := s.readHost("loadavg"); ok {
		if f := strings.Fields(string(b)); len(f) >= 3 {
			l := make([]float64, 3)
			valid := true
			for i := range l {
				v, err := strconv.ParseFloat(f[i], 64)
				if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
					log.Printf("telemetry: parse loadavg path=%s: invalid load field %d", filepath.Join(s.Proc, "loadavg"), i)
					valid = false
					break
				}
				l[i] = v
			}
			if valid {
				out["load"] = l
			}
		} else {
			log.Printf("telemetry: parse loadavg path=%s: missing load fields", filepath.Join(s.Proc, "loadavg"))
		}
	}
	total, avail := s.memInfo()
	if total >= 0 && avail >= 0 {
		out["mem_total_kb"], out["mem_avail_kb"] = total, avail
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(s.Home, &st); err == nil {
		out["disk_total"] = st.Blocks * uint64(st.Bsize)
		out["disk_free"] = st.Bavail * uint64(st.Bsize)
	} else {
		log.Printf("telemetry: stat filesystem path=%s: %v", s.Home, err)
	}
	if b, ok := s.readHost("sys/kernel/osrelease"); ok {
		out["kernel"] = strings.TrimSpace(string(b))
	}
	if b, ok := s.readHost("uptime"); ok {
		if f := strings.Fields(string(b)); len(f) > 0 {
			up, err := strconv.ParseFloat(f[0], 64)
			if err != nil || math.IsNaN(up) || math.IsInf(up, 0) || up < 0 || up >= float64(math.MaxInt64) {
				log.Printf("telemetry: parse uptime path=%s: invalid uptime", filepath.Join(s.Proc, "uptime"))
			} else {
				out["uptime_s"] = int64(up)
			}
		} else {
			log.Printf("telemetry: parse uptime path=%s: missing uptime", filepath.Join(s.Proc, "uptime"))
		}
	}
	producers, phpPIDs, fpmMaster := s.processes()
	out["stream_producers"] = producers
	if len(phpPIDs) > 0 || fpmMaster {
		out["php_pids"] = phpPIDs
	}
	counters := s.netCounters()
	ifaces := make([]string, 0, len(counters))
	for name := range counters {
		if name != "lo" && !strings.HasPrefix(name, "bond") {
			ifaces = append(ifaces, name)
		}
	}
	sort.Strings(ifaces)
	out["interfaces"] = ifaces
	if local := s.local(now); local != nil {
		out["local"] = local
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	secs := now.Sub(s.prevAt).Seconds()
	if cpuOK && s.prevCPU != nil {
		du, dn, ds, di := cpu.user-s.prevCPU.user, cpu.nice-s.prevCPU.nice, cpu.sys-s.prevCPU.sys, cpu.idle-s.prevCPU.idle
		if sum := du + dn + ds + di; sum > 0 {
			// As the legacy watchdog: user + system over user, nice, system and idle.
			out["cpu"] = float64(int64(float64(du+ds)/float64(sum)*10000)) / 100
		}
	}
	if s.prevNet != nil && secs > 0 {
		net := map[string]NetRate{}
		for name, c := range counters {
			p, ok := s.prevNet[name]
			if !ok || name == "lo" {
				continue
			}
			rate := func(a, b uint64) uint64 {
				if a < b {
					return 0
				}
				return uint64(float64(a-b) / secs)
			}
			net[name] = NetRate{
				InBytes: rate(c.rxBytes, p.rxBytes), InPackets: rate(c.rxPackets, p.rxPackets), InErrors: rate(c.rxErrs, p.rxErrs),
				OutBytes: rate(c.txBytes, p.txBytes), OutPackets: rate(c.txPackets, p.txPackets), OutErrors: rate(c.txErrs, p.txErrs),
				RxTotal: c.rxBytes, TxTotal: c.txBytes, Speed: s.speed(name),
			}
		}
		out["net"] = net
	}
	if cpuOK {
		s.prevCPU = &cpu
	}
	s.prevNet, s.prevAt = counters, now
	s.last = out
}

func (s *Sampler) readHost(name string) ([]byte, bool) {
	path := filepath.Join(s.Proc, name)
	b, err := os.ReadFile(path)
	if err != nil {
		log.Printf("telemetry: read host statistics path=%s: %v", path, err)
		return nil, false
	}
	return b, true
}

var openCPUStat = func(path string) (io.ReadCloser, error) { return os.Open(path) }

func (s *Sampler) cpuTimes() (cpuTimes, bool) {
	path := filepath.Join(s.Proc, "stat")
	f, err := openCPUStat(path)
	if err != nil {
		log.Printf("telemetry: open CPU statistics path=%s: %v", path, err)
		return cpuTimes{}, false
	}
	defer func() {
		if err := f.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			log.Printf("telemetry: close CPU statistics path=%s: %v", path, err)
		}
	}()
	sc := bufio.NewScanner(f)
	if !sc.Scan() {
		if err := sc.Err(); err != nil {
			log.Printf("telemetry: read CPU statistics path=%s: %v", path, err)
		} else {
			log.Printf("telemetry: parse CPU statistics path=%s: empty file", path)
		}
		return cpuTimes{}, false
	}
	x := strings.Fields(sc.Text())
	if len(x) < 5 || x[0] != "cpu" {
		log.Printf("telemetry: parse CPU statistics path=%s: missing aggregate counters", path)
		return cpuTimes{}, false
	}
	var n [4]uint64
	for i := range n {
		v, err := strconv.ParseUint(x[i+1], 10, 64)
		if err != nil {
			log.Printf("telemetry: parse CPU statistics path=%s: invalid counter %d", path, i)
			return cpuTimes{}, false
		}
		n[i] = v
	}
	return cpuTimes{user: n[0], nice: n[1], sys: n[2], idle: n[3]}, true
}

func (s *Sampler) cpuInfo() (int, string) {
	b, ok := s.readHost("cpuinfo")
	if !ok {
		return 0, ""
	}
	cores, name := 0, ""
	for _, line := range strings.Split(string(b), "\n") {
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch strings.TrimSpace(k) {
		case "processor":
			cores++
		case "model name":
			if name == "" {
				name = strings.TrimSpace(v)
			}
		}
	}
	return cores, name
}

func (s *Sampler) memInfo() (total, avail int64) {
	b, ok := s.readHost("meminfo")
	if !ok {
		return 0, 0
	}
	seenTotal, seenAvail := false, false
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		if f[0] != "MemTotal:" && f[0] != "MemAvailable:" {
			continue
		}
		v, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil || v < 0 {
			log.Printf("telemetry: parse memory statistics path=%s: invalid %s", filepath.Join(s.Proc, "meminfo"), f[0])
			return -1, -1 // An invalid measurement must not become a reported zero.
		}
		switch f[0] {
		case "MemTotal:":
			total, seenTotal = v, true
		case "MemAvailable:":
			avail, seenAvail = v, true
		}
	}
	if !seenTotal || !seenAvail {
		log.Printf("telemetry: parse memory statistics path=%s: missing memory counters", filepath.Join(s.Proc, "meminfo"))
		return -1, -1
	}
	return total, avail
}

// processes counts stream producers (ffmpeg, `xc_fanout remux`) as
// ProcessManager::countStreamProducers does, and lists the xc_vm PHP-FPM
// workers (ProcessManager::phpFpmWorkerPIDs).
func (s *Sampler) processes() (producers int, php []int, fpmMaster bool) {
	entries, err := os.ReadDir(s.Proc)
	if err != nil {
		log.Printf("telemetry: list processes path=%s: %v", s.Proc, err)
		return 0, nil, false
	}
	php = []int{}
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		path := filepath.Join(s.Proc, e.Name(), "cmdline")
		raw, err := os.ReadFile(path)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				log.Printf("telemetry: read process command path=%s: %v", path, err)
			}
			continue
		}
		if len(raw) == 0 {
			continue
		}
		argv := bytes.Split(bytes.TrimRight(raw, "\x00"), []byte{0})
		prog := filepath.Base(string(argv[0]))
		if prog == "ffmpeg" || (prog == "xc_fanout" && len(argv) > 1 && string(argv[1]) == "remux") {
			producers++
		}
		title := string(bytes.Join(argv, []byte(" ")))
		if strings.Contains(title, "php-fpm: pool xc_vm") {
			php = append(php, pid)
		} else if strings.Contains(title, "php-fpm: master process") {
			fpmMaster = true
		}
	}
	sort.Ints(php)
	return producers, php, fpmMaster
}

func (s *Sampler) netCounters() map[string]netCounters {
	out := map[string]netCounters{}
	b, ok := s.readHost("net/dev")
	if !ok {
		return out
	}
	lines := strings.Split(string(b), "\n")
	for _, line := range lines[min(2, len(lines)):] {
		name, rest, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		f := strings.Fields(rest)
		if len(f) < 16 {
			log.Printf("telemetry: parse network counters path=%s interface=%s: missing counters", filepath.Join(s.Proc, "net/dev"), strings.TrimSpace(name))
			continue
		}
		var n [6]uint64
		valid := true
		for i, field := range []int{0, 1, 2, 8, 9, 10} {
			v, err := strconv.ParseUint(f[field], 10, 64)
			if err != nil {
				log.Printf("telemetry: parse network counters path=%s interface=%s: invalid counter %d", filepath.Join(s.Proc, "net/dev"), strings.TrimSpace(name), field)
				valid = false
				break
			}
			n[i] = v
		}
		if valid {
			out[strings.TrimSpace(name)] = netCounters{rxBytes: n[0], rxPackets: n[1], rxErrs: n[2], txBytes: n[3], txPackets: n[4], txErrs: n[5]}
		}
	}
	return out
}

func (s *Sampler) speed(iface string) int64 {
	b, err := os.ReadFile(filepath.Join(s.SysNet, iface, "speed"))
	if err != nil {
		// Virtual and down interfaces commonly have no supported speed attribute.
		if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.EINVAL) && !errors.Is(err, syscall.EOPNOTSUPP) {
			log.Printf("telemetry: read interface speed path=%s: %v", filepath.Join(s.SysNet, iface, "speed"), err)
		}
		return 0
	}
	v, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		log.Printf("telemetry: parse interface speed path=%s: invalid speed", filepath.Join(s.SysNet, iface, "speed"))
		return 0 // Legacy speed=0 explicitly means unknown/unsupported.
	}
	return max(v, 0)
}

// local returns PHP's local.json when it was written in the last 10 s.
func (s *Sampler) local(now time.Time) map[string]any {
	if s.LocalFile == "" {
		return nil
	}
	fi, err := os.Stat(s.LocalFile)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("telemetry: stat local statistics path=%s: %v", s.LocalFile, err)
		}
		return nil
	}
	if now.Sub(fi.ModTime()) > 10*time.Second {
		return nil
	}
	if fi.Size() > 64<<10 {
		log.Printf("telemetry: read local statistics path=%s: exceeds size limit", s.LocalFile)
		return nil
	}
	b, err := os.ReadFile(s.LocalFile)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("telemetry: read local statistics path=%s: %v", s.LocalFile, err)
		}
		return nil
	}
	var doc map[string]any
	if err := json.Unmarshal(b, &doc); err != nil {
		log.Printf("telemetry: parse local statistics path=%s: invalid JSON", s.LocalFile)
		return nil
	}
	return doc
}
