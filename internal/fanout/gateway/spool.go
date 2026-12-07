package gateway

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"
	"unsafe"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
)

// spoolStaleAfter is EventSpool::STALE_AFTER: an agent that has not touched
// flows.json for this long is not draining its spool.
const spoolStaleAfter = 120 * time.Second

var spoolRandom = rand.Reader
var chmodSpool = os.Chmod

// agentAlive is EventSpool::agentAlive.
func agentAlive(flows string, now time.Time) bool {
	fi, err := os.Stat(flows)
	return err == nil && now.Sub(fi.ModTime()) <= spoolStaleAfter
}

// connLimit is the conn.limit event StreamAuth::validateConnections spools on
// each playlist request of a line with a limit, for MAIN to enforce it.
func connLimit(r *Refresh, clientIP string) map[string]any {
	d := map[string]any{"uuid": r.UUID, "ip": clientIP, "user_agent": r.UserAgent}
	if r.HMAC != "" {
		hmac, _ := jsonInt(json.RawMessage(r.HMAC))
		d["hmac_id"], d["hmac_identifier"], d["max_connections"] = hmac, r.Identifier, r.MaxConns
	} else {
		d["user_id"] = r.UserID
	}
	return d
}

// spoolAppend is EventSpool::append of one event to a lane: one file,
// <hrtime>-<pid>-<rand>.ndjson, written aside and renamed in, so the agent
// (which sends the lane in name order) never reads half of it. hrtime is
// CLOCK_MONOTONIC, PHP's hrtime(true), so the gateway's files sort among the
// panel's by when they were written.
func spoolAppend(dir, lane, typ string, d map[string]any, now time.Time) error {
	laneDir := filepath.Join(dir, lane)
	if err := os.MkdirAll(laneDir, 0o750); err != nil {
		return fmt.Errorf("create spool lane %s: %w", laneDir, err)
	}
	var line bytes.Buffer
	enc := json.NewEncoder(&line)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(map[string]any{"type": typ, "t": now.UnixMilli(), "d": d}); err != nil {
		return fmt.Errorf("encode spool event %s: %w", typ, err)
	}
	var rnd [2]byte
	if _, err := io.ReadFull(spoolRandom, rnd[:]); err != nil {
		return fmt.Errorf("spool event %s entropy: %w", typ, err)
	}
	name := fmt.Sprintf("%019d-%d-%04x.ndjson", monotonicNS(), os.Getpid(), binary.BigEndian.Uint16(rnd[:]))
	tmp, err := os.CreateTemp(laneDir, ".gw-*.tmp")
	if err != nil {
		return fmt.Errorf("create spool temporary file in %s: %w", laneDir, err)
	}
	return writeSpoolFile(tmp, line.Bytes(), filepath.Join(laneDir, name))
}

func writeSpoolFile(tmp *os.File, line []byte, target string) error {
	_, werr := tmp.Write(line)
	cerr := tmp.Close()
	if werr != nil || cerr != nil {
		return errors.Join(fmt.Errorf("spool write %s: %w", target, errors.Join(werr, cerr)), removeSpoolTemp(tmp.Name()))
	}
	if err := chmodSpool(tmp.Name(), 0o640); err != nil {
		return errors.Join(fmt.Errorf("chmod spool %s: %w", tmp.Name(), err), removeSpoolTemp(tmp.Name()))
	}
	if err := os.Rename(tmp.Name(), target); err != nil {
		return errors.Join(fmt.Errorf("rename spool %s: %w", target, err), removeSpoolTemp(tmp.Name()))
	}
	return nil
}

func removeSpoolTemp(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove spool temporary file %s: %w", path, err)
	}
	return nil
}

// monotonicNS is CLOCK_MONOTONIC in nanoseconds (PHP's hrtime(true) on Linux).
func monotonicNS() int64 { return clockNS(1) } // CLOCK_MONOTONIC

func clockNS(clockID uintptr) int64 {
	var ts syscall.Timespec
	if _, _, e := syscall.Syscall(syscall.SYS_CLOCK_GETTIME, clockID, uintptr(unsafe.Pointer(&ts)), 0); e != 0 {
		dlog.Errorf("gateway", "read monotonic spool clock id=%d: %v", clockID, e)
		return time.Now().UnixNano()
	}
	return ts.Nano()
}
