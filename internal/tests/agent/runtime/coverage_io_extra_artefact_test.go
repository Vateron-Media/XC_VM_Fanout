package clusteragent

import (
	"context"
	"encoding/hex"
	"errors"
	"strconv"

	"encoding/json"
	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func extraHeldArtefact(t *testing.T, m *artefactMain, a *Agent) HeldCmd {
	t.Helper()
	data := []byte("artefact bytes")
	wire := m.command(1, TypeArtefactFetch, map[string]any{"artefact": grantFor("offair/connected", "connected.ts", data)}, data)
	var cmd Command
	if err := json.Unmarshal([]byte(wire.Doc), &cmd); err != nil {
		t.Fatal(err)
	}
	grant, _, err := parseGrant(cmd.CmdID, wire.Doc)
	if err != nil {
		t.Fatal(err)
	}
	h := HeldCmd{CmdID: cmd.CmdID, Seq: 1, Type: cmd.Type, Exp: cmd.Exp, Doc: wire.Doc, Sig: wire.Sig, Grant: grant}
	if err := a.Client.State.hold(h); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestCoverageIOExtraArtefactStateFailures(t *testing.T) {
	m, a, _, _ := newArtefactAgent(t)
	h := extraHeldArtefact(t, m, a)
	st := a.Client.State
	if err := st.hold(h); err != nil {
		t.Fatal(err)
	}
	if len(st.HeldCmds) != 1 {
		t.Fatal("redelivery duplicated a held command")
	}
	st.HeldCmds = append(st.HeldCmds, HeldCmd{CmdID: cmdIDFor(2), Seq: 2, Type: "node.root"})
	if err := st.hold(HeldCmd{CmdID: cmdIDFor(3), Seq: 3, Type: "node.root"}); err != nil {
		t.Fatal(err)
	}
	a.ArtefactDir = ""
	if held, _ := a.holdCommand(&Command{}, WireCommand{}); held {
		t.Fatal("download disabled but command held")
	}
	a.ArtefactDir = t.TempDir()
	goodPath := st.path
	st.path = filepath.Join(st.path, "blocked")
	wire := m.command(4, TypeArtefactFetch, map[string]any{"artefact": grantFor("offair/connected", "connected.ts", []byte("body"))}, []byte("body"))
	var cmd Command
	json.Unmarshal([]byte(wire.Doc), &cmd)
	if held, refusal := a.holdCommand(&cmd, wire); !held || refusal != nil {
		t.Fatal("command not retained on persistence error")
	}
	a.finishHeld(context.Background(), h, true, []byte(strings.Repeat("x", MaxResult+1)))
	if acks := m.acked(); len(acks) != 0 {
		t.Fatalf("unpersisted result acknowledged: %+v", acks)
	}
	if got := st.held()[0]; !got.Handed || len(got.Result) != MaxResult {
		t.Fatalf("bounded result not retained: %+v", got)
	}
	st.path = goodPath
	h.Handed = true
	h.Exp = 0
	a.Client.State.Epochs = nil
	a.Client = NewClient(a.Client.State, "test")
	if !a.ackHeld(context.Background(), h) {
		t.Fatal("expired ack was retained")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	a.artefactPass(ctx)
	a.handOver(context.Background(), HeldCmd{CmdID: cmdIDFor(9), Doc: "{"})
	if !ackAgain(&Denial{Reason: "REPLAY"}) || ackAgain(&Denial{Reason: "NODE_REVOKED"}) {
		t.Fatal("ack retry classification")
	}
}

func TestCoverageIOExtraArtefactDownloadFileFailures(t *testing.T) {
	for _, kind := range []string{"mkdir", "open", "stat", "chmod", "truncate", "write", "sync", "read", "size", "close", "rename", "save"} {
		t.Run(kind, func(t *testing.T) {
			m, a, _, _ := newArtefactAgent(t)
			h := extraHeldArtefact(t, m, a)
			oldOpen, oldSync, oldCopy, oldClose := openArtefactPart, syncArtefactPart, copyArtefactPart, closeArtefactPart
			defer func() {
				openArtefactPart, syncArtefactPart, copyArtefactPart, closeArtefactPart = oldOpen, oldSync, oldCopy, oldClose
			}()
			os.MkdirAll(a.ArtefactDir, 0700)
			part := filepath.Join(a.ArtefactDir, "."+h.CmdID+".part")
			switch kind {
			case "mkdir":
				a.ArtefactDir = filepath.Join(a.Client.State.path, "child")
			case "open":
				os.Mkdir(part, 0700)
			case "stat":
				openArtefactPart = func(p string, f int, m os.FileMode) (*os.File, error) {
					out, err := oldOpen(p, f, m)
					if err == nil {
						out.Close()
					}
					return out, err
				}
			case "chmod":
				openArtefactPart = func(string, int, os.FileMode) (*os.File, error) { return os.Open("/proc/self/status") }
			case "truncate":
				os.WriteFile(part, make([]byte, h.Grant.Size+1), 0600)
				openArtefactPart = func(p string, _ int, _ os.FileMode) (*os.File, error) { return os.Open(p) }
			case "write":
				openArtefactPart = func(p string, _ int, _ os.FileMode) (*os.File, error) { os.WriteFile(p, nil, 0600); return os.Open(p) }
			case "sync":
				syncArtefactPart = func(*os.File) error { return os.ErrPermission }
			case "read":
				copyArtefactPart = func(io.Writer, io.Reader) (int64, error) { return 0, os.ErrPermission }
			case "size":
				syncArtefactPart = func(f *os.File) error {
					if err := f.Sync(); err != nil {
						return err
					}
					return f.Truncate(0)
				}
			case "close":
				closeArtefactPart = func(f *os.File) error { f.Close(); return os.ErrPermission }
			case "rename":
				os.Mkdir(filepath.Join(a.ArtefactDir, h.CmdID), 0700)
			case "save":
				a.Client.State.path = filepath.Join(a.Client.State.path, "child")
			}
			ok, failed := a.download(context.Background(), h)
			if kind == "save" {
				if !ok || failed != "" {
					t.Fatal("checked download rejected because state save failed")
				}
			} else if ok {
				t.Fatal("failed file operation reported success")
			}
			if kind != "size" && failed != "" {
				t.Fatalf("retryable IO failure permanently refused the grant: %s", failed)
			}
			if kind == "size" && !strings.Contains(failed, "size mismatch") {
				t.Fatal(failed)
			}
		})
	}
}

func TestCoverageIOExtraArtefactProtocolFailures(t *testing.T) {
	for _, mode := range []string{"noepoch", "malformed", "canceled", "busy", "replay", "denialbusy", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			m, a, _, _ := newArtefactAgent(t)
			h := extraHeldArtefact(t, m, a)
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
			defer cancel()
			switch mode {
			case "noepoch":
				a.Client.State.Epochs = nil
				a.Client = NewClient(a.Client.State, "test")
			case "malformed":
				m.script = append(m.script, func(w http.ResponseWriter, reqCtx, nonce []byte, req map[string]any) {
					m.box(w, reqCtx, map[string]any{"eof": nil})
				})
			case "canceled":
				cancel()
			case "busy", "denialbusy", "replay":
				m.script = append(m.script, func(w http.ResponseWriter, reqCtx, nonce []byte, req map[string]any) {
					reason, status := "RATE_LIMITED", 503
					extra := map[string]any{"retry_after_ms": 1000, "op": "artefact"}
					if mode == "busy" {
						extra["lane"] = "bulk"
					}
					if mode == "replay" {
						reason, status = "REPLAY", 401
						extra["main_time_ms"] = time.Now().UnixMilli()
					}
					m.refuse(w, status, nonce, reason, extra)
				})
			case "timeout":
				a.Client.BulkHTTP = &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) { return nil, extraTimeout{} })}
			}
			if ok, _ := a.download(ctx, h); ok {
				t.Fatal("unavailable or invalid download completed")
			}
		})
	}
}

type extraTimeout struct{}

func (extraTimeout) Error() string   { return "timeout" }
func (extraTimeout) Timeout() bool   { return true }
func (extraTimeout) Temporary() bool { return true }

func TestCoverageIOExtraArtefactPassAndSweep(t *testing.T) {
	m, a, _, _ := newArtefactAgent(t)
	h := extraHeldArtefact(t, m, a)
	h.Handed = true
	a.Client.State.HeldCmds = []HeldCmd{h}
	a.Client.State.Epochs = nil
	a.Client = NewClient(a.Client.State, "test")
	if wait := a.artefactPass(context.Background()); wait != ArtefactPause {
		t.Fatal("pending ack not retried")
	}
	h.Handed = false
	h.Type = "node.root"
	h2 := h
	h2.CmdID = cmdIDFor(2)
	h2.Type = TypeArtefactFetch
	h3 := h2
	h3.CmdID = cmdIDFor(3)
	h3.Type = "node.root"
	a.Client.State.HeldCmds = []HeldCmd{h, h2, h3}
	if wait := a.artefactPass(context.Background()); wait != ArtefactPause {
		t.Fatal("paused downloads not deferred")
	}
	a.sweepArtefacts()
	os.MkdirAll(a.ArtefactDir, 0700)
	os.WriteFile(filepath.Join(a.ArtefactDir, "other"), nil, 0600)
	entries, err := os.ReadDir(a.ArtefactDir)
	if err != nil {
		t.Fatal(err)
	}
	oldRead, oldEvery := artefactReadDir, artefactSweepEvery
	defer func() { artefactReadDir, artefactSweepEvery = oldRead, oldEvery }()
	var other os.DirEntry
	for _, entry := range entries {
		if entry.Name() == "other" {
			other = entry
		}
	}
	artefactReadDir = func(string) ([]os.DirEntry, error) { return []os.DirEntry{ioBadEntry{other}}, nil }
	a.sweepArtefacts()
	artefactReadDir = oldRead
	artefactSweepEvery = 0
	a.Client.State.HeldCmds = nil
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	a.RunArtefacts(ctx)
	(&Agent{}).sweepArtefacts()
}

func TestCoverageIOExtraArtefactRejectsSignedInvalidJSON(t *testing.T) {
	m, a, _, _ := newArtefactAgent(t)
	h := extraHeldArtefact(t, m, a)
	m.script = append(m.script, func(w http.ResponseWriter, reqCtx, nonce []byte, req map[string]any) {
		ts := uint64(time.Now().UnixMilli())
		rn := make([]byte, 16)
		responseCtx, err := cc.ResponseContext(reqCtx, 200, octet, ts, rn)
		if err != nil {
			panic(err)
		}
		body, err := cc.Box(m.keys.EncDown, responseCtx, []byte("{"))
		if err != nil {
			panic(err)
		}
		w.Header().Set("Content-Type", octet)
		w.Header().Set(cc.HTs, strconv.FormatUint(ts, 10))
		w.Header().Set(cc.HNonce, hex.EncodeToString(rn))
		w.Header().Set(cc.HSig, hex.EncodeToString(cc.MAC(m.keys.MacDown, responseCtx, body)))
		w.Write(body)
	})
	if _, err := a.Client.Artefact(context.Background(), h.Grant, h.CmdID, 0, h.Grant.Size); !errors.Is(err, errBadReply) {
		t.Fatalf("signed invalid JSON classified as %v", err)
	}
}

func TestCoverageIOExtraArtefactReplayWaitCancellation(t *testing.T) {
	m, a, _, _ := newArtefactAgent(t)
	h := extraHeldArtefact(t, m, a)
	oldMax := ReplayWaitMax
	ReplayWaitMax = 50 * time.Millisecond
	defer func() { ReplayWaitMax = oldMax }()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for attempt := 0; attempt < 2; attempt++ {
		last := attempt == 1
		m.script = append(m.script, func(w http.ResponseWriter, reqCtx, nonce []byte, req map[string]any) {
			if last {
				time.AfterFunc(10*time.Millisecond, cancel)
			}
			m.refuse(w, 401, nonce, "REPLAY", map[string]any{"retry_after_ms": 1000, "main_time_ms": time.Now().UnixMilli()})
		})
	}
	if ok, failed := a.download(ctx, h); ok || failed != "" {
		t.Fatalf("canceled replay should remain resumable: %t %s", ok, failed)
	}
	if len(m.requests()) != 2 {
		t.Fatal("download did not reach the second verified replay refusal")
	}
}
