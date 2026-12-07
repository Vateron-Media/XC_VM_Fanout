package clusteragent

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func TestCoverageIOExtraReplicaRecordLengths(t *testing.T) {
	m, a := newReplicaMain(t)
	for _, body := range [][]byte{nil, binary.BigEndian.AppendUint32(nil, 100)} {
		sealed, err := cc.Seal(m.boxPub, "replica", m.uuid, body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Client.OpenRecord(sealed, "rep"); err == nil {
			t.Fatal("malformed record accepted")
		}
	}
}

func TestCoverageIOExtraReplicaStoreAndBlocklistErrors(t *testing.T) {
	m, a := newReplicaMain(t)
	dir := a.ReplicaDir
	deltas := filepath.Join(dir, "blocklist.d")
	os.MkdirAll(deltas, 0700)
	etag := etagOf("fixture")
	whole := m.wholeSection(t, "settings", m.uuid, etag, map[string]any{"x": 1})
	w := &wholeReply{Etag: etag, Sealed: whole["sealed"].(string)}
	for _, name := range []string{"settings.rep", "settings.json"} {
		t.Run(name, func(t *testing.T) {
			os.Mkdir(filepath.Join(dir, name), 0700)
			defer os.Remove(filepath.Join(dir, name))
			if err := a.storeWhole(dir, "settings", w); err == nil {
				t.Fatal("unwritable whole section accepted")
			}
		})
	}
	if err := a.dropWhole(dir, "settings", "bad"); err == nil {
		t.Fatal("invalid ETag accepted")
	}
	os.Remove(filepath.Join(dir, "settings.rep"))
	os.Mkdir(filepath.Join(dir, "settings.rep"), 0700)
	os.WriteFile(filepath.Join(dir, "settings.rep", "held"), nil, 0600)
	if err := a.dropWhole(dir, "settings", etag); err == nil {
		t.Fatal("drop failure ignored")
	}
	for _, sealed := range []string{"!", m.record(t, m.panel, "blk", map[string]any{"seq": 1})} {
		if err := a.storeDelta(deltas, sealed, 1, 1); err == nil {
			t.Fatal("invalid delta accepted")
		}
	}
	section := m.section(t, m.uuid, 1, etag)["section"].(map[string]any)
	os.Mkdir(filepath.Join(dir, "blocklist.rep"), 0700)
	if err := a.storeSection(dir, deltas, etag, section["sealed"].(string), 1); err == nil {
		t.Fatal("section write failure ignored")
	}
	os.Remove(filepath.Join(dir, "blocklist.rep"))
	writeRecord := func(tag string, doc map[string]any, name string) {
		t.Helper()
		b, err := base64.StdEncoding.DecodeString(m.record(t, m.panel, tag, doc))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	base := func(data any) map[string]any {
		return map[string]any{"section": "blocklist", "node": m.uuid, "etag": etag, "seq": 1, "data": data}
	}
	for _, data := range []any{false, map[string]any{"ip": false}, nil} {
		writeRecord("rep", base(data), "blocklist.rep")
		_, err := a.openBlocklist(dir, etag)
		if data == nil {
			if err != nil {
				t.Fatal(err)
			}
		} else if err == nil {
			t.Fatal("invalid blocklist data accepted")
		}
	}
	writeRecord("rep", base(map[string]any{"ip": []string{"203.0.113.1"}}), "blocklist.rep")
	for _, kind := range []string{"read", "open", "order"} {
		t.Run(kind, func(t *testing.T) {
			p := filepath.Join(deltas, "0000000000000000002.blk")
			switch kind {
			case "read":
				os.Mkdir(p, 0700)
			case "open":
				os.WriteFile(p, []byte("bad seal"), 0600)
			case "order":
				writeRecord("blk", map[string]any{"seq": 1}, filepath.Join("blocklist.d", filepath.Base(p)))
			}
			if _, err := a.openBlocklist(dir, etag); err == nil {
				t.Fatal("invalid stored delta accepted")
			}
			os.RemoveAll(p)
		})
	}
}

func TestCoverageIOExtraReplicaSyncFailures(t *testing.T) {
	ctx := context.Background()
	if err := (&Agent{}).SyncReplica(ctx); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"quarantine", "mkdir", "materialise", "state", "delta", "section", "unreadable", "rounds"} {
		t.Run(kind, func(t *testing.T) {
			m, a := newReplicaMain(t)
			switch kind {
			case "quarantine":
				a.Client.State.Quarantine = "manual"
			case "mkdir":
				file := filepath.Join(a.ReplicaDir, "block")
				os.WriteFile(file, nil, 0600)
				a.ReplicaDir = filepath.Join(file, "child")
			case "materialise":
				m.next = []map[string]any{m.section(t, m.uuid, 1, etagOf("x"))}
				os.Mkdir(filepath.Join(a.ReplicaDir, "blocklist.json"), 0700)
			case "state":
				os.Mkdir(filepath.Join(a.ReplicaDir, "state.json"), 0700)
			case "delta":
				m.next = []map[string]any{{"seq": 1, "delta": "bad"}}
			case "section":
				m.next = []map[string]any{{"seq": 1, "section": map[string]any{"etag": "bad", "sealed": "bad"}}}
			case "unreadable":
				m.whole = []map[string]any{{"blocklist": false}}
			case "rounds":
				for i := 0; i < 100; i++ {
					m.next = append(m.next, map[string]any{"seq": i + 1, "more": true})
				}
			}
			err := a.SyncReplica(ctx)
			switch kind {
			case "quarantine", "rounds", "materialise":
				if err != nil {
					t.Fatal(err)
				}
			default:
				if err == nil {
					t.Fatal("sync failure ignored")
				}
			}
		})
	}
}

func TestCoverageIOExtraReplicaPartsAndRecheckFailures(t *testing.T) {
	m, a := newReplicaMain(t)
	etag := etagOf("x")
	ctx := context.Background()
	m.deny = "DB"
	if _, err := a.fetchParts(ctx, "settings", etag, 1); err == nil {
		t.Fatal("failed part fetch accepted")
	}
	m.partQ = []map[string]any{{"section": "settings", "etag": etag, "n": 0, "parts": 1, "data": ""}}
	if _, err := a.fetchParts(ctx, "settings", etag, 1); err == nil {
		t.Fatal("empty part accepted")
	}
	// A record with a failed whole-section write keeps its ETag unchanged.
	os.Mkdir(filepath.Join(a.ReplicaDir, "settings.json"), 0700)
	m.settings = []map[string]any{m.wholeSection(t, "settings", m.uuid, etag, map[string]any{"x": 1})}
	if err := a.SyncReplica(ctx); err == nil {
		t.Fatal("whole section write error ignored")
	}
	// An invalid stored section must be re-fetched even when its state reset cannot be saved.
	os.Remove(filepath.Join(a.ReplicaDir, "settings.rep"))
	state := ReplicaState{SettingsEtag: etag}
	b, _ := json.Marshal(state)
	os.WriteFile(filepath.Join(a.ReplicaDir, "state.json"), b, 0600)
	oldWrite := writeReplicaState
	defer func() { writeReplicaState = oldWrite }()
	writeReplicaState = func(string, []byte, os.FileMode) error { return os.ErrPermission }
	a.recheckLocked(a.ReplicaDir)
	if LoadReplicaState(a.ReplicaDir).SettingsEtag != etag {
		t.Fatal("failed state write replaced the persisted cursor")
	}
}

func TestCoverageIOExtraReplicaApplyCancellationAndPolicyLog(t *testing.T) {
	a := &Agent{Apply: func(context.Context) error { return nil }, lastApply: time.Now()}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	a.runApply(ctx)
	_, a = newReplicaMain(t)
	a.GatewayPolicyFile = filepath.Join(a.ReplicaDir, "bad-policy", "policy.json")
	// A malformed policy section reports an error without replacing the live policy.
	os.WriteFile(filepath.Join(a.ReplicaDir, "policy.json"), []byte("{"), 0600)
	logs := 0
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	a.Logf = func(format string, args ...any) {
		if strings.Contains(format, "gateway policy") {
			logs++
			cancel()
		}
	}
	a.RunReplica(ctx)
	if logs == 0 {
		t.Fatal("policy failure not reported")
	}
	if _, err := os.Stat(a.GatewayPolicyFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("malformed policy replaced live document")
	}
}

func TestCoverageIOExtraReplicaResyncAndStoredDeltaRemoval(t *testing.T) {
	m, a := newReplicaMain(t)
	a.replicaResync.Store(true)
	if err := a.SyncReplica(context.Background()); err != nil {
		t.Fatal(err)
	}
	have, ok := m.asked[0]["have"].(map[string]any)
	if !ok {
		t.Fatal("resync did not send held section map")
	}
	for _, etag := range have {
		if etag != "" {
			t.Fatal("resync reused a held ETag")
		}
	}
	if _, _, err := wholePart(map[string]json.RawMessage{"settings": json.RawMessage("false")}, "settings"); err == nil {
		t.Fatal("boolean whole reply accepted")
	}
	if _, err := a.openBlocklist(t.TempDir(), etagOf("missing")); err == nil {
		t.Fatal("missing blocklist accepted")
	}
	etag := etagOf("section")
	dir := a.ReplicaDir
	deltas := filepath.Join(dir, "blocklist.d")
	if err := a.storeSection(dir, deltas, etag, base64.StdEncoding.EncodeToString([]byte("invalid seal")), 1); err == nil {
		t.Fatal("unverified section accepted")
	}
	section := m.section(t, m.uuid, 1, etag)["section"].(map[string]any)
	if err := a.storeSection(dir, deltas, etag, section["sealed"].(string), 1); err != nil {
		t.Fatal(err)
	}
	delta := m.record(t, m.panel, "blk", map[string]any{"seq": 2, "remove": []string{"203.0.113.1"}, "add": []string{"203.0.113.2"}})
	if err := a.storeDelta(deltas, delta, 1, 2); err != nil {
		t.Fatal(err)
	}
	if err := a.materialise(dir, ReplicaState{BlocklistEtag: etag}); err != nil {
		t.Fatal(err)
	}
	data := readJSON(t, filepath.Join(dir, "blocklist.json"))["data"].(map[string]any)
	ips := data["ip"].([]any)
	if len(ips) != 1 || ips[0] != "203.0.113.2" {
		t.Fatalf("delta removal/addition lost: %#v", ips)
	}
}
