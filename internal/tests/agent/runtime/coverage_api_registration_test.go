package clusteragent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

func TestCoverageAPIStreamRegistrationFailures(t *testing.T) {
	ctx := context.Background()
	a := &Agent{Logf: t.Logf}
	if err := a.superviseStream(ctx, 1, nil); err != nil {
		t.Fatal(err)
	}
	if err := a.unsuperviseStream(ctx, 1); err != nil {
		t.Fatal(err)
	}
	a.FanoutCtl = filepath.Join(t.TempDir(), "missing")
	if _, err := a.registerIngest(ctx, 1, "", ""); err == nil {
		t.Fatal("offline ingest registered")
	}
	if err := a.superviseStream(ctx, 1, json.RawMessage(`{}`)); err == nil {
		t.Fatal("offline stream supervised")
	}
	if err := a.fanoutMonitorCall(ctx, "PUT", 1, nil); err == nil {
		t.Fatal("offline monitor accepted")
	}
	if _, err := a.fanoutRegisteredIDs(ctx); err == nil {
		t.Fatal("offline list accepted")
	}
	if err := a.registerStream(ctx, 1, streamRegisterBody{}); err == nil {
		t.Fatal("offline registration accepted")
	}
	a.fanoutEnsure(ctx, "1")
	if _, _, ok := a.fanoutStreamStatus(ctx, "\x7f"); ok {
		t.Fatal("invalid status path accepted")
	}
	a.fanoutEnsure(ctx, "\x7f")
	oldRequest, oldRandom, oldMarshal := streamRequest, randomBytes, marshalStreamRegistration
	defer func() { streamRequest, randomBytes, marshalStreamRegistration = oldRequest, oldRandom, oldMarshal }()
	sentinel := errors.New("request unavailable")
	streamRequest = func(context.Context, string, string, io.Reader) (*http.Request, error) { return nil, sentinel }
	if _, err := a.registerIngest(ctx, 1, "", ""); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if _, err := a.fanoutRegisteredIDs(ctx); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if err := a.fanoutMonitorCall(ctx, "PUT", 1, nil); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if err := a.fanoutStreamCall(ctx, "PUT", 1, nil); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	streamRequest = oldRequest
	for _, at := range []int{1, 2} {
		calls := 0
		randomBytes = func(b []byte) (int, error) {
			calls++
			if calls == at {
				return 0, sentinel
			}
			return oldRandom(b)
		}
		if err := a.superviseStream(ctx, 1, json.RawMessage(`{"encrypt":true}`)); !errors.Is(err, sentinel) {
			t.Fatal("HLS entropy failure lost", err)
		}
	}
	randomBytes = oldRandom
	marshalStreamRegistration = func(any) ([]byte, error) { return nil, sentinel }
	if err := a.registerStream(ctx, 1, streamRegisterBody{}); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	marshalStreamRegistration = oldMarshal
	for _, status := range []int{500, 503, 200} {
		a.FanoutCtl = coverageAPIUnixHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status); io.WriteString(w, `{`) }))
		if _, err := a.registerIngest(ctx, 1, "", ""); err == nil {
			t.Fatal("invalid ingest reply accepted")
		}
		if _, err := a.fanoutRegisteredIDs(ctx); err == nil {
			t.Fatal("invalid list reply accepted")
		}
		if _, _, ok := a.fanoutStreamStatus(ctx, "1"); ok {
			t.Fatal("invalid status reply accepted")
		}
		if status != 200 {
			if err := a.fanoutMonitorCall(ctx, "PUT", 1, []byte(`{}`)); err == nil {
				t.Fatal("refused monitor accepted")
			}
			if err := a.registerStream(ctx, 1, streamRegisterBody{}); err == nil {
				t.Fatal("refused registration accepted")
			}
		}
	}
}

func TestCoverageAPIStreamSeedingFailures(t *testing.T) {
	ctx := context.Background()
	a := &Agent{ReplicaDir: t.TempDir(), SeedFanout: true, Logf: t.Logf, RelayKeyDir: t.TempDir()}
	dir := streamsDir(a.ReplicaDir)
	os.MkdirAll(dir, 0700)
	records := map[string]string{"1": `{}`, "2": `{"data":{"runtime":{"kind":"proxy","source":{"urls":["http://origin/live"]}}}}`, "3": `{"data":{"runtime":{"kind":"loopback"}}}`, "4": `{}`}
	for id, body := range records {
		os.WriteFile(filepath.Join(dir, id+".json"), []byte(body), 0600)
	}
	os.Chmod(filepath.Join(dir, "4.json"), 0)
	a.FanoutCtl = coverageAPIUnixHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	a.seedHeldProxies(ctx)
	a.registerLoopback(3)
	a.applyTranscode(ctx, 8, json.RawMessage(`{}`))
	if a.supervisedSpec[8] != nil {
		t.Fatal("failed supervision cached")
	}
	a.supervisedSpec = map[int64][]byte{8: []byte(`{}`)}
	a.releaseSupervision(8)
	if a.supervisedSpec[8] == nil {
		t.Fatal("failed release forgotten")
	}
	a.unseedFanoutRecord(8)
	a.reconcileFanout(ctx)
	a.FanoutCtl = coverageAPIUnixHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && r.URL.Path == "/streams" {
			io.WriteString(w, `{"streams":["99"]}`)
			return
		}
		w.WriteHeader(500)
	}))
	a.reconcileFanout(ctx)
	a.RelayKeyDir = coverageAPIBlockedPath(t)
	if _, ok := a.loopbackBody(3); ok {
		t.Fatal("unpersisted loopback key accepted")
	}
}
