package clusteragent

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func TestCoverageAPIRekeyFailures(t *testing.T) {
	ctx := context.Background()
	f, st := newFake(t)
	c := NewClient(st, "test")
	st.MainURLs = []string{"http://main/cluster/v1/"}
	c.HTTP = &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) { return nil, errors.New("offline") })}
	if _, err := c.Challenge(ctx); err == nil {
		t.Fatal("offline challenge accepted")
	}
	if _, err := c.PanelBoxPub(ctx); err == nil {
		t.Fatal("offline box key accepted")
	}
	if _, err := c.Rekey(ctx, nil); err == nil {
		t.Fatal("offline panel key rekeyed")
	}
	for _, mode := range []string{"status", "unsigned", "json", "node", "challenge", "bad-key"} {
		t.Run(mode, func(t *testing.T) {
			c.HTTP = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				doc := map[string]any{"typ": "xcvm-challenge", "cn": st.NodeUUID, "challenge": base64.StdEncoding.EncodeToString(make([]byte, 32)), "panel_box_pub": "%"}
				if mode == "node" {
					doc["cn"] = "foreign"
				}
				if mode == "challenge" {
					doc["challenge"] = "%"
				}
				b, _ := json.Marshal(doc)
				if mode == "json" {
					b = []byte(`{`)
				}
				if mode != "unsigned" {
					w.Header().Set(cc.HPanelSig, coverageAPIPanelHeader(f.panel, "hlt", b).Get(cc.HPanelSig))
				}
				if mode == "status" {
					w.WriteHeader(503)
				}
				w.Write(b)
			}))
			if mode == "bad-key" {
				if _, err := c.PanelBoxPub(ctx); err == nil {
					t.Fatal("invalid panel box key accepted")
				}
			} else if _, err := c.Challenge(ctx); err == nil {
				t.Fatal("untrusted challenge accepted")
			}
		})
	}
	st.PanelBoxPub = make([]byte, 32)
	if _, err := c.PanelBoxPub(ctx); err != nil {
		t.Fatal(err)
	}
	c.HTTP = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(502) }))
	if _, err := c.Rekey(ctx, nil); err == nil {
		t.Fatal("bad challenge rekeyed")
	}
	oldKey, oldRandom := newEphemeralKey, randomBytes
	defer func() { newEphemeralKey, randomBytes = oldKey, oldRandom }()
	sentinel := errors.New("entropy failure")
	newEphemeralKey = func() ([]byte, []byte, error) { return nil, nil, sentinel }
	if _, err := c.rekeyOnce(ctx, nil, &Challenge{}, nil); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	newEphemeralKey = oldKey
	if _, err := c.rekeyOnce(ctx, nil, &Challenge{}, map[string]any{"bad": func() {}}); err == nil {
		t.Fatal("unsupported identity accepted")
	}
	randomBytes = func([]byte) (int, error) { return 0, sentinel }
	if _, err := c.rekeyOnce(ctx, nil, &Challenge{}, nil); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	randomBytes = oldRandom
	if _, err := c.rekeyOnce(ctx, nil, &Challenge{}, nil); err == nil {
		t.Fatal("invalid box key accepted")
	}
	_, pub, _ := cc.NewX25519()
	c.HTTP = &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) { return nil, sentinel })}
	if _, err := c.rekeyOnce(ctx, pub, &Challenge{}, nil); err == nil {
		t.Fatal("offline rekey accepted")
	}
	c.HTTP = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(502) }))
	if _, err := c.rekeyOnce(ctx, pub, &Challenge{}, nil); err == nil {
		t.Fatal("HTTP error rekey accepted")
	}
	// A panel signature alone is insufficient: this must be the current request.
	b := []byte(`{`)
	if _, err := c.acceptRekey(coverageAPIPanelHeader(f.panel, "pre", b), b, nil, nil); !errors.Is(err, ErrTransport) {
		t.Fatal(err)
	}
	if needsRekey(errors.New("other")) {
		t.Fatal("transport error requires identity replacement")
	}
	// A signed correct approval with an unopenable token is a local token error.
	c.HTTP = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := json.Marshal(map[string]any{"typ": "xcvm-rekey", "node": st.NodeUUID, "req_nonce": r.Header.Get(cc.HNonce), "epoch": 2, "token_sealed": "AA=="})
		w.Header().Set(cc.HPanelSig, coverageAPIPanelHeader(f.panel, "pre", b).Get(cc.HPanelSig))
		w.Write(b)
	}))
	if _, err := c.rekeyOnce(ctx, pub, &Challenge{}, nil); err == nil || !strings.Contains(err.Error(), "HTTP 200") {
		t.Fatal(err)
	}
}

func TestCoverageAPIPolicyRecoveryFailures(t *testing.T) {
	f, st := newFake(t)
	c := NewClient(st, "test")
	a := &Agent{Client: c, Logf: t.Logf}
	ctx := context.Background()
	if _, err := a.Client.State.adoptPolicy(&Policy{MainURLs: []string{"http://main/"}}, false); err != nil {
		t.Fatal(err)
	}
	if ok, err := st.adoptPolicy(&Policy{MainURLs: []string{"http://main/"}}, false); !ok || err != nil {
		t.Fatal("unchanged policy not adopted", ok, err)
	}
	if (strconv.IntSize == 64 && heartbeatOf(int(^uint(0)>>1)) != 1) || heartbeatOf(1) != 1 {
		t.Fatal("minimum heartbeat changed")
	}
	st.MainURLs = nil
	st.HTTPURLs = nil
	if a.PolicyOverHTTP(ctx) == nil {
		t.Fatal("recovery without HTTP accepted")
	}
	st.MainURLs = []string{"http://main/"}
	c.HTTP = &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) { return nil, errors.New("offline") })}
	if a.PolicyOverHTTP(ctx) == nil {
		t.Fatal("offline recovery accepted")
	}
	logs := 0
	a.Logf = func(string, ...any) { logs++ }
	iterations := 0
	a.runPolicyRecovery(ctx, func(context.Context, time.Duration) bool {
		iterations++
		if iterations == 1 {
			return true
		}
		if iterations == 2 {
			a.httpsFailing.Store(true)
			return true
		}
		return false
	})
	if logs != 1 {
		t.Fatal("policy recovery failure not logged", logs)
	}
	for _, mode := range []string{"no-policy", "save-error", "old-policy"} {
		t.Run(mode, func(t *testing.T) {
			st.PolicyVer = 2
			st.path = filepath.Join(t.TempDir(), "state")
			if mode == "save-error" {
				st.path = coverageAPIBlockedPath(t)
			}
			c.HTTP = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				doc := map[string]any{"typ": "xcvm-challenge", "cn": st.NodeUUID, "challenge": base64.StdEncoding.EncodeToString(make([]byte, 32))}
				if mode != "no-policy" {
					v := 3
					if mode == "old-policy" {
						v = 1
					}
					doc["policy"] = &Policy{PolicyVer: v, MainURLs: []string{"http://main/"}}
				}
				b, _ := json.Marshal(doc)
				w.Header().Set(cc.HPanelSig, coverageAPIPanelHeader(f.panel, "hlt", b).Get(cc.HPanelSig))
				w.Write(b)
			}))
			err := a.PolicyOverHTTP(ctx)
			if mode == "old-policy" {
				if err != nil || st.PolicyVer != 2 {
					t.Fatal("old policy adopted", err)
				}
			} else if err == nil {
				t.Fatal("invalid recovery accepted")
			}
		})
	}
}
