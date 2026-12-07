package clusteragent

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base32"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func coverageAPICode(c *Code) string {
	b := []byte{1}
	b = binary.BigEndian.AppendUint32(b, c.ServerID)
	b = append(b, byte(len(c.MainURL)))
	b = append(b, c.MainURL...)
	b = append(b, c.PanelFP...)
	b = append(b, c.Secret...)
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b)
}

func coverageAPIPanelHeader(panel ed25519.PrivateKey, tag string, body []byte) http.Header {
	h := http.Header{}
	h.Set(cc.HPanelSig, base64.RawURLEncoding.EncodeToString(ed25519.Sign(panel, cc.PanelSigInput(tag, body))))
	return h
}

func TestCoverageAPIEnrolCodeProtocol(t *testing.T) {
	for _, mode := range []string{"approved", "rejected", "malformed", "expired", "canceled", "denied", "initial-denied", "transport", "uuid-error", "keygen-error", "read-state-error", "reuse", "box-public-error", "eph-public-error", "payload-json-error", "status-json-error"} {
		t.Run(mode, func(t *testing.T) {
			_, panel, _ := ed25519.GenerateKey(nil)
			boxSK, boxPub, _ := cc.NewX25519()
			code := &Code{ServerID: 3, PanelFP: cc.SHA256(panel.Public().(ed25519.PublicKey))[:16], Secret: bytes.Repeat([]byte{7}, 16)}
			reqKey, resKey := code.Keys()
			var uuid string
			var ephPub []byte
			calls := 0
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sign := func(tag string, b []byte) {
					w.Header().Set(cc.HPanelSig, coverageAPIPanelHeader(panel, tag, b).Get(cc.HPanelSig))
				}
				if strings.HasSuffix(r.URL.Path, "health") {
					b, _ := json.Marshal(map[string]any{"main_time_ms": time.Now().UnixMilli(), "panel_sign_pub": base64.StdEncoding.EncodeToString(panel.Public().(ed25519.PublicKey)), "panel_box_pub": base64.StdEncoding.EncodeToString(boxPub)})
					sign("hlt", b)
					w.Write(b)
					return
				}
				nonce, _ := hex.DecodeString(r.Header.Get(cc.HNonce))
				ts, _ := strconv.ParseUint(r.Header.Get(cc.HTs), 10, 64)
				requestCtx, err := cc.RequestContext(cc.Request{Proto: 1, Agent: r.Header.Get(cc.HAgent), Method: r.Method, Path: r.URL.Path, ContentType: r.Header.Get("Content-Type"), Node: code.node(), Epoch: 0, TsMs: ts, Nonce: nonce})
				if err != nil {
					t.Error(err)
					return
				}
				body, _ := io.ReadAll(r.Body)
				mac, _ := hex.DecodeString(r.Header.Get(cc.HSig))
				if !cc.VerifyMAC(reqKey, requestCtx, body, mac) {
					t.Error("invalid enrol request MAC")
					return
				}
				initial := strings.HasSuffix(r.URL.Path, "enrol_code")
				if mode == "initial-denied" || mode == "denied" && !initial {
					b, _ := json.Marshal(map[string]any{"reason": "NODE_REVOKED", "node": code.node(), "req_nonce": hex.EncodeToString(nonce)})
					sign("den", b)
					w.WriteHeader(403)
					w.Write(b)
					return
				}
				var reply []byte
				if initial {
					plain, e := cc.Open(boxSK, "enrol_code", string(requestCtx), body)
					if e != nil {
						t.Error(e)
						return
					}
					var d map[string]string
					if e = json.Unmarshal(plain, &d); e != nil {
						t.Error(e)
						return
					}
					uuid = d["node_uuid"]
					ephPub, _ = base64.StdEncoding.DecodeString(d["eph_pub"])
					pub, _ := base64.StdEncoding.DecodeString(d["sign_pub"])
					sig, _ := hex.DecodeString(r.Header.Get(cc.HNodeSig))
					if !cc.VerifyNode(pub, "request", append(append([]byte{}, requestCtx...), cc.SHA256(body)...), sig) {
						t.Error("invalid node proof")
					}
					reply = []byte(`{}`)
				} else {
					calls++
					switch mode {
					case "rejected":
						reply = []byte(`{"state":"rejected"}`)
					case "malformed":
						reply = []byte(`{`)
					case "expired", "canceled":
						reply = []byte(`{"state":"pending"}`)
					case "transport":
						if calls == 1 {
							w.WriteHeader(502)
							return
						}
						fallthrough
					case "approved", "reuse":
						now := time.Now().Unix()
						doc, _ := json.Marshal(map[string]any{"v": 1, "typ": "xcvm-token", "node_uuid": uuid, "server_id": 3, "gen": 1, "epoch": 1, "iat": now, "nbf": now - 1, "exp": now + 3600, "token": hex.EncodeToString(bytes.Repeat([]byte{4}, 32))})
						token := binary.BigEndian.AppendUint32(nil, uint32(len(doc)))
						token = append(token, doc...)
						token = append(token, ed25519.Sign(panel, cc.PanelSigInput("tok", doc))...)
						sealed, e := cc.Seal(ephPub, "token", uuid, token)
						if e != nil {
							t.Error(e)
							return
						}
						reply, _ = json.Marshal(map[string]any{"typ": "xcvm-enrol-approved", "node_uuid": uuid, "server_id": 3, "epoch": 1, "token_sealed": base64.StdEncoding.EncodeToString(sealed)})
						sign("pre", reply)
					}
				}
				responseNonce := bytes.Repeat([]byte{8}, 16)
				stamp := uint64(time.Now().UnixMilli())
				rc, _ := cc.ResponseContext(requestCtx, 200, "application/json", stamp, responseNonce)
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(cc.HTs, strconv.FormatUint(stamp, 10))
				w.Header().Set(cc.HNonce, hex.EncodeToString(responseNonce))
				w.Header().Set(cc.HSig, hex.EncodeToString(cc.MAC(resKey, rc, reply)))
				w.Write(reply)
			}))
			defer srv.Close()
			code.MainURL = srv.URL
			oldPoll, oldWait := EnrolPoll, EnrolWait
			EnrolPoll = 0
			EnrolWait = time.Minute
			if mode == "expired" {
				EnrolWait = -time.Second
			}
			defer func() { EnrolPoll, EnrolWait = oldPoll, oldWait }()
			path := filepath.Join(t.TempDir(), "state.json")
			sas := ""
			if mode == "keygen-error" {
				path = coverageAPIBlockedPath(t)
			}
			oldRandom, oldLoad, oldPublic, oldJSON := enrolRandom, enrolLoadRaw, x25519Public, apiMarshal
			defer func() { enrolRandom, enrolLoadRaw, x25519Public, apiMarshal = oldRandom, oldLoad, oldPublic, oldJSON }()
			if mode == "payload-json-error" || mode == "status-json-error" {
				calls := 0
				apiMarshal = func(v any) ([]byte, error) {
					calls++
					if mode == "payload-json-error" || calls == 2 {
						return nil, os.ErrInvalid
					}
					return oldJSON(v)
				}
			}
			if mode == "uuid-error" {
				enrolRandom = func([]byte) (int, error) { return 0, errors.New("entropy unavailable") }
			}
			if mode == "read-state-error" {
				loads := 0
				enrolLoadRaw = func(p string) (*State, error) {
					loads++
					if loads == 3 {
						return nil, errors.New("state read unavailable")
					}
					return oldLoad(p)
				}
			}
			if mode == "box-public-error" || mode == "eph-public-error" {
				loads := 0
				pubs := 0
				enrolLoadRaw = func(p string) (*State, error) {
					st, e := oldLoad(p)
					loads++
					if loads == 3 {
						x25519Public = func(sk []byte) ([]byte, error) {
							pubs++
							if mode == "box-public-error" || pubs == 2 {
								return nil, errors.New("crypto policy denied")
							}
							return oldPublic(sk)
						}
					}
					return st, e
				}
			}
			const reusedUUID = "11111111-1111-4111-a111-111111111111"
			if mode == "reuse" {
				if _, err := Keygen(path, reusedUUID); err != nil {
					t.Fatal(err)
				}
			}
			callback := func(s string) {
				sas = s
				if mode == "canceled" {
					cancel()
				}
			}
			err := EnrolByCode(ctx, path, coverageAPICode(code), "test", false, callback)
			switch mode {
			case "approved", "transport", "reuse":
				if err != nil {
					t.Fatal(err)
				}
				st, e := LoadState(path)
				if e != nil || len(st.Epochs) != 1 || st.ServerID != 3 || st.PendingEphSk != nil || sas == "" {
					t.Fatalf("installed=%+v %v sas=%q", st, e, sas)
				}
				if mode == "reuse" && st.NodeUUID != reusedUUID {
					t.Fatal("unfinished identity changed")
				}
			case "rejected":
				if !errors.Is(err, ErrEnrolRejected) {
					t.Fatal(err)
				}
			case "malformed":
				if !errors.Is(err, ErrTransport) {
					t.Fatal(err)
				}
			case "canceled":
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			default:
				if err == nil {
					t.Fatal("expected refusal")
				}
			}
		})
	}
}

func TestCoverageAPIEnrolValidation(t *testing.T) {
	ctx := context.Background()
	if EnrolByCode(ctx, filepath.Join(t.TempDir(), "state"), "invalid", "test", false, nil) == nil {
		t.Fatal("invalid code accepted")
	}
	for _, c := range []*Code{{ServerID: 0, MainURL: "http://main", PanelFP: make([]byte, 16), Secret: make([]byte, 16)}, {ServerID: 1, MainURL: "ftp://main", PanelFP: make([]byte, 16), Secret: make([]byte, 16)}} {
		if _, err := ParseCode(coverageAPICode(c)); err == nil {
			t.Fatal("invalid code fields accepted")
		}
	}
	c := &Code{ServerID: 3, MainURL: "http://127.0.0.1:1", PanelFP: make([]byte, 16), Secret: make([]byte, 16)}
	if err := EnrolByCode(ctx, filepath.Join(t.TempDir(), "state"), coverageAPICode(c), "test", false, nil); err == nil {
		t.Fatal("unreachable MAIN enrolled")
	}
	_, panel, _ := ed25519.GenerateKey(nil)
	pub := panel.Public().(ed25519.PublicKey)
	for _, mode := range []string{"json", "fingerprint", "signature", "box", "bad-sign-base64", "bad-box-base64"} {
		t.Run(mode, func(t *testing.T) {
			c := &Code{ServerID: 3, PanelFP: cc.SHA256(pub)[:16]}
			doc := map[string]any{"panel_sign_pub": base64.StdEncoding.EncodeToString(pub), "panel_box_pub": base64.StdEncoding.EncodeToString(make([]byte, 32))}
			if mode == "bad-sign-base64" {
				doc["panel_sign_pub"] = "%"
			}
			if mode == "bad-box-base64" {
				doc["panel_box_pub"] = "%"
			}
			if mode == "fingerprint" {
				c.PanelFP = nil
			}
			if mode == "box" {
				doc["panel_box_pub"] = ""
			}
			b, _ := json.Marshal(doc)
			if mode == "json" {
				b = []byte(`{`)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if mode != "signature" {
					w.Header().Set(cc.HPanelSig, coverageAPIPanelHeader(panel, "hlt", b).Get(cc.HPanelSig))
				}
				w.Write(b)
			}))
			defer srv.Close()
			cl := &codeClient{http: srv.Client(), base: srv.URL + "/", code: c}
			if _, err := cl.pin(ctx); err == nil {
				t.Fatal("untrusted health accepted")
			}
		})
	}
	cl := &codeClient{code: c, http: http.DefaultClient, base: "http://127.0.0.1:1/"}
	sentinel := errors.New("body failed")
	if _, _, err := cl.callOnce(ctx, "op", "json", func([]byte) ([]byte, error) { return nil, sentinel }, nil); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	if _, _, err := cl.callOnce(ctx, "op", "json", func([]byte) ([]byte, error) { return nil, nil }, nil); err == nil {
		t.Fatal("unreachable code call succeeded")
	}
}

func TestCoverageAPIEnrolInstallRejects(t *testing.T) {
	f, st := newFake(t)
	cl := &codeClient{panelPub: st.PanelSignPub, code: &Code{ServerID: 3}, base: "http://main/"}
	if err := cl.install(st, []byte(`{}`), http.Header{}, nil); err == nil {
		t.Fatal("unsigned approval accepted")
	}
	for _, doc := range []map[string]any{{"node_uuid": "foreign"}, {"node_uuid": st.NodeUUID, "server_id": 3, "epoch": 1, "token_sealed": "%"}, {"node_uuid": st.NodeUUID, "server_id": 3, "epoch": 1, "token_sealed": "AAAA"}} {
		b, _ := json.Marshal(doc)
		h := coverageAPIPanelHeader(f.panel, "pre", b)
		if err := cl.install(st, b, h, nil); err == nil {
			t.Fatal("invalid approval accepted")
		}
	}
	cl.http = http.DefaultClient
	if _, _, err := cl.callOnce(context.Background(), "op?bad", "json", func([]byte) ([]byte, error) { t.Fatal("invalid request reached body"); return nil, nil }, nil); err == nil {
		t.Fatal("invalid request path accepted")
	}
	old := enrolRandom
	sentinel := errors.New("entropy unavailable")
	enrolRandom = func([]byte) (int, error) { return 0, sentinel }
	defer func() { enrolRandom = old }()
	if _, err := newUUID(); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
}

func TestCoverageAPICodeRejectsUnsignedReply(t *testing.T) {
	c := &codeClient{code: &Code{ServerID: 3}, base: "http://main/", http: ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{}`)) }))}
	if _, _, err := c.callOnce(context.Background(), "enrol_code", "json", func([]byte) ([]byte, error) { return nil, nil }, nil); !errors.Is(err, ErrTransport) {
		t.Fatal("unsigned enrol reply accepted", err)
	}
}
