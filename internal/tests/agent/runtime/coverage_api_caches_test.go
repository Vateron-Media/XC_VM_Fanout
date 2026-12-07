package clusteragent

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func TestCoverageAPICacheBounds(t *testing.T) {
	c := &admitCache{exp: map[string]int64{}}
	for i := 0; i < admitCacheMax; i++ {
		c.exp[fmt.Sprint(i)] = 100
	}
	c.put("overflow", 100, 1)
	if c.get("overflow", 1) {
		t.Fatal("cache exceeded cap")
	}
	c.exp["0"] = 0
	c.put("new", 100, 1)
	if !c.get("new", 1) || len(c.exp) != admitCacheMax {
		t.Fatal("expired capacity not reused")
	}
	now := time.Now()
	yes := &rtmpLastYes{m: map[string]rtmpYesEntry{}, now: func() time.Time { return now }}
	for i := 0; i < rtmpLastYesMax; i++ {
		yes.m[fmt.Sprint(i)] = rtmpYesEntry{at: now.Add(-rtmpLastYesTTL - time.Second)}
	}
	yes.keep("fresh", rtmpAuthReply{})
	if len(yes.m) != 1 || yes.answer("fresh", 0) == nil {
		t.Fatal("expired RTMP cache not pruned")
	}
	_, st := newFake(t)
	st.path = coverageAPIBlockedPath(t)
	a := &Agent{Client: NewClient(st, "test"), Logf: t.Logf}
	a.setOfflineAdmission(OfflineDeny)
	if a.OfflineAdmission() != OfflineDeny {
		t.Fatal("offline policy lost")
	}
	a.setOfflineAdmission(OfflineDeny)
	if a.offlineAdmit("id", nil, &admissionReq{max: 1}) != "OFFLINE" {
		t.Fatal("offline deny bypassed")
	}
	st.OfflineAdmission = OfflineLocal
	if a.offlineAdmit("id", nil, &admissionReq{max: 1}) != "" {
		t.Fatal("registry-free local admission refused")
	}
	if _, ok := rtmpCreds(url.Values{"token": {"one", "two"}}); ok {
		t.Fatal("duplicate credential accepted")
	}
	if c, ok := rtmpCreds(url.Values{"token": {"one"}}); !ok || c["token"] != "one" {
		t.Fatal("single token lost")
	}
	if (&Agent{}).secret("key") != "" {
		t.Fatal("secret without replica")
	}
	a.ReplicaDir = t.TempDir()
	os.WriteFile(filepath.Join(a.ReplicaDir, "secrets.json"), []byte(`{`), 0600)
	if a.secret("key") != "" {
		t.Fatal("malformed secrets accepted")
	}
}

func TestCoverageAPITicketValidation(t *testing.T) {
	if (&Agent{}).ticketsAsk() != nil {
		t.Fatal("ticket request without replica")
	}
	if (&Agent{}).tickets() != nil {
		t.Fatal("ticket store without replica")
	}
	s := &ticketStore{path: filepath.Join(t.TempDir(), "missing")}
	s.load()
	s.refollow()
	s.checkedAt = time.Now()
	s.refollow()
	s.path = coverageAPIBlockedPath(t)
	if err := s.save(); err == nil {
		t.Fatal("unwritable ticket parent accepted")
	}
	if ticketExp("invalid") != 0 {
		t.Fatal("invalid ticket expiry")
	}
	if ticketExp(cc.JoinSigned([]byte(`{`), make([]byte, 64))) != 0 {
		t.Fatal("invalid ticket JSON expiry")
	}
	var nilStore *ticketStore
	if nilStore.relay(1) != "" || nilStore.file("ref") != "" || nilStore.setStreams(nil) != nil {
		t.Fatal("nil store not empty")
	}
	fx := newRelayFixture(t)
	if _, ok := fx.a.parseTickets(77, json.RawMessage(`{`)); ok {
		t.Fatal("malformed ticket slot accepted")
	}
	wire := fx.ticket("fil", "file-ticket", map[string]any{"fetcher_sid": 3, "fetcher_gen": 1, "ref": "ref"})
	raw, _ := json.Marshal(map[string]any{"files": map[string]string{"ref": wire}})
	parsed, ok := fx.a.parseTickets(77, raw)
	if !ok || parsed.Files["ref"] != wire {
		t.Fatal("file ticket lost")
	}
	fx.a.selfGen.Store(2)
	if _, ok := fx.a.verifiedTicket("fil", wire); ok {
		t.Fatal("MAIN generation fence bypassed")
	}
	if more, err := (&Agent{}).ticketsTake(nil); more || err != nil {
		t.Fatal(more, err)
	}
	store := fx.a.tickets()
	store.path = coverageAPIBlockedPath(t)
	if _, err := fx.a.ticketsTake(&ticketsReply{Streams: map[string]json.RawMessage{"77": raw}}); err == nil {
		t.Fatal("failed ticket save accepted")
	}
	store.path = filepath.Join(t.TempDir(), "tickets")
	fx.a.flows.Store(FlowDataplane)
	store.f.Pending = &ticketPending{Epoch: 2, From: 77}
	if ask := fx.a.ticketsAsk(); ask == nil || ask.From != 77 {
		t.Fatal("pending cursor lost")
	}
	if _, err := fx.a.ticketsTake(&ticketsReply{Epoch: 3, Streams: map[string]json.RawMessage{"invalid": nil, "0": nil, "77": json.RawMessage(`{`)}}); err != nil {
		t.Fatal(err)
	}
	if store.f.Epoch != 2 {
		t.Fatal("lowest page epoch not retained")
	}
	next := int64(88)
	if more, err := fx.a.ticketsTake(&ticketsReply{Epoch: 3, Next: &next, Withheld: true}); more || err != nil || store.f.Pending != nil {
		t.Fatal("withheld tickets paginated")
	}
}

func TestCoverageAPIRtmpGatesFailures(t *testing.T) {
	a := &Agent{}
	if _, ok := a.allowedRTMP("1.2.3.4"); ok {
		t.Fatal("allowed RTMP without replica")
	}
	a.ReplicaDir = t.TempDir()
	os.MkdirAll(streamsDir(a.ReplicaDir), 0700)
	os.WriteFile(filepath.Join(streamsDir(a.ReplicaDir), "42.json"), []byte(`{`), 0600)
	if a.streamOnDemand("42") {
		t.Fatal("malformed stream starts on demand")
	}
	os.WriteFile(filepath.Join(a.ReplicaDir, "settings.json"), []byte(`{"data":{"flood_limit":2,"flood_seconds":60,"allowed_ips_admin":"192.0.2.77"}}`), 0600)
	a.floodTick("192.0.2.1")
	a.FloodDir = t.TempDir()
	a.SpoolDir = t.TempDir()
	os.WriteFile(filepath.Join(a.FloodDir, "192.0.2.1"), []byte(`{`), 0600)
	a.floodTick("192.0.2.1")
	var row map[string]any
	b, err := os.ReadFile(filepath.Join(a.FloodDir, "192.0.2.1"))
	if err != nil || json.Unmarshal(b, &row) != nil || row["requests"] != float64(0) {
		t.Fatal("bad flood counter not reset", string(b), err)
	}
	os.WriteFile(filepath.Join(a.ReplicaDir, "servers.json"), []byte(`{"data":{"servers":[{"server_ip":"10.0.0.1","private_ip":"10.0.0.2","whitelist_ips":"[\"10.0.0.3\"]","domain_name":"10.0.0.4,host.invalid"}]}}`), 0600)
	allowed := a.allowedIPs()
	for _, ip := range []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"} {
		if !allowed[ip] {
			t.Fatal("missing allowed IP", ip)
		}
	}
	if len((&Agent{}).blockedIPs()) != 0 {
		t.Fatal("blocklist without replica")
	}
	_, st := newFake(t)
	a.Client = NewClient(st, "test")
	a.mode.Store(1)
	a.state.Store("active")
	st.Lease = &Lease{Exp: 1}
	a.Client.clock.heard(10000)
	os.WriteFile(filepath.Join(a.ReplicaDir, "settings.json"), []byte(`{"data":{"lb_lease_fence":1}}`), 0600)
	if a.lastYes("cached") != nil {
		t.Fatal("expired lease bypassed by offline cache")
	}
}
