package clusteragent

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestCoverageAPIValues(t *testing.T) {
	for _, c := range []struct {
		a, b string
		want bool
	}{{"garbage", "1.2.3.4", false}, {"1.2.3.4", "2001:db8::1", false}, {"2001:db8:1::1", "2001:db8:1::2", true}, {"2001:db8:1::1", "2001:db9::1", false}} {
		if got := ipMatches(true, c.a, c.b); got != c.want {
			t.Fatalf("ipMatches(%q,%q)=%v", c.a, c.b, got)
		}
	}
	keys, legacy, subnet, ok := parseViewerKeys([]byte(`{"ip_subnet_match":true,"keys":{"accept_legacy_cbc":true,"viewer":[{"hex":"zz"},{"hex":"0102","until":42}],"shared":[{"hex":"03"}],"context":[{"hex":"04"}]}}`))
	if !ok || !legacy || !subnet || len(keys.Viewer) != 1 || keys.Viewer[0].Until != 42 || !bytes.Equal(keys.Viewer[0].Value, []byte{1, 2}) {
		t.Fatalf("keys=%+v %v %v %v", keys, legacy, subnet, ok)
	}
	if _, _, _, ok := parseViewerKeys([]byte(`{`)); ok {
		t.Fatal("malformed policy accepted")
	}
	for _, c := range []struct {
		raw  string
		want int64
	}{{"", 0}, {`" 42 "`, 42}, {`"wrong"`, 0}, {`1.5`, 0}, {`true`, 0}} {
		if n := jsonInt64(json.RawMessage(c.raw)); n != c.want {
			t.Fatalf("jsonInt64(%s)=%d", c.raw, n)
		}
	}
	if jsonString(nil) != "" || jsonString(json.RawMessage(`42`)) != "42" {
		t.Fatal("JSON scalar conversion")
	}
	if urlDecode("%ZZ") != "%ZZ" {
		t.Fatal("malformed URL escape lost")
	}
	c := &Client{State: NewState(filepath.Join(t.TempDir(), "state"))}
	c.answered("https://fallback")
	if !c.HTTPSAnswered() {
		t.Fatal("HTTPS answer unrecorded")
	}
	if !c.fellBack.Load() {
		t.Fatal("fallback answer unrecorded")
	}
}

func TestCoverageAPIAuditAndGateway(t *testing.T) {
	if (&Agent{}).readAudit() != nil {
		t.Fatal("audit without state")
	}
	st := NewState(filepath.Join(t.TempDir(), "state"))
	a := &Agent{Client: NewClient(st, "test")}
	if a.readAudit() != nil {
		t.Fatal("missing audit")
	}
	if err := os.Mkdir(filepath.Join(filepath.Dir(st.path), "audit.json"), 0700); err != nil {
		t.Fatal(err)
	}
	if a.readAudit() != nil {
		t.Fatal("audit directory accepted")
	}
	dir := t.TempDir()
	a.ReplicaDir = dir
	a.GatewayPolicyFile = filepath.Join(dir, "output")
	if err := os.Mkdir(filepath.Join(dir, "policy.json"), 0700); err != nil {
		t.Fatal(err)
	}
	if a.writeGatewayPolicy(123) == nil {
		t.Fatal("read directory accepted")
	}
	if err := os.Remove(filepath.Join(dir, "policy.json")); err != nil {
		t.Fatal(err)
	}
	for _, doc := range []string{`{`, `{"data":null}`} {
		if err := os.WriteFile(filepath.Join(dir, "policy.json"), []byte(doc), 0600); err != nil {
			t.Fatal(err)
		}
		if a.writeGatewayPolicy(123) == nil {
			t.Fatal("invalid policy accepted")
		}
	}
}
