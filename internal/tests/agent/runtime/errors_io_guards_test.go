package clusteragent

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestErrorsIOStateEncodingAndSnapshotEntropy(t *testing.T) {
	sentinel := errors.New("encoder unavailable")
	oldMarshal, oldRandom := marshalState, randomBytes
	defer func() { marshalState, randomBytes = oldMarshal, oldRandom }()
	marshalState = func(any, string, string) ([]byte, error) { return nil, sentinel }
	st := NewState("unused")
	if err := st.Save(); !errors.Is(err, sentinel) || !strings.Contains(err.Error(), "encode agent state") {
		t.Fatal(err)
	}
	randomBytes = func([]byte) (int, error) { return 0, sentinel }
	r, _, _ := newTestRegistry(t)
	a := &Agent{Registry: r}
	if err := a.SendSnapshot(context.Background()); !errors.Is(err, sentinel) || a.snapshotting.Load() {
		t.Fatal("snapshot failure did not release single flight", err)
	}
}

func TestErrorsIOCommandAndTouchEncoding(t *testing.T) {
	sentinel := errors.New("encoder unavailable")
	oldCommand, oldTouch := marshalCommandInput, marshalTouchEvent
	defer func() { marshalCommandInput, marshalTouchEvent = oldCommand, oldTouch }()
	marshalCommandInput = func(any) ([]byte, error) { return nil, sentinel }
	if ok, result := ExecViaPHP("must-not-run", "", 0)(context.Background(), nil, WireCommand{}); ok || !strings.Contains(string(result), "encode cluster command") {
		t.Fatal(ok, string(result))
	}
	marshalTouchEvent = func(any) ([]byte, error) { return nil, sentinel }
	r, _, _ := newTestRegistry(t)
	r.pending = map[string]int64{"uuid": 3}
	if served, err := (&Agent{Registry: r}).sendTouchBatch(context.Background()); served || !errors.Is(err, sentinel) || len(r.pending) != 1 {
		t.Fatal(served, err, r.pending)
	}
}

func TestErrorsIOParsingAndDigestEncoding(t *testing.T) {
	oldParse, oldDigest := parseXfileInteger, makeFileDigestDoc
	defer func() { parseXfileInteger, makeFileDigestDoc = oldParse, oldDigest }()
	sentinel := errors.New("backend unavailable")
	parseXfileInteger = func(string, int, int) (int64, error) { return 0, sentinel }
	if _, ok := parseXfileUint("123"); ok {
		t.Fatal("failed conversion accepted")
	}
	makeFileDigestDoc = func(string, int64, int64, string, int64, *int64, *int64, string) ([]byte, error) {
		return nil, sentinel
	}
	logs := ""
	a := &Agent{Client: NewClient(&State{NodeSignSeed: make([]byte, 32), ServerID: 3}, "t"), Logf: func(format string, args ...any) { logs += fmt.Sprintf(format, args...) }}
	rr := httptest.NewRecorder()
	a.serveFileDigest(rr, httptest.NewRequest("POST", "/digest", strings.NewReader(`{"tid":"id","owner_sid":3,"size":0,"sha256":"`+strings.Repeat("a", 64)+`"}`)))
	if rr.Code != 503 || rr.Header().Get("X-XCVM-File-Digest") != "" || !strings.Contains(logs, "encode file digest") {
		t.Fatal(rr.Code, rr.Body.String(), logs)
	}
}

func TestErrorsIORTMPEncodingFailsClosedAndCloseLogs(t *testing.T) {
	old := marshalRTMPAdmission
	defer func() { marshalRTMPAdmission = old }()
	sentinel := errors.New("encode failed")
	marshalRTMPAdmission = func(any) ([]byte, error) { return nil, sentinel }
	a := newRtmpRecordAgent(t)
	r, s, _ := newTestRegistry(t)
	a.Registry = r
	logs := ""
	a.Logf = func(format string, args ...any) { logs += fmt.Sprintf(format, args...) }
	reply := rtmpAuthReply{OK: true, User: rtmpUser{ID: 1, MaxConnections: 1}}
	n := &rtmpNotify{ClientID: "42", Addr: "192.0.2.1"}
	if a.openRtmpRecord(context.Background(), n, reply, 1) || len(s.events) != 0 || !strings.Contains(logs, "encode RTMP admission") {
		t.Fatal("failed admission encoding admitted viewer", logs)
	}
	uuid := rtmpUUID(a.Client.State.ServerID, "42")
	rec := map[string]any{"pid": "42", "hls_end": 0, "hls_last_read": 1, "container": "rtmp"}
	if err := r.Put(uuid, rec); err != nil {
		t.Fatal(err)
	}
	s.fail = true
	a.closeRtmpRecord("42")
	if !strings.Contains(logs, "rtmp close record "+uuid) {
		t.Fatal(logs)
	}
}
