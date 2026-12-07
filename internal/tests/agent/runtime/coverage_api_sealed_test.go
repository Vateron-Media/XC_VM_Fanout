package clusteragent

import (
	"context"
	"encoding/base64"
	"net/http"
	"strings"
	"testing"
	"time"

	cc "github.com/Vateron-Media/XC_VM_Fanout/internal/agent/crypto"
)

func TestCoverageAPISealedCommandFailures(t *testing.T) {
	m, a, _ := newLicenceAgent(t)
	ctx := context.Background()
	st := a.Client.State
	a.takeSealed(ctx, nil)
	a.ackSealed(ctx)
	pub, _ := cc.X25519Public(st.NodeBoxSk)
	sealed, _ := cc.Seal(pub, SealCommands, st.NodeUUID, []byte(`{`))
	if _, err := a.Client.openSealedCommands(base64.StdEncoding.EncodeToString(sealed)); err == nil {
		t.Fatal("malformed sealed command list accepted")
	}
	st.SealedCmds = []SealedCmd{{CmdID: "expired", Exp: 1}, {CmdID: "acked", Exp: time.Now().Unix() + 100, Acked: true}}
	if err := st.keepSealed(time.Now().Unix(), nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(st.SealedCmds) != 1 {
		t.Fatal("expired sealed command retained")
	}
	ran := 0
	a.run = func(context.Context, *Command, WireCommand) (bool, []byte) {
		ran++
		return true, []byte(strings.Repeat("x", MaxResult+1))
	}
	a.takeSealed(ctx, &Denial{Reason: "LICENCE_INVALID", CommandsSealed: "%"})
	st.path = coverageAPIBlockedPath(t)
	a.takeSealed(ctx, &Denial{Reason: "LICENCE_INVALID", CommandsSealed: m.sealed})
	kept, ok := st.kept(strings.Repeat("k", 32))
	if !ok || len(kept.Result) != MaxResult || ran != 1 {
		t.Fatal("sealed command result not bounded", len(kept.Result), ran)
	}
	a.takeSealed(ctx, &Denial{Reason: "LICENCE_INVALID", CommandsSealed: m.sealed})
	if ran != 1 {
		t.Fatal("sealed command executed twice")
	}
	a.ackSealed(ctx)
	if kept, _ := st.kept(strings.Repeat("k", 32)); kept.Acked {
		t.Fatal("refused ack recorded")
	}
	m.mu.Lock()
	m.licensed = true
	m.mu.Unlock()
	a.ackSealed(ctx)
	if kept, _ := st.kept(strings.Repeat("k", 32)); !kept.Acked {
		t.Fatal("successful ack not kept in memory")
	}
}

func TestCoverageAPIAdmissionUnknownReason(t *testing.T) {
	m, a, _, _ := newAdmitAgent(t)
	m.reply = func(w http.ResponseWriter, reqCtx, nonce []byte) {
		m.box(w, reqCtx, map[string]any{"admit": false, "reason": "bad reason!"})
	}
	reason := a.admit(context.Background(), time.Now(), "viewer", viewer(7, "1.2.3.4", "ua"), `{"line_id":7,"max_connections":1}`)
	if reason != "REFUSED" {
		t.Fatal("invalid refusal exposed", reason)
	}
}

func TestCoverageAPIRtmpRecordWriteFailure(t *testing.T) {
	rig := newRtmpHandlerRig(t)
	rig.okAuth()
	rig.a.Registry.emit = func([]map[string]any) error { return context.Canceled }
	res := rig.do("addr=203.0.113.9&clientid=7&call=play&name=100&tcurl=rtmp://h/live&app=live&username=u&password=p", nil)
	if res.Code != 404 || rig.a.Registry.Get(rtmpUUID(3, "7")) != nil {
		t.Fatal("unpersisted RTMP viewer admitted", res.Code)
	}
}
