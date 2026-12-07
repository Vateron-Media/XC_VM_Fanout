package clusteragent

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"slices"
	"testing"
)

func errorsAPIHeldRoot(t *testing.T, m *artefactMain, seq uint64) HeldCmd {
	t.Helper()
	w := m.command(seq, "node.root", map[string]any{"action": "reload_nginx"}, nil)
	var cmd Command
	if err := json.Unmarshal([]byte(w.Doc), &cmd); err != nil {
		t.Fatal(err)
	}
	return HeldCmd{CmdID: cmd.CmdID, Seq: cmd.Seq, Type: cmd.Type, Exp: cmd.Exp, Doc: w.Doc, Sig: w.Sig}
}

func TestErrorsAPIHeldOutcomeWaitsForDurableCheckpoint(t *testing.T) {
	m, a, ex, _ := newArtefactAgent(t)
	a.Client.HTTP = ioHTTP(m.fakeMain)
	st := a.Client.State
	goodPath, blocked := st.path, coverageAPIBlockedPath(t)
	for _, seq := range []uint64{1, 2} {
		if err := st.hold(errorsAPIHeldRoot(t, m, seq)); err != nil {
			t.Fatal(err)
		}
	}
	a.run = func(ctx context.Context, cmd *Command, wire WireCommand) (bool, []byte) {
		ok, result := ex.run(ctx, cmd, wire)
		if cmd.Seq == 1 {
			st.path = blocked
		}
		return ok, result
	}
	ctx := context.Background()
	if wait := a.artefactPass(ctx); wait != ArtefactPause {
		t.Fatalf("wait %v", wait)
	}
	if !slices.Equal(ex.order(), []uint64{1}) || len(m.acked()) != 0 {
		t.Fatalf("executions %v ACKs %+v", ex.order(), m.acked())
	}
	held := st.held()
	if len(held) != 2 || !held[0].Handed || string(held[0].Result) != `{"ran":"node.root"}` {
		t.Fatalf("outcome not retained: %+v", held)
	}
	a.artefactPass(ctx)
	if !slices.Equal(ex.order(), []uint64{1}) || len(m.acked()) != 0 {
		t.Fatal("failed checkpoint advanced execution or ACK")
	}
	st.path = goodPath
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		back, err := loadRaw(goodPath)
		if err != nil {
			t.Errorf("checkpoint before ACK: %v", err)
		}
		found := false
		for _, h := range back.HeldCmds {
			if h.Handed {
				found = true
			}
		}
		if !found {
			t.Error("ACK preceded durable outcome")
		}
		m.answer(w, r, reqCtx, nonce)
	}
	a.artefactPass(ctx)
	if !slices.Equal(ex.order(), []uint64{1, 2}) || len(m.acked()) != 2 || len(st.held()) != 0 {
		t.Fatalf("executions %v ACKs %+v pending %+v", ex.order(), m.acked(), st.held())
	}
	back, err := loadRaw(goodPath)
	if err != nil || len(back.HeldCmds) != 0 {
		t.Fatalf("final checkpoint %+v: %v", back, err)
	}
}

func TestErrorsAPIHeldDropFailureKeepsPendingRecord(t *testing.T) {
	m, a, ex, _ := newArtefactAgent(t)
	a.Client.HTTP = ioHTTP(m.fakeMain)
	st := a.Client.State
	goodPath, blocked := st.path, coverageAPIBlockedPath(t)
	h := errorsAPIHeldRoot(t, m, 1)
	h.Handed, h.OK, h.Result = true, true, []byte("already ran")
	if err := st.hold(h); err != nil {
		t.Fatal(err)
	}
	m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, reqCtx, nonce []byte) {
		m.answer(w, r, reqCtx, nonce)
		st.path = blocked
	}
	if a.ackHeld(context.Background(), h) {
		t.Fatal("failed removal reported gone")
	}
	if got := st.held(); len(got) != 1 || !got[0].Handed || string(got[0].Result) != "already ran" {
		t.Fatalf("pending result lost: %+v", got)
	}
	back, err := loadRaw(goodPath)
	if err != nil || len(back.HeldCmds) != 1 || !back.HeldCmds[0].Handed {
		t.Fatalf("durable result lost: %+v %v", back, err)
	}
	if len(m.acked()) != 1 {
		t.Fatalf("ACKs %+v", m.acked())
	}
	st.path = goodPath
	m.fakeMain.answer = m.answer
	a.artefactPass(context.Background())
	if len(m.acked()) != 2 || len(st.held()) != 0 || len(ex.order()) != 0 {
		t.Fatalf("ACK retry ran command or lost pending state: %+v %v", m.acked(), ex.order())
	}
}

func TestErrorsAPIHeldInitialSaveAndRedeliveryRetry(t *testing.T) {
	m, a, ex, _ := newArtefactAgent(t)
	a.Client.HTTP = ioHTTP(m.fakeMain)
	st := a.Client.State
	goodPath := filepath.Join(t.TempDir(), "state.json")
	st.path = coverageAPIBlockedPath(t)
	h := errorsAPIHeldRoot(t, m, 1)
	if err := st.hold(h); err == nil {
		t.Fatal("initial checkpoint succeeded")
	}
	st.HeldCmds[0].Chunk = 123
	if err := st.hold(h); err == nil {
		t.Fatal("redelivery concealed checkpoint failure")
	}
	if len(st.held()) != 1 || st.CmdSeq != h.Seq {
		t.Fatal("command or high water lost")
	}
	if wait := a.artefactPass(context.Background()); wait != ArtefactPause || len(ex.order()) != 0 || len(m.acked()) != 0 {
		t.Fatal("unpersisted hold was processed")
	}
	st.path = goodPath
	if err := st.hold(h); err != nil {
		t.Fatal(err)
	}
	back, err := loadRaw(goodPath)
	if err != nil || len(back.HeldCmds) != 1 || back.HeldCmds[0].Chunk != 123 {
		t.Fatalf("redelivery replaced progress or did not save: %+v %v", back, err)
	}
	a.artefactPass(context.Background())
	if !slices.Equal(ex.order(), []uint64{1}) || len(m.acked()) != 1 {
		t.Fatalf("executions %v ACKs %+v", ex.order(), m.acked())
	}
}
