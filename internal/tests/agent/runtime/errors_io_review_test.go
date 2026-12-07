package clusteragent

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestErrorsIOFFmpegDownloadCloseCleansPublishedTemp(t *testing.T) {
	archive := filepath.Join(t.TempDir(), "archive")
	writeFfmpegTarGz(t, archive, "#!/bin/sh\necho 'ffmpeg version 7.1-test'\n", "#!/bin/sh\nexit 0\n")
	b, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	sum := md5.Sum(b)
	digest := hex.EncodeToString(sum[:])
	sentinel := errors.New("archive response close failed")
	client := &http.Client{Transport: ioRoundTrip(func(r *http.Request) (*http.Response, error) {
		body := string(b)
		var failure error = sentinel
		if strings.Contains(r.URL.Path, "hashes") {
			body = digest + "  ffmpeg_7.1_debian_12.tar.gz\n"
			failure = nil
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: errorsIOBody{strings.NewReader(body), failure}}, nil
	})}
	dir := t.TempDir()
	if changed, err := refreshLabel(context.Background(), client, "http://fixture", "http://fixture/hashes", "v1", "7.1", "debian_12", dir, true); changed || !errors.Is(err, sentinel) {
		t.Fatal(changed, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatal("failed download leaked published temporary archive", entries, err)
	}
}

func TestErrorsIOReplicaCheckpointErrorJoinsPrimary(t *testing.T) {
	for _, mode := range []string{"section", "delta"} {
		t.Run(mode, func(t *testing.T) {
			m, a := newReplicaMain(t)
			sentinel := errors.New("checkpoint write failed")
			old := writeReplicaState
			writeReplicaState = func(string, []byte, os.FileMode) error { return sentinel }
			defer func() { writeReplicaState = old }()
			m.fakeMain.answer = func(w http.ResponseWriter, r *http.Request, ctx, nonce []byte) {
				blocklist := map[string]any{"seq": 1}
				if mode == "section" {
					blocklist["section"] = map[string]any{"etag": etagOf("fixture"), "sealed": "!"}
				} else {
					blocklist["delta"] = "!"
				}
				m.box(w, ctx, map[string]any{"blocklist": blocklist})
			}
			if _, err := a.syncReplica(context.Background()); !errors.Is(err, sentinel) || !strings.Contains(err.Error(), "blocklist") {
				t.Fatal("primary/checkpoint error hidden", err)
			}
		})
	}
}

func TestErrorsIOCompactionKeepsMalformedIdentityAndFields(t *testing.T) {
	old := decodeCompactionID
	decodeCompactionID = func([]byte, any) error { return os.ErrPermission }
	defer func() { decodeCompactionID = old }()
	if ev, ok := classify([]byte("{\"type\":\"stream.state\",\"d\":{\"stream_id\":1}}")); !ok || ev.kind != evKeep {
		t.Fatal("unreadable identity was folded", ev, ok)
	}
	decodeCompactionID = old
	ls := &laneSpool{dir: t.TempDir()}
	name := writeSpool(t, ls.dir, 1, "{\"type\":\"stream.state\",\"d\":{\"ssid\":1,\"fields\":\"malformed\"}}")
	if _, _, err := ls.stage([]string{name}); err == nil || !fileExists(filepath.Join(ls.dir, name)) {
		t.Fatal("malformed fields were discarded", err)
	}
}

func TestErrorsIOMalformedRefusedCommandNeverAcknowledged(t *testing.T) {
	logs := ""
	a := &Agent{Client: NewClient(&State{}, "t"), Logf: func(format string, args ...any) { logs += fmt.Sprintf(format, args...) }}
	if fate := a.handleCommand(context.Background(), WireCommand{Doc: "{"}, func(context.Context, *Command, WireCommand) (bool, []byte) {
		t.Fatal("malformed command executed")
		return true, nil
	}); fate != cmdStuck || !strings.Contains(logs, "decode refused command identity") {
		t.Fatal(fate, logs)
	}
}
