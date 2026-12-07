package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestShadowSaveFailuresKeepDirtyStateForRetry(t *testing.T) {
	oldMarshal, oldRename := marshalShadow, renameShadow
	defer func() { marshalShadow, renameShadow = oldMarshal, oldRename }()
	dlog.Enable(false)
	var logs bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(oldLog)
	for _, failure := range []string{"encode", "mkdir", "write", "rename"} {
		t.Run(failure, func(t *testing.T) {
			marshalShadow, renameShadow = oldMarshal, oldRename
			root := t.TempDir()
			path := filepath.Join(root, "shadow.json")
			b := NewShadowBook(path)
			b.dirty = true
			b.state.Disagree = 7
			switch failure {
			case "encode":
				marshalShadow = func(any) ([]byte, error) { return nil, os.ErrPermission }
			case "mkdir":
				os.WriteFile(filepath.Join(root, "block"), nil, 0600)
				b.path = filepath.Join(root, "block", "shadow.json")
			case "write":
				os.Mkdir(path+".tmp", 0700)
			case "rename":
				renameShadow = func(string, string) error { return os.ErrPermission }
			}
			b.saveLocked(time.Now())
			if !b.dirty || !b.savedAt.IsZero() {
				t.Fatal("failed save marked clean")
			}
			if logs.Len() == 0 {
				t.Fatal("failure hidden while debug disabled")
			}
			marshalShadow, renameShadow = oldMarshal, oldRename
			if failure == "encode" || failure == "rename" {
				b.saveLocked(time.Now())
				if b.dirty || b.savedAt.IsZero() {
					t.Fatal("retry did not save")
				}
			}
		})
	}
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, "bad"), []byte("{"), 0600)
	NewShadowBook(filepath.Join(root, "bad"))
	NewShadowBook(root)
}
func TestAgentOldestRequestFailure(t *testing.T) {
	old := newOldestRequest
	defer func() { newOldestRequest = old }()
	newOldestRequest = func(string, string, io.Reader) (*http.Request, error) { return nil, os.ErrPermission }
	if _, found, answered := (&AgentConns{}).Oldest(7); found || answered {
		t.Fatal("request failure believed")
	}
}

type entropyFailure struct{}

func (entropyFailure) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func TestSpoolEntropyAndPermissionFailures(t *testing.T) {
	oldRandom, oldChmod := spoolRandom, chmodSpool
	defer func() { spoolRandom, chmodSpool = oldRandom, oldChmod }()
	root := t.TempDir()
	spoolRandom = entropyFailure{}
	if err := spoolAppend(root, "p0", "event", nil, time.Now()); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	spoolRandom = oldRandom
	chmodSpool = func(string, os.FileMode) error { return os.ErrPermission }
	if err := spoolAppend(root, "p0", "event", nil, time.Now()); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	files, err := os.ReadDir(filepath.Join(root, "p0"))
	if err != nil || len(files) != 0 {
		t.Fatal("partial event survived", err)
	}
}
func TestLegacyMintDoesNotAcceptEncryptionFailure(t *testing.T) {
	old := EncryptLegacy
	defer func() { EncryptLegacy = old }()
	EncryptLegacy = func([]byte, []byte, []byte) string { return "" }
	p := testPolicy()
	p.Keys.Viewer = nil
	p.Keys.Shared = []Key{{Value: []byte("secret")}}
	p.RawKeys.AcceptLegacyCBC = true
	if token, err := mintOwn(p, "viewer", strings.NewReader("")); err == nil || token != "" {
		t.Fatalf("empty token accepted %q %v", token, err)
	}
}

type responseFailure struct{ short bool }

func (responseFailure) Header() http.Header { return make(http.Header) }
func (responseFailure) WriteHeader(int)     {}
func (w responseFailure) Write(b []byte) (int, error) {
	if w.short {
		return 0, nil
	}
	return 0, os.ErrPermission
}
func TestResponseErrorsDoNotPanic(t *testing.T) {
	writeResponse(responseFailure{}, "stream=7", []byte("data"))
	writeResponse(responseFailure{short: true}, "stream=7", []byte("data"))
	writeStats(responseFailure{}, map[string]int{"n": 1})
	writeStats(responseFailure{}, make(chan int))
}

func TestSequenceFailuresRemainVisibleAndUseFallback(t *testing.T) {
	oldOpen, oldFlock, oldMarshal, oldWrite := openSequence, flockSequence, marshalSequence, writeSequence
	defer func() {
		openSequence, flockSequence, marshalSequence, writeSequence = oldOpen, oldFlock, oldMarshal, oldWrite
	}()
	now := time.Unix(1700000000, 0)
	for _, failure := range []string{"lock", "unlock", "read", "decode", "encode", "truncate", "write"} {
		t.Run(failure, func(t *testing.T) {
			openSequence, flockSequence, marshalSequence, writeSequence = oldOpen, oldFlock, oldMarshal, oldWrite
			dir := t.TempDir() + "/"
			path := dir + "hlsseq_7"
			original := []byte(`{"last":170000100,"base":170000099}`)
			if err := os.WriteFile(path, original, 0600); err != nil {
				t.Fatal(err)
			}
			switch failure {
			case "lock", "unlock":
				flockSequence = func(fd, op int) error {
					if failure == "lock" && op == syscall.LOCK_EX || failure == "unlock" && op == syscall.LOCK_UN {
						return os.ErrPermission
					}
					return oldFlock(fd, op)
				}
			case "read":
				openSequence = func(string, int, os.FileMode) (*os.File, error) { return os.Open(t.TempDir()) }
			case "decode":
				os.WriteFile(path, []byte("{"), 0600)
			case "encode":
				marshalSequence = func(any) ([]byte, error) { return nil, os.ErrPermission }
			case "truncate":
				openSequence = func(p string, _ int, _ os.FileMode) (*os.File, error) { return os.Open(p) }
			case "write":
				writeSequence = func(*os.File, []byte, int64) (int, error) { return 0, os.ErrPermission }
			}
			seq := liveSequence(dir, 7, 1, 10, now)
			if seq < now.Unix()/10 {
				t.Fatal("sequence regressed")
			}
			if failure == "encode" {
				if b, err := os.ReadFile(path); err != nil || !bytes.Equal(b, original) {
					t.Fatal("encoding failure destroyed state", err)
				}
			}
		})
	}
}

func TestTokenAndRecordEncodingFailures(t *testing.T) {
	for _, value := range []string{"123-12", "2026-01-02", "2026-01:10-01", "2026-01-02:10", "2026-01-02:xx-10"} {
		if _, ok := parseTimeshiftDate(value, time.UTC); ok {
			t.Fatalf("invalid date accepted %q", value)
		}
	}
	old := marshalRecordString
	defer func() { marshalRecordString = old }()
	marshalRecordString = func(any) ([]byte, error) { return nil, os.ErrPermission }
	p := testPolicy()
	r := &Refresh{Stream: 7, UserID: 1}
	record, why := newLiveRecord(p, map[string]json.RawMessage{"activity_start": json.RawMessage("100")}, nil, map[string]json.RawMessage{"id": json.RawMessage("1")}, r, "198.51.100.1", 100, "hls", nil, "", 60)
	if record != nil || why != "encoding" {
		t.Fatalf("failed record accepted: %v %s", record, why)
	}
	p.EncryptHLS = true
	p.Paths.Streams = t.TempDir() + "/"
	if _, err := Tokenize(p, &Refresh{Stream: 7, Playlist: "#EXTM3U\n"}, "198.51.100.1", time.Now()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing IV accepted: %v", err)
	}
	if _, err := Tokenize(p, &Refresh{Stream: 7, Playlist: "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:999999999999999999999999\n"}, "198.51.100.1", time.Now()); err == nil {
		t.Fatal("overflow sequence accepted")
	}
}

func TestMarkerCookieAndCleanupFailures(t *testing.T) {
	oldTime, oldRandom := touchMarkerTime, cookieRandom
	defer func() { touchMarkerTime, cookieRandom = oldTime, oldRandom }()
	touchMarkerTime = func(string, time.Time, time.Time) error { return os.ErrPermission }
	touchMarker(filepath.Join(t.TempDir(), "marker"), 7, time.Now())
	touchMarker(t.TempDir(), 7, time.Now())
	cookieRandom = func([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
	p := testPolicy()
	p.Headers.UniqueName = "unique"
	header := make(http.Header)
	setUniqueCookie(header, p, "example.com")
	if header.Get("Set-Cookie") != "" {
		t.Fatal("predictable cookie emitted")
	}
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "held"), nil, 0600)
	if err := removeSpoolTemp(dir); err == nil {
		t.Fatal("cleanup failure ignored")
	}
}

func TestMissingKeyAndMalformedOffAirUserAreRefused(t *testing.T) {
	root := t.TempDir()
	policy := writeServePolicy(t, root, "segments", func(m map[string]any) {
		m["paths"].(map[string]any)["streams"] = root + "/"
	})
	s := NewServer(policy, http.NotFoundHandler(), nil)
	if got := serveReq(s, "/key/"+tok("198.51.100.7/12"), "198.51.100.7"); got.Code != 404 {
		t.Fatalf("missing key status=%d", got.Code)
	}
	p := livePolicy()
	p.ServeOnly = true
	v, _ := JudgeLive(p, tok(`{"video_path":"offline.ts","user_info":false}`), "198.51.100.7", "", testNow, LiveEnv{})
	if v.Action == Serve || v.Reason != "token" {
		t.Fatalf("malformed off-air user accepted: %+v", v)
	}
}

type agentBodyFailure struct{}

func (agentBodyFailure) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func TestAgentBodyReadFailureDoesNotClaimStored(t *testing.T) {
	client := &http.Client{Transport: responseTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(agentBodyFailure{}), Header: make(http.Header)}, nil
	})}
	if stored, _ := (&AgentConns{}).put(client, "viewer", nil, ""); stored {
		t.Fatal("truncated agent reply accepted")
	}
}

func TestPIDIntegerDefaultsMatchPHP(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  int64
	}{{"not a PID", 0}, {"", 0}, {"  123suffix", 123}, {"999999999999999999999999999999999999", int64(^uint64(0) >> 1)}} {
		if got := phpIntval([]byte(tc.input)); got != tc.want {
			t.Fatalf("intval(%q)=%d want %d", tc.input, got, tc.want)
		}
	}
}
