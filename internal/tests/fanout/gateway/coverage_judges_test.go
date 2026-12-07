package gateway

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestEndpointValidationAndConnectionFaults(t *testing.T) {
	type endpoint struct {
		name      string
		policy    func() *Policy
		token     func(func(map[string]any)) string
		env       func() *liveEnvState
		judge     func(*Policy, string, string, string, int64, LiveEnv) (Verdict, *Refresh)
		streamKey string
	}
	endpoints := []endpoint{
		{"live", livePolicy, liveTokenJSON, goodLiveEnv, JudgeLive, "stream_id"},
		{"vod", vodPolicy, vodToken, vodEnv, JudgeVOD, "stream_id"},
		{"timeshift", tsPolicyTS, tsToken, tsEnv, JudgeTimeshift, "stream"},
	}
	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			tests := []struct {
				name, reason string
				edit         func(map[string]any)
				policy       func(*Policy)
				state        func(*liveEnvState)
				ua, raw      string
				nilPolicy    bool
			}{
				{name: "no policy", reason: "policy", nilPolicy: true},
				{name: "PHP store", reason: "conn-store", policy: func(p *Policy) { p.ConnStore = "php" }},
				{name: "lease expired", reason: "lease", policy: func(p *Policy) { p.ServeUntil = testNow - 1 }},
				{name: "unreadable cipher", reason: "token", raw: "garbage"},
				{name: "non-object token", reason: "token", raw: tok("null")},
				{name: "stream outside range", reason: "stream-id", edit: func(m map[string]any) { m[ep.streamKey] = int64(1) << 40 }},
				{name: "non-ASCII UA", reason: "user-agent", ua: "é"},
				{name: "agent unanswered", reason: "agent", state: func(s *liveEnvState) { s.agentAnswers = false }},
				{name: "missing identity", reason: "record", state: func(s *liveEnvState) { delete(s.rec, "identity") }},
				{name: "record belongs elsewhere", reason: "new-connection", state: func(s *liveEnvState) { s.rec["server_id"] = 99 }},
				{name: "invalid connection limit", reason: "token", edit: func(m map[string]any) { m["user_info"].(map[string]any)["max_connections"] = []int{1} }},
				{name: "invalid user id", reason: "token", edit: func(m map[string]any) { m["user_info"].(map[string]any)["id"] = []int{1} }},
				{name: "malformed UUID", reason: "token", edit: func(m map[string]any) { m["uuid"] = []int{1} }},
				{name: "expired new viewer", reason: "expired", edit: func(m map[string]any) { m["activity_start"] = testNow - 61 }, policy: func(p *Policy) { p.Live.CreateExpiration = 60 }, state: func(s *liveEnvState) { s.rec = nil }},
				{name: "invalid activity start", reason: "token", edit: func(m map[string]any) { m["activity_start"] = "NaN" }, policy: func(p *Policy) { p.Live.CreateExpiration = 60 }, state: func(s *liveEnvState) { s.rec = nil }},
				{name: "invalid admission server", reason: "token", edit: func(m map[string]any) {
					m["activity_start"] = testNow
					if ep.name == "timeshift" {
						m["redirect_id"] = []int{1}
					} else {
						m["channel_info"].(map[string]any)["redirect_id"] = []int{1}
					}
				}, policy: func(p *Policy) { p.Live.Admission = true; p.Live.CreateExpiration = 60 }, state: func(s *liveEnvState) { s.rec = nil }},
			}
			if ep.name != "timeshift" {
				tests = append(tests, struct {
					name, reason string
					edit         func(map[string]any)
					policy       func(*Policy)
					state        func(*liveEnvState)
					ua, raw      string
					nilPolicy    bool
				}{name: "invalid channel map", reason: "token", edit: func(m map[string]any) { m["channel_info"] = []int{1} }})
			}
			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					p := ep.policy()
					if tc.policy != nil {
						tc.policy(p)
					}
					if tc.nilPolicy {
						p = nil
					}
					st := ep.env()
					if tc.state != nil {
						tc.state(st)
					}
					token := tc.raw
					if token == "" {
						token = ep.token(tc.edit)
					}
					ua := testUA
					if tc.ua != "" {
						ua = tc.ua
					}
					v, r := ep.judge(p, token, "198.51.100.7", ua, testNow, st.env())
					if v.Action != PHP || v.Reason != tc.reason || r != nil {
						t.Fatalf("verdict=%+v refresh=%+v; want PHP %s", v, r, tc.reason)
					}
				})
			}
		})
	}
}

func TestVODHMACAndOriginatorRecords(t *testing.T) {
	p := vodPolicy()
	p.ServeOnly = true
	p.Live.Admission = true
	st := vodEnv()
	st.rec = nil
	token := vodToken(func(m map[string]any) {
		m["hmac_id"] = 7
		m["identifier"] = "box"
		m["channel_info"].(map[string]any)["originator_id"] = 9
	})
	v, r := JudgeVOD(p, token, "198.51.100.7", testUA, testNow, st.env())
	if v.Action != Serve || r == nil || r.HMAC != "7" || r.IdentityKey != "h7_box" || string(r.Record["identity"]) != `"7_box"` || string(r.ServerID) != "9" || string(r.ProxyID) != "3" {
		t.Fatalf("HMAC originator: %+v %+v", v, r)
	}
	for _, edit := range []func(map[string]any){
		func(m map[string]any) { m["hmac_id"] = []int{1}; m["identifier"] = "box" },
		func(m map[string]any) { m["hmac_id"] = 1; m["identifier"] = []int{1} },
	} {
		if v, r := JudgeVOD(p, vodToken(edit), "198.51.100.7", testUA, testNow, st.env()); v.Reason != "token" || r != nil {
			t.Fatalf("invalid HMAC: %+v", v)
		}
	}
}

func TestVODContentTypes(t *testing.T) {
	for container, want := range map[string]string{"mkv": "video/x-matroska", "avi": "video/x-msvideo", "3gp": "video/3gpp", "flv": "video/x-flv", "wmv": "video/x-ms-wmv", "mov": "video/quicktime", "ts": "video/mp2t", "mpeg": "video/mpeg", "unknown": "application/octet-stream"} {
		raw, _ := json.Marshal(container)
		if got := vodContentType(map[string]json.RawMessage{"target_container": raw}); got != want {
			t.Errorf("%s: %s", container, got)
		}
	}
}

func TestLiveAdditionalTokenGates(t *testing.T) {
	tests := []struct {
		name, reason string
		edit         func(map[string]any)
		policy       func(*Policy)
		state        func(*liveEnvState)
	}{
		{"bad on demand", "token", func(m map[string]any) { m["channel_info"].(map[string]any)["on_demand"] = []int{1} }, nil, nil},
		{"bad HMAC", "token", func(m map[string]any) { m["hmac_id"] = []int{1}; m["identifier"] = "box" }, nil, nil},
		{"bad username", "token", func(m map[string]any) { m["username"] = []int{1} }, nil, nil},
		{"bad codec", "token", func(m map[string]any) { m["video_codec"] = []int{1} }, nil, nil},
		{"TS settings on serve-only", "ts-settings", nil, func(p *Policy) { p.ServeOnly = true; p.Live.TS = false }, nil},
		{"unregistered no playlist", "not-on-air", nil, func(p *Policy) { p.ServeOnly = true }, func(s *liveEnvState) { s.onDisk = false }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := tsPolicy()
			if tc.policy != nil {
				tc.policy(p)
			}
			st := goodTSEnv()
			if tc.state != nil {
				tc.state(st)
			}
			v, r := JudgeLive(p, tsTokenJSON(tc.edit), "198.51.100.7", testUA, testNow, st.env())
			if v.Reason != tc.reason || r != nil {
				t.Fatalf("verdict=%+v refresh=%+v", v, r)
			}
		})
	}
	// The admission path must not write a header with a raw non-ASCII identifier.
	p := tsPolicy()
	p.Live.Admission = true
	p.Live.CreateExpiration = 60
	st := goodTSEnv()
	st.rec = nil
	v, r := JudgeLive(p, tsTokenJSON(func(m map[string]any) { m["activity_start"] = testNow; m["hmac_id"] = 7; m["identifier"] = "é" }), "198.51.100.7", testUA, testNow, st.env())
	if v.Reason != "token" || r != nil {
		t.Fatalf("non-ASCII admission=%+v", v)
	}
}

func TestTimeshiftAdditionalValidationAndScan(t *testing.T) {
	cases := []struct {
		name, reason string
		edit         func(map[string]any)
		state        func(*liveEnvState)
	}{
		{"invalid extension", "extension", func(m map[string]any) { m["extension"] = []int{1} }, nil},
		{"unsafe extension", "extension", func(m map[string]any) { m["extension"] = "../ts" }, nil},
		{"invalid user map", "token", func(m map[string]any) { m["user_info"] = []int{1} }, nil},
		{"zero timestamp", "timestamp", func(m map[string]any) { m["start"] = "0" }, nil},
		{"invalid UUID", "token", func(m map[string]any) { delete(m, "uuid") }, nil},
		{"no full bytes", "missing", nil, func(s *liveEnvState) {
			s.offset = 1000000
			for p := range s.sizes {
				s.sizes[p] = 0
			}
		}},
		{"new expired viewer", "expired", func(m map[string]any) { m["activity_start"] = testNow - 61 }, func(s *liveEnvState) { s.rec = nil }},
		{"dead spool", "spool", nil, func(s *liveEnvState) { s.agentAlive = false }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := tsEnv()
			if tc.state != nil {
				tc.state(st)
			}
			v, r := JudgeTimeshift(tsPolicyTS(), tsToken(tc.edit), "198.51.100.7", testUA, testNow, st.env())
			if v.Action != PHP || v.Reason != tc.reason || r != nil {
				t.Fatalf("verdict=%+v refresh=%+v", v, r)
			}
		})
	}
	p := tsPolicyTS()
	p.DefaultTimezone = "UTC"
	st := tsEnv()
	v, r := JudgeTimeshift(p, tsToken(func(m map[string]any) {
		m["start"] = time.Unix(tsStart, 0).UTC().Format("2006-01-02:15-04")
		m["duration"] = 100
	}), "198.51.100.7", testUA, testNow, st.env())
	if v.Action != Serve || r == nil || len(r.Parts) != 3 {
		t.Fatalf("bounded scan=%+v %+v", v, r)
	}
	// The long format ignores the optional seconds and uses the requested zone.
	loc := time.FixedZone("test", 2*3600)
	for _, start := range []string{"20261016-14", "2026-10-16:14-23:59", "2026-10-16:14-23-59"} {
		n, ok := parseTimeshiftStart(start, loc)
		want := time.Date(2026, 10, 16, 14, 23, 0, 0, loc).Unix()
		if start == "20261016-14" {
			want = time.Date(2026, 10, 16, 14, 0, 0, 0, loc).Unix()
		}
		if !ok || n != want {
			t.Errorf("%s=%d,%v want %d", start, n, ok, want)
		}
	}
	if _, ok := parseTimeshiftStart("not-a-date", loc); ok {
		t.Fatal("bad start accepted")
	}
	if _, ok := parseTimeshiftStart(strings.Repeat("9", 30), loc); ok {
		t.Fatal("overflow accepted")
	}
}

func TestAdmissionRejectsMalformedRecordAndLiveIdentityMatching(t *testing.T) {
	p := livePolicy()
	p.Live.Admission = true
	r := &Refresh{Limit: true, MaxConns: 1, ServerID: json.RawMessage("3"), Record: map[string]json.RawMessage{"mint": json.RawMessage("{")}}
	if _, ok := admissionHeader(p, nil, r, "198.51.100.7", testNow); ok {
		t.Fatal("invalid mint JSON accepted")
	}
	r = &Refresh{HMAC: "7", Identifier: "box", Stream: 12, ServerID: json.RawMessage("3")}
	rec := map[string]json.RawMessage{"container": json.RawMessage(`"hls"`), "hmac_id": json.RawMessage("7"), "hmac_identifier": json.RawMessage(`"box"`), "server_id": json.RawMessage("3"), "stream_id": json.RawMessage("12")}
	if !liveMatches(rec, r, "hls") {
		t.Fatal("matching HMAC viewer rejected")
	}
	rec["hmac_identifier"] = json.RawMessage(`"elsewhere"`)
	if liveMatches(rec, r, "hls") {
		t.Fatal("another HMAC viewer accepted")
	}
}

func TestSmallJudgesMissingPolicyAndMalformedNames(t *testing.T) {
	for name, v := range map[string]Verdict{
		"key": JudgeKey(nil, "", "", testNow), "thumb": JudgeThumb(nil, "", testNow, Env{}), "subtitle": JudgeSubtitle(nil, "", testNow, Env{}),
	} {
		if v.Action != PHP || v.Reason != "policy" {
			t.Fatalf("%s: %+v", name, v)
		}
	}
	if v := judgeArchive(testPolicy(), []string{"TS", "u", "p", "ip", "3", "start", "missing", "uuid", "3"}, "ip", Env{}); v.Reason != "archive-fields" {
		t.Fatalf("archive=%+v", v)
	}
	for _, name := range []string{"12_d.ts", "12_dxx.ts"} {
		if _, ok := daemonSeq(name, 12); ok {
			t.Fatalf("bad daemon name accepted: %s", name)
		}
	}
	p := vodPolicy()
	st := vodEnv()
	st.rec = nil
	v, r := JudgeVOD(p, vodToken(func(m map[string]any) { m["hmac_id"] = "007"; m["identifier"] = "box" }), "198.51.100.7", testUA, testNow, st.env())
	if v.Reason != "token" || r != nil {
		t.Fatalf("ambiguous HMAC=%+v", v)
	}
	rec := map[string]json.RawMessage{"container": json.RawMessage(`"hls"`), "user_id": json.RawMessage("99")}
	if liveMatches(rec, &Refresh{UserID: 41}, "hls") {
		t.Fatal("wrong line matched")
	}
}

func TestArchiveRejectsInvalidStreamID(t *testing.T) {
	v := judgeArchive(testPolicy(), []string{"TS", "u", "p", "ip", "3", "start", "NaN_2026-10-08:12-00.ts_0", testUUID, "3"}, "ip", Env{})
	if v.Action != PHP || v.Reason != "stream-id" {
		t.Fatalf("archive invalid stream=%+v", v)
	}
}
