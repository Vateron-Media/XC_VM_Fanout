package redact

import "testing"

func TestMalformedAuthorityAndEmptyStreamID(t *testing.T) {
	for raw, want := range map[string]string{
		"alice@host%zz":       "xxxxx@host%zz",
		"http://user@host%zz": "http://user:xxxxx@host%zz",
		"http://host%zz":      "http://host%zz",
	} {
		if got := URL(raw); got != want {
			t.Errorf("URL(%q)=%q want %q", raw, got, want)
		}
	}
	for _, id := range []string{"", ".ts"} {
		if isStreamID(id) {
			t.Fatalf("empty stream ID accepted: %q", id)
		}
	}
}
