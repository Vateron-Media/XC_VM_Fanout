package redact

import (
	"strings"
	"testing"
)

func TestTextMasksEveryURLAndKeepsDiagnostic(t *testing.T) {
	message := `fetch "http://alice:secret@host/live/user/pass/7.ts?token=key123": connection reset; retry rtmp://bob:other@backup/stream; local path /tmp/7.ts`
	got := Text(message)
	for _, secret := range []string{"secret", "/user/pass/", "key123", "other"} {
		if strings.Contains(got, secret) {
			t.Fatalf("credential %q leaked: %s", secret, got)
		}
	}
	for _, diagnosis := range []string{"connection reset", "backup/stream;", "local path /tmp/7.ts"} {
		if !strings.Contains(got, diagnosis) {
			t.Fatalf("diagnosis %q lost: %s", diagnosis, got)
		}
	}
	if got := Text("stat /tmp/channel.ts: permission denied"); got != "stat /tmp/channel.ts: permission denied" {
		t.Fatal(got)
	}
	if got := Text("https://[::1]"); got != "https://[::1]" {
		t.Fatal(got)
	}
}
