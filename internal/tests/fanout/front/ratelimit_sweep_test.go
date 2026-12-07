package front

import (
	"testing"
	"time"
)

func TestIdleRateBucketsAreReclaimedWithoutResettingActiveLimits(t *testing.T) {
	now := time.Unix(100, 0)
	limiter := newRateLimiter(2, 2)
	limiter.now = func() time.Time { return now }
	if !limiter.allow("idle") {
		t.Fatal("initial token refused")
	}
	now = now.Add(2 * time.Second)
	if !limiter.allow("active") || !limiter.allow("active") {
		t.Fatal("fresh burst refused")
	}
	for i := 0; i < sweepEvery; i++ {
		if limiter.allow("active") {
			t.Fatal("active client escaped its limit")
		}
	}
	if _, ok := limiter.buckets["idle"]; ok {
		t.Fatal("idle bucket was retained")
	}
	if !limiter.allow("idle") {
		t.Fatal("reclaimed client did not receive a fresh burst")
	}
}
