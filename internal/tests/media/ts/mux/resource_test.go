// SPDX-License-Identifier: AGPL-3.0-or-later
package tsmux

import "testing"

func TestPackedAudioFrameBudget(t *testing.T) {
	for _, payload := range []int{0, 1} {
		m := New()
		before := m.Save()
		if _, err := m.Segment(nil, adtsSegment(65537, payload)); err == nil {
			t.Fatalf("accepted 65537 frames with payload %d", payload)
		}
		if after := m.Save(); after != before {
			t.Fatal("refused segment advanced the muxer's clock")
		}
	}
}
