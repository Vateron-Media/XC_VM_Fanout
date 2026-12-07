//go:build linux

package clusteragent

import (
	"syscall"
	"testing"
)

func TestCoverageIOMonotonicFailure(t *testing.T) {
	old := monotonicClockGettime
	defer func() { monotonicClockGettime = old }()
	monotonicClockGettime = func(*syscall.Timespec) syscall.Errno {
		return syscall.EINVAL
	}
	if got := monotonicNs(); got != 0 {
		t.Fatal(got)
	}
}
