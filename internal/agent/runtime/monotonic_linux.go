//go:build linux

package clusteragent

import (
	"syscall"
	"unsafe"
)

var monotonicClockGettime = func(ts *syscall.Timespec) syscall.Errno {
	_, _, err := syscall.RawSyscall(syscall.SYS_CLOCK_GETTIME, 1, uintptr(unsafe.Pointer(ts)), 0)
	return err
}

// monotonicNs is CLOCK_MONOTONIC in nanoseconds, the clock PHP's hrtime()
// reads: spool files from PHP and from the agent sort by it together.

func monotonicNs() int64 {
	var ts syscall.Timespec
	if e := monotonicClockGettime(&ts); e != 0 {
		logRuntimeError(nil, "read monotonic clock", e)
		return 0
	}
	return ts.Nano()
}
