//go:build windows

package weblog

import "golang.org/x/sys/windows"

// currentThreadID is the OS thread running the call, which is what Python puts
// in record.thread here: threading.get_ident() is the Win32 thread id on Windows,
// measured equal to GetCurrentThreadId on the app host's 3.11.9 and on this PC's
// 3.12.10 alike (evidence/probes/probe_stdlib_rotate.py). Deviation stated plainly:
// Go moves goroutines between threads, so one logical worker can show more than
// one id - Python's cannot. On glibc the two functions differ for another reason
// again; that side is threadid_unix.go.
func currentThreadID() uint64 { return uint64(windows.GetCurrentThreadId()) }
