//go:build !windows && !unix

package weblog

// currentThreadID reports 0 where the OS thread id is not available to Go. The
// field stays present (six zeros), because every consumer of the log format
// reads it positionally; only the value loses meaning on such a platform.
func currentThreadID() uint64 { return 0 }
