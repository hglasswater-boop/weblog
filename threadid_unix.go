//go:build unix

package weblog

import "golang.org/x/sys/unix"

// currentThreadID is gettid(), the kernel thread id.
//
// Deviation, stated because it changes the digits in a log line: CPython on
// glibc puts a pthread handle in record.thread, which is not the kernel id.
// Measured on the Linux gate host's python3 3.12.3: threading.get_ident() was
// 138550930583680 for the main thread and 138550920922816 for a worker, while
// threading.get_native_id() gave 2467925 and 2467926 next to them - so
// `record.thread % 1_000_000` on that runtime tags a heap address, not a tid.
// Python exposes the kernel id separately as get_native_id(). Go has no portable
// pthread_self without cgo (and this project builds without a C toolchain), so
// the tag here follows get_native_id instead. It stays one value per OS thread,
// padded the same way; only its digits differ from a Python run's.
//
// The Windows side of this is threadid_windows.go, where the two are the same
// number and no such difference exists.
func currentThreadID() uint64 { return uint64(unix.Gettid()) }
