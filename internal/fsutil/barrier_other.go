//go:build !darwin

package fsutil

import "os"

// fsync is already a full flush on Linux, so there is no cheaper barrier.
func barrier(f *os.File) error { return f.Sync() }

// BarrierSpans reports whether a barrier on any of paths orders writes to
// all of them. A barrier is a full sync here, so it always does.
func BarrierSpans(...string) bool { return true }
