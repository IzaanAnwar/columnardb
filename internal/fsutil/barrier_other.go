//go:build !darwin

package fsutil

import "os"

// fsync is already a full flush on Linux, so there is no cheaper barrier.
func barrier(f *os.File) error { return f.Sync() }

// SyncOtherDevices has nothing to do here: a barrier is a full sync.
func SyncOtherDevices(string, ...string) error { return nil }
