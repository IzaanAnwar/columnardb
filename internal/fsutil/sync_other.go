//go:build !unix && !windows

package fsutil

// Directories cannot be fsynced on these systems; renames are durable once
// the file system flushes its metadata.
func isUnsupported(error) bool { return true }

// unsupportedCountsAsSynced: here an unsupported directory sync counts as
// synced, since nothing better is available.
const unsupportedCountsAsSynced = true
