//go:build !unix

package fsutil

// Directories cannot be fsynced on these systems; renames are durable once
// the file system flushes its metadata.
func isUnsupported(error) bool { return true }
