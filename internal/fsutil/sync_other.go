//go:build !unix

package fsutil

// Directories cannot be fsynced on these systems; renames are durable once
// the file system flushes its metadata.
func isUnsupported(error) bool { return true }

// noDirSync is what an unsupported directory sync counts as. Here it counts
// as synced, since nothing better is available.
const noDirSync = true
