//go:build !windows

package fsutil

// parentDir is dir/.., which the kernel resolves: the parent holding dir's
// entry whatever links dir was reached through.
func parentDir(dir string) string { return dir + "/.." }
