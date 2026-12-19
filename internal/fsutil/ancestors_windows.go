//go:build windows

package fsutil

// SyncAncestors does nothing: Windows cannot flush a read-only directory handle, so every directory sync counts as unsupported there, and NTFS journals its metadata.
func SyncAncestors(string) error { return nil }
