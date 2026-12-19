//go:build windows

package fsutil

import (
	"errors"
	"syscall"
)

const (
	errorInvalidFunction syscall.Errno = 1
	errorInvalidHandle   syscall.Errno = 6
)

// isUnsupported reports the errors with which Windows refuses to flush a
// directory, whose handle os.Open opens read-only; any other error is a
// failed sync.
func isUnsupported(err error) bool {
	return errors.Is(err, syscall.ERROR_ACCESS_DENIED) || errors.Is(err, errorInvalidFunction) || errors.Is(err, errorInvalidHandle)
}

// unsupportedCountsAsSynced: Windows cannot sync a directory, and renames
// are durable once the file system flushes its metadata, so an unsupported
// directory sync counts as synced.
const unsupportedCountsAsSynced = true
