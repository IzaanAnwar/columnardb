//go:build unix

package fsutil

import (
	"errors"
	"syscall"
)

// unsupportedCountsAsSynced: an unsupported directory sync leaves nothing
// safe to remove.
const unsupportedCountsAsSynced = false

func isUnsupported(err error) bool {
	return errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP)
}
