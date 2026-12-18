//go:build unix

package fsutil

import (
	"errors"
	"syscall"
)

// noDirSync is what an unsupported directory sync counts as.
const noDirSync = false

func isUnsupported(err error) bool {
	return errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP)
}
