//go:build windows

package fsutil

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"syscall"
)

// ErrLocked means another process holds the lock.
var ErrLocked = errors.New("locked by another process")

const errorSharingViolation syscall.Errno = 32

// Lock is the lock file held open with no sharing allowed, so no other
// process can open it; Windows closes the handle, releasing the lock, when
// the process dies.
type Lock struct{ h syscall.Handle }

// TryLock takes the lock at path without waiting.
func TryLock(path string) (*Lock, error) {
	p, err := syscall.UTF16PtrFromString(extendedPath(path))
	if err != nil {
		return nil, fmt.Errorf("lock: %w", err)
	}
	h, err := syscall.CreateFile(p, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil, syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		if errors.Is(err, errorSharingViolation) {
			return nil, ErrLocked
		}
		return nil, fmt.Errorf("lock: %w", err)
	}
	return &Lock{h: h}, nil
}

// Unlock releases the lock.
func (l *Lock) Unlock() error { return syscall.CloseHandle(l.h) }

// extendedPath gives a path too long for MAX_PATH the \\?\ form that
// Windows accepts up to 32767 characters, as package os does for its own
// calls: CreateFile given the ordinary form fails where os succeeds.
func extendedPath(path string) string {
	if strings.HasPrefix(path, `\\?\`) || strings.HasPrefix(path, `\??\`) {
		return path
	}
	abs, err := filepath.Abs(path)
	if err != nil || len(abs) < 248 {
		return path
	}
	switch {
	case strings.HasPrefix(abs, `\\.\`):
		return path
	case strings.HasPrefix(abs, `\\`):
		return `\\?\UNC\` + abs[2:]
	}
	return `\\?\` + abs
}
