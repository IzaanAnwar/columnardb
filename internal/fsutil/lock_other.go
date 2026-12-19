//go:build !unix && !windows

package fsutil

import (
	"errors"
	"fmt"
	"os"
)

// ErrLocked means another process holds the lock.
var ErrLocked = errors.New("locked by another process")

// Lock holds an exclusively created lock file. Unlike flock it survives a
// crash, so a stale file must be removed by hand.
type Lock struct{ path string }

// TryLock takes the lock at path without waiting.
func TryLock(path string) (*Lock, error) {
	f, err := os.OpenFile(path+".held", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		if os.IsExist(err) {
			return nil, ErrLocked
		}
		return nil, fmt.Errorf("lock: %w", err)
	}
	_ = f.Close()
	return &Lock{path: path + ".held"}, nil
}

// Unlock releases the lock.
func (l *Lock) Unlock() error { return os.Remove(l.path) }
