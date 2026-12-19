//go:build unix

package fsutil

import (
	"errors"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// A child forked by another goroutine holds a copy of every descriptor until
// it execs; closing ours alone must not leave the lock held by that copy.
func TestUnlock_ReleasesWhileAChildHoldsTheDescriptor(t *testing.T) {
	trueCmd, err := exec.LookPath("true")
	if err != nil {
		t.Fatalf("no child to fork: %v", err)
	}
	path := filepath.Join(t.TempDir(), "lock")
	var stop atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stop.Load() {
			_ = exec.Command(trueCmd).Run()
		}
	}()
	defer func() { stop.Store(true); <-done }()

	for i := range 3000 {
		l, err := TryLock(path)
		if errors.Is(err, ErrLocked) {
			t.Fatalf("cycle %d: still locked after our own Unlock", i)
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Unlock(); err != nil {
			t.Fatal(err)
		}
	}
}
