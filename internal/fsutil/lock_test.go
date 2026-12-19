package fsutil

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestLock_ExcludesASecondHolder(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "LOCK")
	l, err := TryLock(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := TryLock(path); !errors.Is(err, ErrLocked) {
		t.Fatalf("second TryLock = %v, want ErrLocked", err)
	}
	if err := l.Unlock(); err != nil {
		t.Fatal(err)
	}
	l, err = TryLock(path)
	if err != nil {
		t.Fatalf("TryLock after Unlock: %v", err)
	}
	_ = l.Unlock()
}

func TestLock_ReleasedWhenTheHolderDies(t *testing.T) {
	if path := os.Getenv("FSUTIL_HOLD_LOCK"); path != "" {
		if _, err := TryLock(path); err != nil {
			os.Exit(2)
		}
		os.Exit(0)
	}
	// Not parallel: between fork and exec the child shares every open lock,
	// which would make another test's Unlock look ineffective.
	path := filepath.Join(t.TempDir(), "LOCK")
	cmd := exec.Command(os.Args[0], "-test.run=^TestLock_ReleasedWhenTheHolderDies$")
	cmd.Env = append(os.Environ(), "FSUTIL_HOLD_LOCK="+path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("holder process: %v\n%s", err, out)
	}
	l, err := TryLock(path)
	if err != nil {
		t.Fatalf("a process that died holding the lock still blocks it: %v", err)
	}
	_ = l.Unlock()
}
