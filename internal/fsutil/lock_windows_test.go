//go:build windows

package fsutil

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestExtendedPath(t *testing.T) {
	t.Parallel()
	long := strings.Repeat(`\abcdefghij`, 30)
	tests := []struct{ in, want string }{
		{in: `C:\short\LOCK`, want: `C:\short\LOCK`},
		{in: `C:` + long + `\LOCK`, want: `\\?\C:` + long + `\LOCK`},
		{in: `C:` + long + `\.\x\..\LOCK`, want: `\\?\C:` + long + `\LOCK`},
		{in: `\\server\share` + long + `\LOCK`, want: `\\?\UNC\server\share` + long + `\LOCK`},
		{in: `\\?\C:` + long, want: `\\?\C:` + long},
	}
	for _, tt := range tests {
		if got := extendedPath(tt.in); got != tt.want {
			t.Errorf("extendedPath(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestLock_LongPath(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), strings.Repeat("d", 100), strings.Repeat("e", 100), strings.Repeat("f", 100))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "LOCK")
	l, err := TryLock(path)
	if err != nil {
		t.Fatalf("lock at a path of %d characters: %v", len(path), err)
	}
	if _, err := TryLock(path); err != ErrLocked {
		t.Fatalf("second TryLock = %v, want ErrLocked", err)
	}
	if err := l.Unlock(); err != nil {
		t.Fatal(err)
	}
}
