//go:build !windows

package fsutil

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The walk syncs each physical directory above dir once and stops at the
// file system root.
func TestSyncAncestors_StopsAtTheRoot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "db")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	real, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := len(strings.Split(strings.Trim(real, "/"), "/"))
	old := Full
	t.Cleanup(func() { Full = old })
	var synced []os.FileInfo
	Full = func(f *os.File) error {
		info, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		synced = append(synced, info)
		return old(f)
	}
	if err := SyncAncestors(dir); err != nil {
		t.Fatal(err)
	}
	Full = old
	if len(synced) != want {
		t.Fatalf("synced %d directories, want the %d above %s", len(synced), want, real)
	}
	top, err := os.Stat("/")
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(synced[len(synced)-1], top) {
		t.Fatal("the last directory synced is not the file system root")
	}
}
