//go:build windows

package fsutil

import (
	"os"
	"testing"
)

// The error Windows gives for a directory sync must read as unsupported,
// or every commit would fail.
func TestSyncDir_WindowsDirectorySyncIsUnsupported(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	d, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	err = d.Sync()
	_ = d.Close()
	t.Logf("directory sync: %v", err)
	if err != nil && !isUnsupported(err) {
		t.Fatalf("directory sync failed with %v, which is not classified as unsupported", err)
	}
	if synced, err := SyncDir(dir); err != nil || !synced {
		t.Fatalf("SyncDir = %v, %v; want true, nil", synced, err)
	}
}
