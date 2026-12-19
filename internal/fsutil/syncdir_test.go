package fsutil

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// The directories a commit syncs are the datastore's own: one that cannot
// be opened is a failure there, and skipped only in the directory holding
// the datastore.
func TestSyncDir_UnreadableDirectory(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs POSIX permissions enforced for the current user")
	}
	dir := filepath.Join(t.TempDir(), "unreadable")
	if err := os.Mkdir(dir, 0o311); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	if _, err := SyncDir(dir); err == nil {
		t.Error("SyncDir of an unreadable directory succeeded")
	}
	if err := OrderDir(dir); err == nil {
		t.Error("OrderDir of an unreadable directory succeeded")
	}
	db := filepath.Join(dir, "db")
	if err := os.Mkdir(db, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := SyncParent(db); err != nil {
		t.Errorf("SyncParent in an unreadable directory: %v", err)
	}
}
