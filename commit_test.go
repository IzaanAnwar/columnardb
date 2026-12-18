package columnardb

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// Directory permissions make a single step of a commit fail without test
// hooks: a directory without read permission can still be renamed into
// but not opened for fsync, and one without write permission takes no new
// files.
func skipWithoutPermissions(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs POSIX permissions enforced for the current user")
	}
}

func chmod(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func TestCommit_FailureAfterPublishKeepsFiles(t *testing.T) {
	t.Parallel()
	skipWithoutPermissions(t)
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if err := db.InsertRow(int64(i), "x"); err != nil {
			t.Fatal(err)
		}
	}
	chmod(t, dir, 0o300)
	flushErr := db.Flush()
	chmod(t, dir, 0o755)
	if flushErr == nil {
		t.Fatal("flush succeeded although the manifest directory could not be synced")
	}
	crash(t, db)
	db, err = Open(dir)
	if err != nil {
		t.Fatalf("reopen after a failed commit: %v", err)
	}
	defer db.Close()
	if n := countRows(t, db); n != 100 {
		t.Fatalf("rows after reopen = %d, want 100", n)
	}
}

func TestCommit_FailedLogRotationLosesNoAcknowledgedInsert(t *testing.T) {
	t.Parallel()
	skipWithoutPermissions(t)
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertRow(int64(1), "before"); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(dir, walDir)
	chmod(t, walPath, 0o500)
	_ = db.Flush()
	chmod(t, walPath, 0o755)
	acknowledged := int64(1)
	if err := db.InsertRow(int64(2), "after"); err == nil {
		acknowledged++
	}
	crash(t, db)
	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if n := countRows(t, db); n != acknowledged {
		t.Fatalf("rows after crash = %d, want the %d acknowledged", n, acknowledged)
	}
}

func TestInsert_FailedAutoFlushDoesNotInviteDuplicates(t *testing.T) {
	t.Parallel()
	skipWithoutPermissions(t)
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, WithSegmentRows(1))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	segs := filepath.Join(dir, segmentsDir)
	chmod(t, segs, 0o500)
	err = db.InsertRow(int64(7), "once")
	chmod(t, segs, 0o755)
	if err != nil {
		if err := db.InsertRow(int64(7), "once"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, db, Eq("id", 7)); n != 1 {
		t.Fatalf("rows with id 7 = %d, want 1 (an accepted insert reported an error and was retried)", n)
	}
}
