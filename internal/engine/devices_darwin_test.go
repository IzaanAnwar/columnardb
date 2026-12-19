package engine

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/wal"
)

// segments/ moving to another device after Open must still be fully
// synced before the manifest names its files. macOS has no tmpfs to move
// it to, so the device is faked.
func TestCommit_ChecksDevicesAtEachCommit(t *testing.T) {
	db, err := Create(t.TempDir(), tinySchema, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	fakeAPFS(t)
	old := fsutil.Device
	t.Cleanup(func() { fsutil.Device = old })
	fsutil.Device = func(f *os.File) (int32, error) {
		d, err := old(f)
		if filepath.Base(f.Name()) == segmentsDir {
			d++
		}
		return d, err
	}
	if err := insertRow(db, int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	// segments/, then the manifest's directory
	if full, barriers := countSyncs(t, db.Flush); full != 2 || barriers != 4 {
		t.Fatalf("flush: %d full syncs and %d barriers, want 2 and 4", full, barriers)
	}
}

// The drain of another device is all that orders its files ahead of the
// manifest: if it fails, nothing is published.
func TestCommit_FailedDrainOfAnotherDevicePublishesNothing(t *testing.T) {
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	fakeAPFS(t)
	oldDevice, oldFull := fsutil.Device, fsutil.Full
	t.Cleanup(func() { fsutil.Device, fsutil.Full = oldDevice, oldFull })
	fsutil.Device = func(f *os.File) (int32, error) {
		d, err := oldDevice(f)
		if filepath.Base(f.Name()) == segmentsDir {
			d++
		}
		return d, err
	}
	fsutil.Full = func(f *os.File) error {
		if filepath.Base(f.Name()) == segmentsDir {
			return syscall.EINVAL
		}
		return oldFull(f)
	}
	if err := insertRow(db, int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	logPath := wal.Path(filepath.Join(dir, walDir), db.log.Seq())
	if err := db.Flush(); err == nil {
		t.Fatal("flush published although the other device was not drained")
	}
	if m, _, err := manifest.Load(dir); err != nil || len(m.Segments) != 0 {
		t.Fatalf("manifest after a failed drain: %v segments (%v), want none", m.Segments, err)
	}
	if _, err := os.Stat(logPath); err != nil {
		t.Fatalf("the log holding the rows: %v", err)
	}
	fsutil.Full = oldFull
	if err := db.Flush(); err != nil {
		t.Fatalf("flush once the drain works: %v", err)
	}
	if n := countRows(t, db); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

// fakeAPFS reports every file on APFS, where barriers are used.
func fakeAPFS(t *testing.T) {
	old := fsutil.FSType
	t.Cleanup(func() { fsutil.FSType = old })
	fsutil.FSType = func(*os.File) (string, error) { return "apfs", nil }
}
