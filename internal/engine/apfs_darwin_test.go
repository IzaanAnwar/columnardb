package engine

import (
	"os"
	"syscall"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
)

// flushFullSyncs counts the full syncs of one flush, barriers left real.
func flushFullSyncs(t *testing.T) int {
	t.Helper()
	db, err := Create(t.TempDir(), tinySchema, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := insertRow(db, int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	oldFull := fsutil.Full
	defer func() { fsutil.Full = oldFull }()
	full := 0
	fsutil.Full = func(f *os.File) error { full++; return oldFull(f) }
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	return full
}

// HFS can drop a failed barrier and still report success, so only APFS
// gets barriers.
func TestBarrier_FullSyncsOffAPFS(t *testing.T) {
	old := fsutil.FSType
	t.Cleanup(func() { fsutil.FSType = old })
	fsutil.FSType = func(*os.File) (string, error) { return "hfs", nil }
	if full := flushFullSyncs(t); full != 5 {
		t.Fatalf("flush off APFS: %d full syncs, want 5", full)
	}
}

func TestBarrier_DoesNotFallBackOnAPFS(t *testing.T) {
	d, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	typ, err := fsutil.FSType(d)
	_ = d.Close()
	if err != nil || typ != "apfs" {
		t.Skipf("temporary directory is on %q (%v), not APFS", typ, err)
	}
	if full := flushFullSyncs(t); full != 1 {
		t.Fatalf("flush on APFS: %d full syncs, want 1: a barrier fell back", full)
	}
}

// Only an unsupported barrier falls back to a full sync. After an I/O
// error the kernel may have marked the failed pages clean, so a retry could
// succeed without them ever reaching the disk.
func TestBarrier_IOErrorFailsTheCommit(t *testing.T) {
	fakeAPFS(t)
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := insertRow(db, int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	old := fsutil.BarrierFcntl
	t.Cleanup(func() { fsutil.BarrierFcntl = old })
	segments := func() int {
		m, _, err := manifest.Load(dir)
		if err != nil {
			t.Fatal(err)
		}
		return len(m.Segments)
	}

	fsutil.BarrierFcntl = func(*os.File) error { return syscall.EIO }
	if err := db.Flush(); err == nil {
		t.Fatal("flush succeeded after a barrier failed with EIO")
	}
	if n := segments(); n != 0 {
		t.Fatalf("manifest names %d segments after a failed barrier, want 0", n)
	}

	fsutil.BarrierFcntl = func(*os.File) error { return syscall.ENOTSUP }
	if err := db.Flush(); err != nil {
		t.Fatalf("flush with unsupported barriers: %v, want a fallback to full syncs", err)
	}
	if n := segments(); n != 1 {
		t.Fatalf("manifest names %d segments, want 1", n)
	}
}
