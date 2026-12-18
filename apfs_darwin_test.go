package columnardb

import (
	"os"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/fsutil"
)

// flushFullSyncs counts the full syncs of one flush, barriers left real.
func flushFullSyncs(t *testing.T) int {
	t.Helper()
	db, err := Create(t.TempDir(), tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InsertRow(int64(1), "x"); err != nil {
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
