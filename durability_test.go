package columnardb

import (
	"context"
	"os"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/fsutil"
)

// countSyncs counts the full syncs and barriers that fn issues.
func countSyncs(t *testing.T, fn func() error) (full, barriers int) {
	t.Helper()
	oldFull, oldBarrier := fsutil.Full, fsutil.Barrier
	t.Cleanup(func() { fsutil.Full, fsutil.Barrier = oldFull, oldBarrier })
	fsutil.Full = func(f *os.File) error { full++; return oldFull(f) }
	fsutil.Barrier = func(f *os.File) error { barriers++; return oldBarrier(f) }
	err := fn()
	fsutil.Full, fsutil.Barrier = oldFull, oldBarrier
	if err != nil {
		t.Fatal(err)
	}
	return full, barriers
}

// Every commit needs one full sync, when the manifest's rename is made
// durable; the syncs before it only order writes.
func TestCommit_OneFullSyncPerCommit(t *testing.T) {
	ctx := context.Background()
	db, err := Create(t.TempDir(), tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	insert := func(from int) {
		for i := from; i < from+100; i++ {
			if err := db.InsertRow(int64(i), "x"); err != nil {
				t.Fatal(err)
			}
		}
	}
	insert(0)
	steps := []struct {
		name         string
		prepare      func()
		run          func() error
		wantBarriers int
	}{
		// segment file, segments dir, next log's dir, manifest temp file
		{name: "flush", run: db.Flush, wantBarriers: 4},
		// deletion vector, segments dir, manifest temp file
		{name: "delete", run: func() error { _, err := db.Delete(ctx, Lt("id", int64(10))); return err }, wantBarriers: 3},
		// segment file, segments dir, manifest temp file
		{name: "compact", prepare: func() { insert(100); _ = db.Flush() }, run: func() error { _, err := db.Compact(ctx); return err }, wantBarriers: 3},
		// manifest temp file
		{name: "add column", run: func() error { return db.AddColumn(Column{Name: "extra", Type: Int64, Nullable: true}) }, wantBarriers: 1},
	}
	for _, s := range steps {
		if s.prepare != nil {
			s.prepare()
		}
		full, barriers := countSyncs(t, s.run)
		if full != 1 || barriers != s.wantBarriers {
			t.Errorf("%s: %d full syncs and %d barriers, want 1 and %d", s.name, full, barriers, s.wantBarriers)
		}
	}
}

// A barrier orders writes on its own device only, so with directories on
// other devices their files are made durable before the manifest names
// them.
func TestCommit_SyncsOtherDevicesFully(t *testing.T) {
	db, err := Create(t.TempDir(), tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if !db.oneDevice {
		t.Fatal("a datastore in one temporary directory spans devices")
	}
	db.oneDevice = false
	if err := db.InsertRow(int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	// segments and log directories, then the manifest's
	if full, barriers := countSyncs(t, db.Flush); full != 3 || barriers != 4 {
		t.Fatalf("flush: %d full syncs and %d barriers, want 3 and 4", full, barriers)
	}
}
