package columnardb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/wal"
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

// Recovery removes logs, segments and temporary files by what the manifest
// on disk says; the manifest must be durable first, or a power loss could
// bring back the old one with its log already gone.
func TestOpen_MakesTheManifestDurableBeforeCleanup(t *testing.T) {
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertRow(int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	retired := wal.Path(filepath.Join(dir, walDir), db.log.Seq())
	data, err := os.ReadFile(retired)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	crash(t, db)
	// a crash between the commit and the removal of the log it retired
	if err := os.WriteFile(retired, data, 0o644); err != nil {
		t.Fatal(err)
	}

	open := func(opts ...Option) (full, barriers int, syncedBeforeRemoval bool) {
		oldFull, oldBarrier := fsutil.Full, fsutil.Barrier
		defer func() { fsutil.Full, fsutil.Barrier = oldFull, oldBarrier }()
		fsutil.Full = func(f *os.File) error {
			full++
			if filepath.Clean(f.Name()) == filepath.Clean(dir) {
				_, err := os.Stat(retired)
				syncedBeforeRemoval = syncedBeforeRemoval || err == nil
			}
			return oldFull(f)
		}
		fsutil.Barrier = func(f *os.File) error { barriers++; return oldBarrier(f) }
		db, err := Open(dir, opts...)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		return full, barriers, syncedBeforeRemoval
	}

	if full, barriers, _ := open(ReadOnly()); full != 0 || barriers != 0 {
		t.Errorf("read-only open: %d full syncs and %d barriers, want none", full, barriers)
	}
	if _, err := os.Stat(retired); err != nil {
		t.Fatalf("read-only open touched the retired log: %v", err)
	}
	full, barriers, synced := open()
	if !synced {
		t.Error("the retired log was removed before the datastore directory was fully synced")
	}
	if full != 1 || barriers != 0 {
		t.Errorf("open: %d full syncs and %d barriers, want 1 and 0", full, barriers)
	}
	if _, err := os.Stat(retired); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("retired log after open: %v, want it removed", err)
	}
}
