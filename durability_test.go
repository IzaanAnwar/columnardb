package columnardb

import (
	"context"
	"errors"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/wal"
)

// countSyncs counts the full syncs and barriers that fn issues. Barriers
// are stubbed: off APFS a real one is a full sync.
func countSyncs(t *testing.T, fn func() error) (full, barriers int) {
	t.Helper()
	oldFull, oldBarrier := fsutil.Full, fsutil.Barrier
	t.Cleanup(func() { fsutil.Full, fsutil.Barrier = oldFull, oldBarrier })
	fsutil.Full = func(f *os.File) error { full++; return oldFull(f) }
	fsutil.Barrier = func(*os.File) error { barriers++; return nil }
	err := fn()
	fsutil.Full, fsutil.Barrier = oldFull, oldBarrier
	if err != nil {
		t.Fatal(err)
	}
	return full, barriers
}

// recordSyncs records the syncs and renames fn issues, in order, as "full",
// "barrier" or "rename" and a path relative to dir, a renamed file's new
// one, with a temporary name's random part as *. Barriers are stubbed.
func recordSyncs(t *testing.T, dir string, fn func() error) []string {
	t.Helper()
	oldFull, oldBarrier, oldRename := fsutil.Full, fsutil.Barrier, fsutil.Rename
	defer func() { fsutil.Full, fsutil.Barrier, fsutil.Rename = oldFull, oldBarrier, oldRename }()
	random := regexp.MustCompile(`\.tmp-[0-9]+$`)
	var events []string
	record := func(op, path string) {
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, op+" "+random.ReplaceAllString(filepath.ToSlash(rel), ".tmp-*"))
	}
	fsutil.Full = func(f *os.File) error { record("full", f.Name()); return oldFull(f) }
	fsutil.Barrier = func(f *os.File) error { record("barrier", f.Name()); return nil }
	fsutil.Rename = func(from, to string) error { record("rename", to); return oldRename(from, to) }
	if err := fn(); err != nil {
		t.Fatal(err)
	}
	return events
}

// Each file reaches the disk before the rename that publishes it, and each
// directory entry before the manifest that names it.
func TestCommit_SyncOrder(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := 0; i < 100; i++ {
		if err := db.InsertRow(int64(i), "x"); err != nil {
			t.Fatal(err)
		}
	}
	manifestSteps := []string{
		"barrier .manifest.json.tmp-*",
		"rename manifest.json",
		"full .",
	}
	got := recordSyncs(t, dir, db.Flush)
	want := append([]string{
		"barrier segments/000000000001.seg.tmp",
		"rename segments/000000000001.seg",
		"barrier segments",
		"barrier wal",
	}, manifestSteps...)
	if !slices.Equal(got, want) {
		t.Errorf("flush:\n got %q\nwant %q", got, want)
	}

	del := manifest.DeletesFile(1, db.man.Generation+1)
	got = recordSyncs(t, dir, func() error { _, err := db.Delete(ctx, Lt("id", int64(10))); return err })
	want = append([]string{
		"barrier " + path.Dir(del) + "/." + path.Base(del) + ".tmp-*",
		"rename " + del,
		"barrier segments",
	}, manifestSteps...)
	if !slices.Equal(got, want) {
		t.Errorf("delete:\n got %q\nwant %q", got, want)
	}
}

// A directory Create makes survives a power loss only once its parent is
// synced; until then, so does nothing inserted into it.
func TestCreate_SyncsTheParentOfEachDirectoryItMakes(t *testing.T) {
	base := t.TempDir()
	got := recordSyncs(t, base, func() error {
		db, err := Create(filepath.Join(base, "a", "db"), tinySchema)
		if err != nil {
			return err
		}
		return db.Close()
	})
	for _, want := range []string{"full .", "full a", "full a/db"} {
		if !slices.Contains(got, want) {
			t.Errorf("Create issued %q, want it to include %q", got, want)
		}
	}
	if i, j := slices.Index(got, "full a"), slices.Index(got, "barrier a/db/wal"); i < 0 || j >= 0 && j < i {
		t.Errorf("Create issued %q, want the datastore's parent synced before the log is created", got)
	}
}

// A failed Create leaves no directory it made behind, so its retry makes
// and syncs them again; and the parent of a root that already exists is
// synced too, since an earlier attempt may have made it without that.
func TestCreate_RetrySyncsWhatAFailedAttemptMade(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "a", "db")
	old := fsutil.Full
	t.Cleanup(func() { fsutil.Full = old })
	fsutil.Full = func(f *os.File) error {
		if filepath.Clean(f.Name()) == filepath.Clean(base) {
			return syscall.EIO
		}
		return old(f)
	}
	if db, err := Create(root, tinySchema); err == nil {
		db.Close()
		t.Fatal("Create succeeded although a parent sync failed")
	}
	fsutil.Full = old
	if _, err := os.Stat(filepath.Join(base, "a")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("directory made by the failed Create: %v, want it removed", err)
	}
	got := recordSyncs(t, base, func() error {
		db, err := Create(root, tinySchema)
		if err != nil {
			return err
		}
		return db.Close()
	})
	if !slices.Contains(got, "full .") {
		t.Errorf("retried Create issued %q, want it to sync %s", got, base)
	}

	existing := filepath.Join(base, "existing")
	if err := os.Mkdir(existing, 0o755); err != nil {
		t.Fatal(err)
	}
	got = recordSyncs(t, base, func() error {
		db, err := Create(existing, tinySchema)
		if err != nil {
			return err
		}
		return db.Close()
	})
	if !slices.Contains(got, "full .") {
		t.Errorf("Create into an existing directory issued %q, want it to sync its parent", got)
	}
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
	orphans := seedOrphans(t, dir)

	open := func(opts ...Option) (full, barriers int, syncedBeforeRemoval bool) {
		oldFull, oldBarrier := fsutil.Full, fsutil.Barrier
		defer func() { fsutil.Full, fsutil.Barrier = oldFull, oldBarrier }()
		fsutil.Full = func(f *os.File) error {
			full++
			if filepath.Clean(f.Name()) == filepath.Clean(dir) {
				syncedBeforeRemoval = syncedBeforeRemoval || allExist(append(orphans, retired)...)
			}
			return oldFull(f)
		}
		fsutil.Barrier = func(*os.File) error { barriers++; return nil }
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
		t.Error("the retired log or an orphan was removed before the datastore directory was fully synced")
	}
	if full != 1 || barriers != 0 {
		t.Errorf("open: %d full syncs and %d barriers, want 1 and 0", full, barriers)
	}
	if _, err := os.Stat(retired); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("retired log after open: %v, want it removed", err)
	}
}

// After a crash between creating the next log and publishing the manifest
// that retires the current one, recovery replays the current log but
// appends to the next, so Sync would never sync the rows it replayed. A
// sync at recovery cannot be trusted either: after a failed writeback the
// cached pages may be clean, and a later sync succeeds without them. So
// recovery writes the rows to a new segment and commits it before Open
// returns, and Open fails if it cannot.
func TestOpen_FlushesTheRowsItReplays(t *testing.T) {
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, WithDurability(DurabilityProcess))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertRow(int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	logDir := filepath.Join(dir, walDir)
	replayed := db.log.Seq()
	replayedPath := wal.Path(logDir, replayed)
	crash(t, db)
	next, err := wal.Create(logDir, replayed+1)
	if err != nil {
		t.Fatal(err)
	}
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}

	old := fsutil.Barrier
	t.Cleanup(func() { fsutil.Barrier = old })
	fsutil.Barrier = func(f *os.File) error {
		if strings.HasSuffix(f.Name(), ".seg.tmp") {
			return syscall.EIO
		}
		return old(f)
	}
	if db, err := Open(dir, WithDurability(DurabilityProcess)); err == nil {
		db.Close()
		t.Fatal("Open succeeded although it could not flush the rows it replayed")
	}
	fsutil.Barrier = old
	if !allExist(replayedPath) {
		t.Fatal("the failed Open removed the log it replayed")
	}

	got := recordSyncs(t, dir, func() error {
		db, err = Open(dir, WithDurability(DurabilityProcess))
		return err
	})
	defer db.Close()
	var rows uint64
	for _, s := range db.man.Segments {
		rows += s.Rows
	}
	if rows != 1 || db.mem.rows != 0 {
		t.Fatalf("after Open: %d rows in segments and %d buffered, want 1 and 0", rows, db.mem.rows)
	}
	if db.man.WALFlushed < replayed {
		t.Fatalf("manifest retires logs up to %d, want the replayed log %d retired", db.man.WALFlushed, replayed)
	}
	seg := slices.IndexFunc(got, func(e string) bool {
		return strings.HasPrefix(e, "barrier segments/") && strings.HasSuffix(e, ".seg.tmp")
	})
	if seg < 0 || !slices.Contains(got[seg:], "full .") {
		t.Fatalf("Open issued %q, want a segment written and its commit synced", got)
	}
}

// seedOrphans leaves a segment and a segment temporary file that no
// manifest names, as a crash in a flush would.
func seedOrphans(t *testing.T, dir string) []string {
	t.Helper()
	seg := filepath.Join(dir, manifest.SegmentFile(999))
	paths := []string{seg, seg + ".tmp"}
	for _, p := range paths {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return paths
}

func allExist(paths ...string) bool {
	for _, p := range paths {
		if _, err := os.Stat(p); err != nil {
			return false
		}
	}
	return true
}

// Where a directory cannot be synced, nothing the old manifest needs is
// removed: not by recovery, not after a commit. A later open that can sync
// removes it.
func TestCleanup_KeepsFilesWhenTheDirectorySyncFails(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("directories cannot be synced on Windows; cleanup keeps its old behaviour")
	}
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertRow(int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	logDir := filepath.Join(dir, walDir)
	retired := wal.Path(logDir, db.log.Seq())
	data, err := os.ReadFile(retired)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	crash(t, db)
	if err := os.WriteFile(retired, data, 0o644); err != nil {
		t.Fatal(err)
	}
	orphans := seedOrphans(t, dir)

	old := fsutil.Full
	t.Cleanup(func() { fsutil.Full = old })
	fsutil.Full = func(f *os.File) error {
		if filepath.Clean(f.Name()) == filepath.Clean(dir) {
			return syscall.EINVAL
		}
		return old(f)
	}
	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !allExist(retired, orphans[0]) {
		t.Fatal("recovery removed files after the datastore directory failed to sync")
	}
	if n := countRows(t, db); n != 1 {
		t.Fatalf("rows = %d, want 1: the retired log was replayed", n)
	}
	if err := db.InsertRow(int64(2), "y"); err != nil {
		t.Fatal(err)
	}
	current := wal.Path(logDir, db.log.Seq())
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if !allExist(current) {
		t.Fatal("a commit removed the log it retired after the directory failed to sync")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	fsutil.Full = old
	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, p := range []string{retired, current, orphans[0]} {
		if allExist(p) {
			t.Errorf("%s survived an open that synced the directory", p)
		}
	}
	if n := countRows(t, db); n != 2 {
		t.Fatalf("rows after reopen = %d, want 2", n)
	}
}

// A manifest that may still roll back must not take writes that depend on
// it: here a new column, whose log records the old schema cannot read.
func TestOpen_FailsWhenTheDirectorySyncFails(t *testing.T) {
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AddColumn(Column{Name: "extra", Type: Int64, Nullable: true}); err != nil {
		t.Fatal(err)
	}
	crash(t, db)
	old := fsutil.Full
	t.Cleanup(func() { fsutil.Full = old })
	fsutil.Full = func(f *os.File) error {
		if filepath.Clean(f.Name()) == filepath.Clean(dir) {
			return syscall.EIO
		}
		return old(f)
	}
	db, err = Open(dir, WithDurability(DurabilitySync))
	if err == nil {
		db.Close()
		t.Fatal("writer opened although the manifest it would build on could not be synced")
	}
	if !errors.Is(err, syscall.EIO) {
		t.Fatalf("open: %v, want EIO", err)
	}
}
