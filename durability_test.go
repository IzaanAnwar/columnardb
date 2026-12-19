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

// fullSyncs runs fn and returns the files it fully synced, to be told
// apart by os.SameFile rather than by the paths they were opened by.
func fullSyncs(t *testing.T, fn func() error) []os.FileInfo {
	t.Helper()
	old := fsutil.Full
	defer func() { fsutil.Full = old }()
	var synced []os.FileInfo
	fsutil.Full = func(f *os.File) error {
		if info, err := f.Stat(); err == nil {
			synced = append(synced, info)
		}
		return old(f)
	}
	if err := fn(); err != nil {
		t.Fatal(err)
	}
	return synced
}

func includesFile(t *testing.T, infos []os.FileInfo, path string) bool {
	t.Helper()
	want, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return slices.ContainsFunc(infos, func(info os.FileInfo) bool { return os.SameFile(info, want) })
}

func createAndClose(dir string) func() error {
	return func() error {
		db, err := Create(dir, tinySchema)
		if err != nil {
			return err
		}
		return db.Close()
	}
}

// A directory Create makes survives a power loss only once its parent is
// synced, and so does anything inserted into it. Create syncs the parent
// of the root and every directory above it, whether it made them or found
// them, so a retry after any failure syncs what the failed attempt left.
func TestCreate_RetrySyncsTheDirectoryWhoseSyncFailed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows cannot sync directories")
	}
	base := t.TempDir()
	root := filepath.Join(base, "a", "db")
	baseInfo, err := os.Stat(base)
	if err != nil {
		t.Fatal(err)
	}
	old := fsutil.Full
	t.Cleanup(func() { fsutil.Full = old })
	fsutil.Full = func(f *os.File) error {
		if info, err := f.Stat(); err == nil && os.SameFile(info, baseInfo) {
			return syscall.EIO
		}
		return old(f)
	}
	if err := createAndClose(root)(); err == nil {
		t.Fatal("Create succeeded although a directory above the root failed to sync")
	}
	fsutil.Full = old
	synced := fullSyncs(t, createAndClose(root))
	for _, d := range []string{base, filepath.Join(base, "a"), root} {
		if !includesFile(t, synced, d) {
			t.Errorf("retried Create did not sync %s", d)
		}
	}
}

// The directories synced are the physical parents of the root the
// manifest is written in, wherever a symbolic link on the way points.
func TestCreate_SyncsTheParentsOfTheRootItWrites(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows cannot sync directories")
	}
	parent := t.TempDir()
	base, sub := filepath.Join(parent, "base"), filepath.Join(parent, "other", "sub")
	for _, d := range []string{base, sub} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(sub, filepath.Join(base, "link")); err != nil {
		t.Fatal(err)
	}
	dir := base + "/link/../db"
	synced := fullSyncs(t, createAndClose(dir))
	manifestDir := filepath.Dir(filepath.Join(filepath.Clean(dir), manifest.FileName))
	if !allExist(filepath.Join(manifestDir, manifest.FileName)) {
		t.Fatalf("no manifest in %s", manifestDir)
	}
	if !includesFile(t, synced, manifestDir+"/..") {
		t.Errorf("Create did not sync %s, the parent of the root holding the manifest", manifestDir+"/..")
	}
	if !includesFile(t, synced, base) {
		t.Errorf("Create did not sync %s", base)
	}
}

// A relative root is resolved by the kernel from the physical working
// directory, not from a logical $PWD that reached it through a link.
func TestCreate_RelativeRootUnderALogicalWorkingDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows cannot sync directories")
	}
	base := t.TempDir()
	project := filepath.Join(base, "work", "project")
	if err := os.MkdirAll(project, 0o755); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(project, alias); err != nil {
		t.Fatal(err)
	}
	t.Chdir(alias)
	t.Setenv("PWD", alias)
	synced := fullSyncs(t, createAndClose("../new/db"))
	if !allExist(filepath.Join(base, "work", "new", "db", manifest.FileName)) {
		t.Fatal("the datastore is not in the physical parent of the working directory")
	}
	for _, d := range []string{filepath.Join(base, "work", "new"), filepath.Join(base, "work")} {
		if !includesFile(t, synced, d) {
			t.Errorf("Create did not sync %s", d)
		}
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
	// the log directory, ordered once before writes
	if full != 1 || barriers != 1 {
		t.Errorf("open: %d full syncs and %d barriers, want 1 and 1", full, barriers)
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

// A failed Open can leave the next log created but its directory entry
// unordered; the retry appends to that log, so it orders the entry before
// taking writes, or a synced insert could be lost with it.
func TestOpen_OrdersTheLogDirectoryItAppendsTo(t *testing.T) {
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, WithDurability(DurabilitySync))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertRow(int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	logDir := filepath.Join(dir, walDir)
	next := wal.Path(logDir, db.log.Seq()+1)
	crash(t, db)

	old := fsutil.Barrier
	t.Cleanup(func() { fsutil.Barrier = old })
	fsutil.Barrier = func(f *os.File) error {
		if filepath.Clean(f.Name()) == filepath.Clean(logDir) && allExist(next) {
			return syscall.EIO
		}
		return old(f)
	}
	if db, err := Open(dir, WithDurability(DurabilitySync)); err == nil {
		db.Close()
		t.Fatal("Open succeeded although the log directory failed its barrier")
	}
	fsutil.Barrier = old
	if !allExist(next) {
		t.Fatal("the failed Open did not leave the next log behind; the test needs it")
	}

	got := recordSyncs(t, dir, func() error {
		db, err = Open(dir, WithDurability(DurabilitySync))
		return err
	})
	defer db.Close()
	if !slices.Contains(got, "barrier wal") {
		t.Fatalf("Open issued %q, want the log directory ordered", got)
	}
	got = recordSyncs(t, dir, func() error { return db.InsertRow(int64(2), "y") })
	if want := "full wal/" + filepath.Base(next); !slices.Contains(got, want) {
		t.Fatalf("insert issued %q, want %q", got, want)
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
