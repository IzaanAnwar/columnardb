package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/wal"
)

// Directory permissions make a single step of a commit fail without test
// hooks: a directory without write permission takes no new files.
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

// failAfterPublish makes the next commit fail once its manifest is renamed
// into place, at the sync of the manifest's directory. With unsynced that
// sync fails; otherwise the new
// segments are hidden, so the manifest cannot be loaded. restore ends it.
func failAfterPublish(t *testing.T, dir string, unsynced bool) (restore func()) {
	t.Helper()
	old := fsutil.Full
	var hidden []string
	restore = func() {
		fsutil.Full = old
		for _, p := range hidden {
			if err := os.Rename(p+".hidden", p); err != nil {
				t.Fatal(err)
			}
		}
		hidden = nil
	}
	t.Cleanup(func() { fsutil.Full = old })
	fsutil.Full = func(f *os.File) error {
		if filepath.Clean(f.Name()) != filepath.Clean(dir) {
			return old(f)
		}
		if unsynced {
			return syscall.EIO
		}
		segs, _ := filepath.Glob(filepath.Join(dir, segmentsDir, "*.seg"))
		for _, p := range segs {
			if err := os.Rename(p, p+".hidden"); err != nil {
				t.Fatal(err)
			}
			hidden = append(hidden, p)
		}
		return old(f)
	}
	return restore
}

func TestCommit_FailureAfterPublishKeepsFiles(t *testing.T) {
	for _, unsynced := range []bool{true, false} {
		name := map[bool]string{true: "directory sync fails", false: "manifest fails to load"}[unsynced]
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			db, err := Create(dir, tinySchema, Options{})
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 100; i++ {
				if err := insertRow(db, int64(i), "x"); err != nil {
					t.Fatal(err)
				}
			}
			restore := failAfterPublish(t, dir, unsynced)
			flushErr := db.Flush()
			restore()
			if flushErr == nil {
				t.Fatal("flush succeeded although its commit failed after publication")
			}
			if m, _, err := manifest.Load(dir); err != nil || len(m.Segments) != 1 {
				t.Fatalf("manifest after the failure: %v (%v), want the new segment published", m.Segments, err)
			}
			if err := db.Close(); !errors.Is(err, flushErr) {
				t.Fatalf("close of the broken writer: %v, want the commit's error %v", err, flushErr)
			}
			db, err = Open(dir, Options{})
			if err != nil {
				t.Fatalf("reopen after a failed commit: %v", err)
			}
			defer db.Close()
			if n := countRows(t, db); n != 100 {
				t.Fatalf("rows after reopen = %d, want 100", n)
			}
		})
	}
}

// A broken writer still closes its log, so the same process can reopen
// the datastore and remove the log, which Windows refuses while it is open;
// Close reports why the writer broke.
func TestClose_BrokenWriterClosesItsLog(t *testing.T) {
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := insertRow(db, int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	restore := failAfterPublish(t, dir, false)
	flushErr := db.Flush()
	restore()
	if flushErr == nil {
		t.Fatal("flush succeeded although its manifest could not be loaded")
	}
	log := db.log
	retired := wal.Path(filepath.Join(dir, walDir), log.Seq())
	if err := db.Close(); !errors.Is(err, flushErr) {
		t.Errorf("close of a broken writer: %v, want the commit's error %v", err, flushErr)
	}
	if err := log.Sync(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("log after close: %v, want it closed", err)
	}
	db, err = Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen in the same process: %v", err)
	}
	defer db.Close()
	if _, err := os.Stat(retired); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("retired log after reopen: %v, want it removed", err)
	}
	if n := countRows(t, db); n != 1 {
		t.Fatalf("rows after reopen = %d, want 1", n)
	}
}

// Once the manifest may be in place, the log it retired must take no more
// inserts: a reopen would discard them with it.
func TestCommit_ErrorAfterPublishBreaksTheWriter(t *testing.T) {
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := insertRow(db, int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	old := fsutil.Full
	t.Cleanup(func() { fsutil.Full = old })
	fsutil.Full = func(f *os.File) error {
		err := old(f)
		if filepath.Clean(f.Name()) == filepath.Clean(dir) {
			// published: loading the new segment now fails
			segs, _ := filepath.Glob(filepath.Join(dir, segmentsDir, "*.seg"))
			for _, s := range segs {
				_ = os.Remove(s)
			}
		}
		return err
	}
	if err := db.Flush(); err == nil {
		t.Fatal("flush succeeded although its segment could not be loaded")
	}
	fsutil.Full = old
	if err := insertRow(db, int64(2), "y"); err == nil {
		t.Fatal("insert accepted after a commit failed past publication")
	}
}

func TestCommit_FailedLogRotationLosesNoAcknowledgedInsert(t *testing.T) {
	t.Parallel()
	skipWithoutPermissions(t)
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := insertRow(db, int64(1), "before"); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(dir, walDir)
	chmod(t, walPath, 0o500)
	_ = db.Flush()
	chmod(t, walPath, 0o755)
	acknowledged := int64(1)
	if err := insertRow(db, int64(2), "after"); err == nil {
		acknowledged++
	}
	crash(t, db)
	db, err = Open(dir, Options{})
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
	db, err := Create(dir, tinySchema, Options{SegmentRows: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	segs := filepath.Join(dir, segmentsDir)
	chmod(t, segs, 0o500)
	err = insertRow(db, int64(7), "once")
	chmod(t, segs, 0o755)
	if err != nil {
		if err := insertRow(db, int64(7), "once"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, db, idIs(7)); n != 1 {
		t.Fatalf("rows with id 7 = %d, want 1 (an accepted insert reported an error and was retried)", n)
	}
}

// While automatic flushes keep failing, inserts stop once the buffer
// holds four segments' rows, rather than growing it without bound.
func TestInsert_PersistentFlushFailureStopsInserts(t *testing.T) {
	t.Parallel()
	skipWithoutPermissions(t)
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{SegmentRows: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	segs := filepath.Join(dir, segmentsDir)
	chmod(t, segs, 0o500)
	for i := 0; i < 4; i++ {
		if err := insertRow(db, int64(i), "accepted"); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	err = insertRow(db, int64(4), "refused")
	chmod(t, segs, 0o755)
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("insert past four segments' rows: %v, want the flush's error", err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := insertRow(db, int64(4), "after the flush"); err != nil {
		t.Fatalf("insert after a successful flush: %v", err)
	}
	if n := countRows(t, db); n != 5 {
		t.Fatalf("rows = %d, want 5", n)
	}
}

// A log whose sync failed may or may not hold the insert, and a retried
// sync can succeed without having written it (fsyncgate): the writer takes
// nothing more until a reopen reads what the log holds.
// The bound holds for a batch too, not only for the rows already buffered.
func TestInsert_PersistentFlushFailureRefusesALargeBatch(t *testing.T) {
	t.Parallel()
	skipWithoutPermissions(t)
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{SegmentRows: 1, Durability: DurabilityFlush})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	segs := filepath.Join(dir, segmentsDir)
	chmod(t, segs, 0o500)
	defer chmod(t, segs, 0o755)
	if err := insertRow(db, int64(0), "accepted"); err != nil {
		t.Fatal(err)
	}
	var rows [][]any
	for i := 1; i <= 10; i++ {
		rows = append(rows, []any{int64(i), "refused"})
	}
	err = insertRows(db, rows...)
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("a batch past four segments' rows: %v, want the flush's error", err)
	}
	if db.mem.rows != 1 {
		t.Fatalf("buffered rows = %d, want the 1 accepted", db.mem.rows)
	}
}

func TestInsert_FailedLogSyncBreaksTheWriter(t *testing.T) {
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	if err := insertRow(db, int64(1), "synced"); err != nil {
		t.Fatal(err)
	}
	old := fsutil.Full
	t.Cleanup(func() { fsutil.Full = old })
	fsutil.Full = func(f *os.File) error {
		if filepath.Ext(f.Name()) == ".wal" {
			return syscall.EIO
		}
		return old(f)
	}
	failed := insertRow(db, int64(2), "unknown")
	fsutil.Full = old
	if !errors.Is(failed, syscall.EIO) {
		t.Fatalf("insert whose log sync failed: %v, want EIO", failed)
	}
	if err := insertRow(db, int64(3), "refused"); !errors.Is(err, syscall.EIO) {
		t.Fatalf("insert after a failed log sync: %v, want the sync's error", err)
	}
	if err := db.Close(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("close: %v, want the sync's error", err)
	}
	db, err = Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if n := countRows(t, db, idIs(3)); n != 0 {
		t.Fatalf("the refused insert is in the datastore %d times", n)
	}
	if n := countRows(t, db, idIs(1)); n != 1 {
		t.Fatalf("rows with id 1 = %d, want 1", n)
	}
}

// A reader in another process may hold the manifest, a segment or a
// deletion vector open, the way it opens them, while the writer replaces
// or removes it; Windows refuses that unless the reader shares deletion.
func TestCommit_SucceedsWhileReadersHoldFilesOpen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{SegmentRows: 100})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := 0; i < 2; i++ {
		if err := insertRow(db, int64(i), "x"); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := deleteWhere(db, idIs(0)); err != nil {
		t.Fatal(err)
	}
	held := []string{filepath.Join(dir, manifest.FileName)}
	for _, s := range db.man.Segments {
		held = append(held, filepath.Join(dir, s.File))
		if s.DeleteFile != "" {
			held = append(held, filepath.Join(dir, s.DeleteFile))
		}
	}
	for _, p := range held {
		f, err := fsutil.OpenShared(p)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
	}
	if err := insertRow(db, int64(2), "x"); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatalf("flush while a reader holds the manifest: %v", err)
	}
	if _, err := db.Compact(ctx); err != nil {
		t.Fatalf("compaction while a reader holds its inputs: %v", err)
	}
	// Windows may keep a removed file pending deletion while a handle to it
	// is open; either way it can no longer be opened.
	for _, p := range held[1:] {
		if _, err := os.Stat(p); err == nil {
			t.Errorf("%s survived the compaction that made it obsolete", p)
		}
	}
}

// A directory that cannot be opened for reading cannot be synced, like one
// whose file system does not support it: Create still works under it.
func TestCreate_UnderAnExecuteOnlyParent(t *testing.T) {
	t.Parallel()
	skipWithoutPermissions(t)
	parent := filepath.Join(t.TempDir(), "parent")
	if err := os.Mkdir(parent, 0o755); err != nil {
		t.Fatal(err)
	}
	chmod(t, parent, 0o311)
	t.Cleanup(func() { chmod(t, parent, 0o755) })
	dir := filepath.Join(parent, "db")
	db, err := Create(dir, tinySchema, Options{})
	if err != nil {
		t.Fatalf("create under an execute-only parent: %v", err)
	}
	if err := insertRow(db, int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if n := countRows(t, db); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

// Inside the datastore a directory that cannot be opened for its sync is
// a failure: counting it as unsupported let a commit retire the log before
// the segment's directory entry was ordered ahead of the manifest.
func TestCommit_UnreadableSegmentsDirectoryFailsTheFlush(t *testing.T) {
	t.Parallel()
	skipWithoutPermissions(t)
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := insertRow(db, int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	logPath := wal.Path(filepath.Join(dir, walDir), db.log.Seq())
	segs := filepath.Join(dir, segmentsDir)
	chmod(t, segs, 0o311)
	err = db.Flush()
	chmod(t, segs, 0o755)
	if err == nil {
		t.Fatal("flush succeeded although the segments directory could not be synced")
	}
	if !allExist(logPath) {
		t.Fatal("the failed flush removed the log holding its rows")
	}
}

func TestInsertBatch_RejectsBatchFromAnotherLayout(t *testing.T) {
	t.Parallel()
	ab := &schema.Schema{Columns: []schema.Column{{Name: "a", Type: schema.TypeInt64}, {Name: "b", Type: schema.TypeInt64}}}
	ba := &schema.Schema{Columns: []schema.Column{{Name: "b", Type: schema.TypeInt64}, {Name: "a", Type: schema.TypeInt64}}}
	first, err := Create(t.TempDir(), ab, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := Create(t.TempDir(), ba, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	s := first.Schema()
	vecs, err := vectorsOf(s, []any{int64(1), int64(2)})
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Insert(s, vecs); err == nil {
		t.Fatal("a batch laid out as (a, b) was inserted into a datastore laid out as (b, a)")
	}
}

// Create takes over a directory only if it is empty or holds no more than
// a failed Create could have left there.
func TestCreate_RefusesARootHoldingOtherFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("mine"), 0o644); err != nil {
		t.Fatal(err)
	}
	if db, err := Create(dir, tinySchema, Options{}); err == nil {
		db.Close()
		t.Fatal("Create took over a directory holding notes.txt")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if !slices.Equal(names, []string{"notes.txt"}) {
		t.Fatalf("the refused Create left %q, want only notes.txt", names)
	}

	retry := t.TempDir()
	for _, d := range []string{segmentsDir, walDir} {
		if err := os.Mkdir(filepath.Join(retry, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{lockFile, "." + manifest.FileName + ".tmp-123"} {
		if err := os.WriteFile(filepath.Join(retry, f), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	db, err := Create(retry, tinySchema, Options{})
	if err != nil {
		t.Fatalf("Create over what a failed Create left: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreate_LeavesForeignFilesAlone(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	notes := filepath.Join(dir, segmentsDir, "notes.tmp")
	if err := os.MkdirAll(filepath.Dir(notes), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(notes, []byte("mine"), 0o644); err != nil {
		t.Fatal(err)
	}
	if db, err := Create(dir, tinySchema, Options{}); err == nil {
		_ = db.Close()
	}
	if _, err := os.Stat(notes); err != nil {
		t.Fatalf("Create removed a file it did not write: %v", err)
	}
}

// pausingContext blocks the first Err call until released, which holds a
// compaction between reading its inputs and writing its outputs.
type pausingContext struct {
	context.Context
	reached, release chan struct{}
	once             sync.Once
}

func (c *pausingContext) Err() error {
	c.once.Do(func() {
		close(c.reached)
		<-c.release
	})
	return nil
}

func TestCompact_CloseDuringCompactionLeavesTheNextWriterAlone(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{SegmentRows: 100})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := insertRow(db, int64(i), "small"); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	ctx := &pausingContext{Context: context.Background(), reached: make(chan struct{}), release: make(chan struct{})}
	compacted := make(chan struct{})
	go func() {
		defer close(compacted)
		_, _ = db.Compact(ctx)
	}()
	<-ctx.reached
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = db.Close()
	}()
	select {
	case <-closed:
		next, err := Open(dir, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if err := insertRow(next, int64(99), "next writer"); err != nil {
			t.Fatal(err)
		}
		if err := next.Flush(); err != nil {
			t.Fatal(err)
		}
		close(ctx.release)
		<-compacted
		crash(t, next)
	case <-time.After(200 * time.Millisecond):
		close(ctx.release)
		<-closed
		<-compacted
	}
	db, err = Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db.Close()
	if err := db.Verify(context.Background()); err != nil {
		t.Fatalf("verify: %v", err)
	}
}

// A Close that finds another under way waits for it: until then the
// writer lock is still held.
func TestClose_ConcurrentCloseWaitsForTheFirst(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, Options{SegmentRows: 100})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := insertRow(db, int64(i), "small"); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	ctx := &pausingContext{Context: context.Background(), reached: make(chan struct{}), release: make(chan struct{})}
	compacted := make(chan struct{})
	go func() {
		defer close(compacted)
		_, _ = db.Compact(ctx)
	}()
	<-ctx.reached
	first := make(chan error, 1)
	go func() { first <- db.Close() }()
	for !db.isClosing.Load() {
		runtime.Gosched()
	}
	// Should the second Close not wait, it returns well before this.
	time.AfterFunc(50*time.Millisecond, func() { close(ctx.release) })
	if err := db.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	next, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("open after the second close returned: %v", err)
	}
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-first; err != nil {
		t.Fatalf("first close: %v", err)
	}
	<-compacted
}
