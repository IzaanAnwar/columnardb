package columnardb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/wal"
)

// crash abandons a DB the way a killed process would: no flush, and the
// kernel releasing its lock and files. Windows would otherwise refuse to
// remove a log the abandoned DB still holds.
func crash(t *testing.T, db *DB) {
	t.Helper()
	db.mu.Lock()
	db.isClosed = true
	db.closed = make(chan struct{})
	close(db.closed)
	db.releaseSegments()
	if db.log != nil {
		_ = db.log.Close()
	}
	_ = db.lock.Unlock()
	db.mu.Unlock()
}

func TestRecover_ReplaysLog(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, WithSegmentRows(1000))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1500; i++ {
		if err := db.InsertRow(int64(i), "x"); err != nil {
			t.Fatal(err)
		}
	}
	crash(t, db)
	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if n := countRows(t, db); n != 1500 {
		t.Fatalf("rows after crash = %d, want 1500", n)
	}
	if n := countRows(t, db, Ge("id", 1000)); n != 500 {
		t.Fatalf("replayed rows = %d, want 500", n)
	}
}

func TestRecover_DropsTornTailAndOrphans(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertRow(int64(1), "a"); err != nil {
		t.Fatal(err)
	}
	if err := db.InsertRow(int64(2), "b"); err != nil {
		t.Fatal(err)
	}
	logPath := wal.Path(filepath.Join(dir, walDir), db.log.Seq())
	crash(t, db)

	info, err := os.Stat(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(logPath, info.Size()-3); err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join(dir, segmentsDir, "000000000099.seg")
	if err := os.WriteFile(orphan, []byte("half written"), 0o644); err != nil {
		t.Fatal(err)
	}

	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, db); n != 1 {
		t.Fatalf("rows = %d, want 1 (torn second record dropped)", n)
	}
	if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphan segment not removed: %v", err)
	}
	if err := db.InsertRow(int64(3), "c"); err != nil {
		t.Fatal(err)
	}
	crash(t, db)
	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if n := countRows(t, db); n != 2 {
		t.Fatalf("rows after second crash = %d, want 2", n)
	}
}

func TestOpen_DetectsCorruptSegment(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		if err := db.InsertRow(int64(i*7), "name"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, manifest.SegmentFile(1))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[20] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Query().Where(Gt("id", 10)).Count(context.Background())
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("query over corrupt data: err = %v, want ErrCorrupt", err)
	}
}

// A first flush would publish segment id 0, which the next Open rejects.
func TestOpen_RejectsNextSegmentIDZero(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	m, _, err := manifest.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	m.NextSegmentID = 0
	if _, err := manifest.Save(dir, m); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir)
	if err == nil {
		db.Close()
	}
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("open: %v, want ErrCorrupt", err)
	}
}

// A flush keeps a log that holds none of the flushed rows: rows replayed
// from earlier logs, or inserted without a log, are retired by the
// manifest alone, and the empty log goes on taking inserts.
func TestRecover_FlushKeepsAnEmptyLog(t *testing.T) {
	t.Parallel()
	insert := func(t *testing.T, db *DB, from, n int) {
		t.Helper()
		for i := from; i < from+n; i++ {
			if err := db.InsertRow(int64(i), "x"); err != nil {
				t.Fatal(err)
			}
		}
	}
	reopen := func(t *testing.T, dir string, want int64, opts ...Option) *DB {
		t.Helper()
		db, err := Open(dir, opts...)
		if err != nil {
			t.Fatal(err)
		}
		if n := countRows(t, db); n != want {
			t.Fatalf("rows after reopening = %d, want %d", n, want)
		}
		return db
	}
	t.Run("unlogged inserts, then logged ones", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		db, err := Create(dir, tinySchema, WithSegmentRows(100), WithDurability(DurabilityFlush))
		if err != nil {
			t.Fatal(err)
		}
		insert(t, db, 0, 250)
		crash(t, db)
		db = reopen(t, dir, 200)
		insert(t, db, 1000, 30)
		crash(t, db)
		db = reopen(t, dir, 230)
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("rows replayed from a log before an empty one", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		db, err := Create(dir, tinySchema, WithDurability(DurabilitySync))
		if err != nil {
			t.Fatal(err)
		}
		insert(t, db, 0, 30)
		seq := db.log.Seq()
		crash(t, db)
		// A crash between creating the next log and committing the
		// manifest leaves an empty log after the one holding the rows.
		empty, err := wal.Create(filepath.Join(dir, walDir), seq+1)
		if err != nil {
			t.Fatal(err)
		}
		_ = empty.Close()
		db = reopen(t, dir, 30)
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		insert(t, db, 100, 5)
		crash(t, db)
		db = reopen(t, dir, 35)
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestOpen_RejectsSegmentOfAnotherType(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if err := db.InsertRow(int64(i), "name"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, manifest.FileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data = bytes.Replace(data, []byte(`"type": "int64"`), []byte(`"type": "float64"`), 1)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir)
	if err == nil {
		defer db.Close()
		err = func() (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("panic: %v", r)
				}
			}()
			_, err = db.Query().Aggregate(Sum("id")).Run(context.Background())
			return err
		}()
	}
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("int segment under a float schema: err = %v, want ErrCorrupt", err)
	}
}
