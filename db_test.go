package columnardb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/manifest"
)

var tinySchema = &Schema{Version: 1, Columns: []Column{
	{Name: "id", Type: Int64},
	{Name: "name", Type: String, Nullable: true},
}}

func countRows(t *testing.T, db *DB, filters ...Expr) int64 {
	t.Helper()
	n, err := db.Query().Where(filters...).Count(context.Background())
	if err != nil {
		t.Fatalf("Count: %v", err)
	}
	return n
}

func TestCreate_Errors(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); !errors.Is(err, ErrLocked) {
		t.Errorf("second writer: err = %v, want ErrLocked", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Create(dir, tinySchema); !errors.Is(err, ErrExists) {
		t.Errorf("create twice: err = %v, want ErrExists", err)
	}
	if _, err := Open(t.TempDir()); !errors.Is(err, ErrNotFound) {
		t.Errorf("open empty dir: err = %v, want ErrNotFound", err)
	}
	bad := &Schema{Version: 1, Columns: []Column{{Name: "1x", Type: Int64}}}
	if _, err := Create(t.TempDir(), bad); err == nil {
		t.Error("invalid column name accepted")
	}
}

func TestDB_PersistsAcrossReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema, WithSegmentRows(100))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 250; i++ {
		if err := db.InsertRow(int64(i), "n"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.InsertRow(int64(1), "x"); !errors.Is(err, ErrClosed) {
		t.Errorf("insert after close: err = %v, want ErrClosed", err)
	}
	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if n := countRows(t, db); n != 250 {
		t.Fatalf("rows after reopen = %d, want 250", n)
	}
}

func TestInsert_RejectsBadRows(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tests := []struct {
		name string
		row  map[string]any
	}{
		{name: "null in non-nullable column", row: map[string]any{"name": "a"}},
		{name: "wrong type", row: map[string]any{"id": "seven"}},
		{name: "unknown column", row: map[string]any{"id": int64(1), "nope": 1}},
	}
	for _, tt := range tests {
		if err := db.Insert(tt.row); err == nil {
			t.Errorf("%s: accepted", tt.name)
		}
	}
	if n := countRows(t, db); n != 0 {
		t.Fatalf("rejected rows were stored: %d", n)
	}
}

func TestBatch_TypedColumns(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	b := db.NewBatch()
	b.Column("id").Int64(1, 2, 3)
	b.Column("name").String("a").Null(1).String("c")
	if err := db.InsertBatch(b); err != nil {
		t.Fatal(err)
	}
	b.Reset()
	b.Column("id").Int64(4)
	if err := db.InsertBatch(b); err == nil {
		t.Fatal("ragged batch accepted")
	}
	b.Reset()
	b.Column("id").String("x")
	if err := db.InsertBatch(b); err == nil {
		t.Fatal("wrongly typed append accepted")
	}
	if n := countRows(t, db, IsNull("name")); n != 1 {
		t.Fatalf("null names = %d, want 1", n)
	}
}

func TestReadOnly_SeesCommittedWrites(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	r, err := Open(dir, ReadOnly())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err := w.InsertRow(int64(1), "a"); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, r); n != 0 {
		t.Fatalf("reader saw unflushed rows: %d", n)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, r); n != 1 {
		t.Fatalf("reader rows after flush = %d, want 1", n)
	}
	if _, err := w.Delete(context.Background(), Eq("id", 1)); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, r); n != 0 {
		t.Fatalf("reader rows after delete = %d, want 0", n)
	}
	if err := r.InsertRow(int64(2), "b"); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("read-only insert: err = %v", err)
	}
}

// The writer may remove a segment between a reader's load of the manifest
// and its opening of that segment; the manifest has moved on by then.
func TestReadOnly_OpenRetriesWhenTheWriterRemovesASegment(t *testing.T) {
	dir := t.TempDir()
	w, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for i := 0; i < 3; i++ {
		if err := w.InsertRow(int64(i), "x"); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	old := loadManifest
	t.Cleanup(func() { loadManifest = old })
	loadManifest = func(dir string) (*manifest.Manifest, os.FileInfo, error) {
		loadManifest = old
		m, info, err := old(dir)
		if _, err := w.Compact(context.Background()); err != nil {
			t.Fatal(err)
		}
		return m, info, err
	}
	r, err := Open(dir, ReadOnly())
	if err != nil {
		t.Fatalf("read-only open during a compaction: %v", err)
	}
	defer r.Close()
	if n := countRows(t, r); n != 3 {
		t.Fatalf("rows = %d, want 3", n)
	}
}

// Windows may leave a removed segment pending deletion, so opening it
// fails with access denied rather than not found: any failure to open a
// segment is retried once the manifest has moved on, and only then.
func TestReadOnly_OpenRetriesAnyErrorOnceTheManifestMoves(t *testing.T) {
	for _, moved := range []bool{true, false} {
		t.Run(map[bool]string{true: "manifest moved", false: "manifest unchanged"}[moved], func(t *testing.T) {
			dir := t.TempDir()
			w, err := Create(dir, tinySchema)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			for i := 0; i < 3; i++ {
				if err := w.InsertRow(int64(i), "x"); err != nil {
					t.Fatal(err)
				}
				if err := w.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			first := filepath.Join(dir, manifest.SegmentFile(1))
			old := loadManifest
			t.Cleanup(func() { loadManifest = old })
			loadManifest = func(dir string) (*manifest.Manifest, os.FileInfo, error) {
				loadManifest = old
				m, info, err := old(dir)
				if moved {
					if _, err := w.Compact(context.Background()); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Remove(first); err != nil {
					t.Fatal(err)
				}
				// a segment that is there but cannot be opened
				if err := os.Mkdir(first, 0o755); err != nil {
					t.Fatal(err)
				}
				return m, info, err
			}
			r, err := Open(dir, ReadOnly())
			if !moved {
				if err == nil {
					r.Close()
					t.Fatal("read-only open succeeded with a segment it cannot open")
				}
				return
			}
			if err != nil {
				t.Fatalf("read-only open during a compaction: %v", err)
			}
			defer r.Close()
			if n := countRows(t, r); n != 3 {
				t.Fatalf("rows = %d, want 3", n)
			}
		})
	}
}

func TestBatch_BuildersSurviveReset(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	b := db.NewBatch()
	ids, names := b.Column("id"), b.Column("name")
	for round := 0; round < 3; round++ {
		for i := 0; i < 10; i++ {
			ids.Int64(int64(round*10 + i))
			names.String("x")
		}
		if err := db.InsertBatch(b); err != nil {
			t.Fatal(err)
		}
		b.Reset()
	}
	if n := countRows(t, db); n != 30 {
		t.Fatalf("rows = %d, want 30", n)
	}
}

// A batch reused after Reset, and a buffer reused after each full flush,
// leave every inserted row as it was inserted, including nulls.
func TestInsertBatch_ReusedMemoryKeepsRows(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), tinySchema, WithSegmentRows(64))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	b := db.NewBatch()
	ids, names := b.Column("id"), b.Column("name")
	want := map[int64]any{}
	next := int64(0)
	for round := range 40 {
		for range 1 + round*7%50 {
			ids.Int64(next)
			if next%3 == 0 {
				names.Null(1)
				want[next] = nil
			} else {
				name := fmt.Sprintf("n%d", next)
				names.String(name)
				want[next] = name
			}
			next++
		}
		if err := db.InsertBatch(b); err != nil {
			t.Fatal(err)
		}
		b.Reset()
	}
	res, err := db.SQL(context.Background(), "SELECT id, name FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if res.Len() != len(want) {
		t.Fatalf("got %d rows, want %d", res.Len(), len(want))
	}
	for i := range res.Len() {
		id, _ := res.Int64(i, 0)
		if got := res.Value(i, 1); got != want[id] {
			t.Fatalf("row with id %d has name %v, want %v", id, got, want[id])
		}
	}
}
