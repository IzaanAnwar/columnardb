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
