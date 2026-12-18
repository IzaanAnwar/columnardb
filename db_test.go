package columnardb

import (
	"context"
	"errors"
	"testing"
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
