package columnardb

import (
	"context"
	"testing"
)

func TestAddColumn_OldRowsReadNull(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertRow(int64(1), "old"); err != nil {
		t.Fatal(err)
	}
	if err := db.AddColumn(Column{Name: "score", Type: Float64}); err == nil {
		t.Fatal("non-nullable added column accepted")
	}
	if err := db.AddColumn(Column{Name: "score", Type: Float64, Nullable: true}); err != nil {
		t.Fatal(err)
	}
	if err := db.Insert(map[string]any{"id": int64(2), "name": "new", "score": 9.5}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if n := countRows(t, db, IsNull("score")); n != 1 {
		t.Fatalf("old rows with null score = %d, want 1", n)
	}
	res, err := db.Query().Aggregate(Max("score")).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if v := res.Value(0, 0); v != 9.5 {
		t.Fatalf("max(score) = %v, want 9.5", v)
	}
}
