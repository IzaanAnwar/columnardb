package columnardb_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/IzaanAnwar/columnardb"
	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
)

var schema = &columnardb.Schema{Columns: []columnardb.Column{{Name: "id", Type: columnardb.Int64}}}

func TestOpen_UnsupportedFormatIsReported(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := columnardb.Create(dir, schema)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(fmt.Sprintf(`{"format":%d}`, manifest.CurrentFormat+1)), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = columnardb.Open(dir)
	if !errors.Is(err, columnardb.ErrUnsupportedFormat) {
		t.Fatalf("open of a manifest in a newer format: %v, want ErrUnsupportedFormat", err)
	}
	if errors.Is(err, columnardb.ErrCorrupt) {
		t.Fatalf("open of a manifest in a newer format: %v reports corruption", err)
	}
}

// A failed log sync leaves the batch's outcome unknown; the handle then
// refuses writes with an error callers can recognise.
func TestInsertBatch_FailedLogSyncIsErrBroken(t *testing.T) {
	dir := t.TempDir()
	db, err := columnardb.Create(dir, schema, columnardb.WithDurability(columnardb.DurabilitySync))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	old := fsutil.Full
	t.Cleanup(func() { fsutil.Full = old })
	fsutil.Full = func(f *os.File) error {
		if filepath.Ext(f.Name()) == ".wal" {
			return syscall.EIO
		}
		return old(f)
	}
	for i := range 2 {
		b := db.NewBatch()
		if err := b.AppendRow(int64(i)); err != nil {
			t.Fatal(err)
		}
		if err := db.InsertBatch(b); !errors.Is(err, columnardb.ErrBroken) {
			t.Fatalf("insert %d after a failed log sync: %v, want ErrBroken", i, err)
		}
	}
}

func TestUnknownColumn_PrefixedOnce(t *testing.T) {
	t.Parallel()
	db, err := columnardb.Create(t.TempDir(), schema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	run := func(q *columnardb.Query) error {
		_, err := q.Run(ctx)
		return err
	}
	runSQL := func(query string) error {
		_, err := db.SQL(ctx, query)
		return err
	}
	unknownField := db.NewBatch()
	unknownField.Column("nope")
	for _, tt := range []struct {
		err  error
		want string
	}{
		{run(db.Query().Select("nope")), `columnardb: unknown column: "nope"`},
		{run(db.Query().OrderBy(columnardb.Asc("nope"))), `columnardb: unknown column: order by "nope"`},
		{run(db.Query().GroupBy("nope")), `columnardb: unknown column: group by "nope"`},
		{run(db.Query().Aggregate(columnardb.Sum("nope"))), `columnardb: unknown column: sum(nope)`},
		{runSQL("SELECT nope FROM t"), `columnardb: unknown column: "nope"`},
		{db.Insert(map[string]any{"nope": 1}), `columnardb: record 0: unknown column: "nope"`},
		{db.InsertBatch(unknownField), `columnardb: unknown column: "nope"`},
		{db.NewBatch().AppendRecord(map[string]any{"nope": 1}), `unknown column: "nope"`},
	} {
		if tt.err == nil || tt.err.Error() != tt.want {
			t.Errorf("err = %v, want %s", tt.err, tt.want)
		}
		if !errors.Is(tt.err, columnardb.ErrUnknownColumn) {
			t.Errorf("%v does not wrap ErrUnknownColumn", tt.err)
		}
	}
}
