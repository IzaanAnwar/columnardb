package columnardb_test

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/IzaanAnwar/columnardb"
	"github.com/IzaanAnwar/columnardb/internal/fsutil"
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
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(`{"format":2}`), 0o644); err != nil {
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
