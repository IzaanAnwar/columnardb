package columnardb_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/IzaanAnwar/columnardb"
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
