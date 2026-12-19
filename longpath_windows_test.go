//go:build windows

package columnardb

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Package os reaches paths past MAX_PATH; so must the datastore's own
// system calls.
func TestOpen_LongPath(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), strings.Repeat("d", 100), strings.Repeat("e", 100), strings.Repeat("f", 100))
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		t.Fatal(err)
	}
	db, err := Create(dir, tinySchema)
	if err != nil {
		t.Fatalf("create at a path of %d characters: %v", len(dir), err)
	}
	if err := db.InsertRow(int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir)
	if err != nil {
		t.Fatalf("open at a path of %d characters: %v", len(dir), err)
	}
	defer db.Close()
	if n := countRows(t, db); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}
