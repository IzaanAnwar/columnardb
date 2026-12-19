//go:build windows

package engine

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
	db, err := Create(dir, tinySchema, Options{})
	if err != nil {
		t.Fatalf("create at a path of %d characters: %v", len(dir), err)
	}
	if err := insertRow(db, int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir, Options{})
	if err != nil {
		t.Fatalf("open at a path of %d characters: %v", len(dir), err)
	}
	defer db.Close()
	if n := countRows(t, db); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

// Windows does not resolve .. in an extended path, so Create finds the
// parent it syncs lexically there.
func TestCreate_ExtendedPath(t *testing.T) {
	t.Parallel()
	base, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := `\\?\` + filepath.Join(base, "db")
	db, err := Create(dir, tinySchema, Options{})
	if err != nil {
		t.Fatalf("create at %s: %v", dir, err)
	}
	if err := insertRow(db, int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(dir, Options{})
	if err != nil {
		t.Fatalf("open at %s: %v", dir, err)
	}
	defer db.Close()
	if n := countRows(t, db); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}
