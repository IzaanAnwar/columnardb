package engine

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/manifest"
)

// The writer may remove a segment between a reader's load of the manifest
// and its opening of that segment; the manifest has moved on by then.
func TestReadOnly_OpenRetriesWhenTheWriterRemovesASegment(t *testing.T) {
	dir := t.TempDir()
	w, err := Create(dir, tinySchema, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for i := 0; i < 3; i++ {
		if err := insertRow(w, int64(i), "x"); err != nil {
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
	r, err := Open(dir, Options{ReadOnly: true})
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
			w, err := Create(dir, tinySchema, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			for i := 0; i < 3; i++ {
				if err := insertRow(w, int64(i), "x"); err != nil {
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
			r, err := Open(dir, Options{ReadOnly: true})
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
