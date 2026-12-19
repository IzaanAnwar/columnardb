package fsutil

import (
	"os"
	"path/filepath"
	"testing"
)

func TestBarrier_FileAndDirectory(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "f"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString("x"); err != nil {
		t.Fatal(err)
	}
	if err := Barrier(f); err != nil {
		t.Fatalf("barrier on a file: %v", err)
	}
	if err := OrderDir(dir); err != nil {
		t.Fatalf("barrier on a directory: %v", err)
	}
}
