package fsutil

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// Windows refuses to replace or remove a file another handle holds open,
// unless that handle shares delete access.
func TestOpenShared_FileCanBeReplacedAndRemoved(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path, next := filepath.Join(dir, "f"), filepath.Join(dir, "next")
	for p, data := range map[string]string{path: "old", next: "new"} {
		if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	f, err := OpenShared(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := os.Rename(next, path); err != nil {
		t.Fatalf("rename over a file a reader holds: %v", err)
	}
	if data, err := io.ReadAll(f); err != nil || string(data) != "old" {
		t.Fatalf("reader read %q, %v; want the file it opened", data, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove a file a reader holds: %v", err)
	}
}

func TestOpenShared_MissingFile(t *testing.T) {
	t.Parallel()
	if _, err := OpenShared(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("open of a missing file: %v, want ErrNotExist", err)
	}
}
