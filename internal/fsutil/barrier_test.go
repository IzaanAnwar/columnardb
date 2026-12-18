package fsutil

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestBarrierSpans(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if !BarrierSpans(dir, sub) {
		t.Error("two directories of one temporary directory do not share a device")
	}
	if runtime.GOOS != "darwin" {
		return
	}
	if BarrierSpans(dir, "/dev") {
		t.Error("a temporary directory and /dev share a device")
	}
	if BarrierSpans(dir, filepath.Join(dir, "missing")) {
		t.Error("a missing path counts as the same device")
	}
}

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
