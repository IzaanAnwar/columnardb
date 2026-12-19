package wal

import (
	"errors"
	"os"
	"strings"
	"testing"
)

// shortFile accepts part of the first write it sees after arm, then fails,
// like a disk that fills up mid-record.
type shortFile struct {
	*os.File
	isArmed bool
}

func (s *shortFile) WriteAt(b []byte, off int64) (int, error) {
	if !s.isArmed {
		return s.File.WriteAt(b, off)
	}
	s.isArmed = false
	n, _ := s.File.WriteAt(b[:len(b)/2], off)
	return n, errors.New("no space left on device")
}

func TestAppend_FailedWriteLeavesNoPartialFrame(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, err := Create(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	sf := &shortFile{File: w.f.(*os.File)}
	w.f = sf
	if err := w.Append([]byte("kept"), false); err != nil {
		t.Fatal(err)
	}
	sf.isArmed = true
	if err := w.Append([]byte("lost to a full disk"), false); err == nil {
		t.Fatal("failed write reported success")
	}
	if err := w.Append([]byte("after the disk recovered"), false); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, _, err := replayAll(Path(dir, 1))
	if err != nil || len(got) != 2 || got[1] != "after the disk recovered" {
		t.Fatalf("Replay = %q, %v; want the record acknowledged after the failure", got, err)
	}
}

// brokenFile fails every write and every attempt to cut a write off.
type brokenFile struct{ *os.File }

func (brokenFile) WriteAt([]byte, int64) (int, error) { return 0, errors.New("input/output error") }
func (brokenFile) Truncate(int64) error               { return errors.New("input/output error") }

// A failed append whose partial record could not be cut off says so.
func TestAppend_FailedCutOffIsReported(t *testing.T) {
	t.Parallel()
	w, err := Create(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	w.f = brokenFile{File: w.f.(*os.File)}
	err = w.Append([]byte("lost"), false)
	if err == nil || !strings.Contains(err.Error(), "cutting it off failed") {
		t.Fatalf("append = %v, want it to report the failed cut-off", err)
	}
	if w.Size() != 0 {
		t.Fatalf("size %d after a failed append, want 0", w.Size())
	}
}
