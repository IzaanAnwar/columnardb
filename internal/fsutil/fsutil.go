// Package fsutil holds the file system steps that make a write durable.
package fsutil

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// ErrUnsynced means a file was renamed into place but its directory could
// not be synced: the new file may or may not survive a crash.
var ErrUnsynced = errors.New("renamed into place, directory sync failed")

// Full makes a file's writes durable. Barrier only keeps them ahead of any
// write issued after it, which is cheaper on darwin and a full sync
// elsewhere; a later Full on the same device makes them durable too. Tests
// swap both to count them.
var (
	Full    = (*os.File).Sync
	Barrier = barrier
)

// SyncDir fsyncs a directory so that entries created, renamed or removed
// in it survive a crash.
func SyncDir(dir string) error { return syncDir(dir, Full) }

// OrderDir puts a barrier after the entries created, renamed or removed in
// a directory: they reach the disk before any later write, and are durable
// once a later SyncDir or Full on the same device returns.
func OrderDir(dir string) error { return syncDir(dir, Barrier) }

func syncDir(dir string, sync func(*os.File) error) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open dir for sync: %w", err)
	}
	defer d.Close()
	if err := sync(d); err != nil && !isUnsupported(err) {
		return fmt.Errorf("sync dir: %w", err)
	}
	return nil
}

// WriteFileAtomic writes data to path so that a reader sees either the old
// file or the complete new one, and makes it durable: it writes a temporary
// file, puts a barrier after it, renames it over path and fsyncs the
// directory.
func WriteFileAtomic(path string, data []byte) error {
	return writeFile(path, data, SyncDir)
}

// WriteFileOrdered is WriteFileAtomic with a barrier in place of the final
// directory fsync: the file reaches the disk before any later write, and is
// durable once a later SyncDir or Full on the same device returns.
func WriteFileOrdered(path string, data []byte) error {
	return writeFile(path, data, OrderDir)
}

func writeFile(path string, data []byte, syncDir func(string) error) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	name := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(name)
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := Barrier(tmp); err != nil {
		_ = tmp.Close()
		_ = os.Remove(name)
		return fmt.Errorf("sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(name)
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := os.Rename(name, path); err != nil {
		_ = os.Remove(name)
		return fmt.Errorf("rename into place: %w", err)
	}
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("%w: %w", ErrUnsynced, err)
	}
	return nil
}
