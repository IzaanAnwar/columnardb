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
	// Rename renames a file, replacing any at the new path even while a
	// reader holds that open with OpenShared. Tests swap it to see where it
	// falls among syncs.
	Rename = rename
)

// SyncDir fsyncs a directory so that entries created, renamed or removed
// in it survive a crash. It reports whether the directory was synced: a
// Unix file system that cannot sync directories is no error, but leaves
// nothing safe to remove on the strength of those entries. A directory it
// may not open is an error: see SyncAncestors for those a datastore is
// created in.
func SyncDir(dir string) (synced bool, err error) { return syncDir(dir, Full) }

// SyncParent syncs the directory holding dir, so that dir's entry there
// survives a crash. It is meant for the directory a datastore is created
// in, which the datastore does not own: one it may not open for reading,
// such as an execute-only directory, cannot be synced and is skipped, like
// one whose file system cannot sync directories. Any other error is
// returned. The kernel resolves dir/.., so the parent synced is the one
// that holds dir's entry whatever links dir was reached through.
func SyncParent(dir string) error {
	f, err := os.Open(dir + string(filepath.Separator) + "..")
	if errors.Is(err, os.ErrPermission) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open dir for sync: %w", err)
	}
	defer f.Close()
	_, err = syncOpenDir(f, Full)
	return err
}

// OrderDir puts a barrier after the entries created, renamed or removed in
// a directory: they reach the disk before any later write, and are durable
// once a later SyncDir or Full on the same device returns.
func OrderDir(dir string) error {
	_, err := syncDir(dir, Barrier)
	return err
}

func syncDir(dir string, sync func(*os.File) error) (bool, error) {
	d, err := os.Open(dir)
	if err != nil {
		return false, fmt.Errorf("open dir for sync: %w", err)
	}
	defer d.Close()
	return syncOpenDir(d, sync)
}

func syncOpenDir(d *os.File, sync func(*os.File) error) (bool, error) {
	if err := sync(d); err != nil {
		if !isUnsupported(err) {
			return false, fmt.Errorf("sync dir: %w", err)
		}
		return unsupportedCountsAsSynced, nil
	}
	return true, nil
}

// WriteFileAtomic writes data to path so that a reader sees either the old
// file or the complete new one, and makes it durable: it writes a temporary
// file, puts a barrier after it, renames it over path and fsyncs the
// directory. It reports whether the directory was synced, as SyncDir does.
func WriteFileAtomic(path string, data []byte) (synced bool, err error) {
	return writeFile(path, data, SyncDir)
}

// WriteFileOrdered is WriteFileAtomic with a barrier in place of the final
// directory fsync: the file reaches the disk before any later write, and is
// durable once a later SyncDir or Full on the same device returns.
func WriteFileOrdered(path string, data []byte) error {
	_, err := writeFile(path, data, func(dir string) (bool, error) { return false, OrderDir(dir) })
	return err
}

func writeFile(path string, data []byte, syncParent func(string) (bool, error)) (bool, error) {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return false, fmt.Errorf("create temp file: %w", err)
	}
	name := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(name)
		return false, fmt.Errorf("write temp file: %w", err)
	}
	if err := Barrier(tmp); err != nil {
		_ = tmp.Close()
		_ = os.Remove(name)
		return false, fmt.Errorf("sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(name)
		return false, fmt.Errorf("close temp file: %w", err)
	}
	if err := Rename(name, path); err != nil {
		_ = os.Remove(name)
		return false, fmt.Errorf("rename into place: %w", err)
	}
	synced, err := syncParent(dir)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrUnsynced, err)
	}
	return synced, nil
}
