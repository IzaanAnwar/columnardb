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

// SyncFile makes the writes to the file at path durable, whoever made
// them. It opens the file for writing: Windows flushes no read-only handle.
func SyncFile(path string) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open for sync: %w", err)
	}
	err = Full(f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("sync %s: %w", path, err)
	}
	return nil
}

// SyncDir fsyncs a directory so that entries created, renamed or removed
// in it survive a crash. It reports whether the directory was synced: a
// Unix file system that cannot sync directories is no error, but leaves
// nothing safe to remove on the strength of those entries.
func SyncDir(dir string) (synced bool, err error) { return syncDir(dir, Full) }

// MkdirAll is os.MkdirAll that syncs the parent of each directory it
// creates, so the new directories survive a crash. If a step fails, it
// removes the directories it created, deepest first, so that a retry
// creates and syncs them again.
func MkdirAll(dir string, perm os.FileMode) (err error) {
	var missing []string
	for d := filepath.Clean(dir); ; {
		info, err := os.Stat(d)
		if err == nil {
			if !info.IsDir() {
				return fmt.Errorf("mkdir %s: not a directory", d)
			}
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		missing = append(missing, d)
		parent := filepath.Dir(d)
		if parent == d {
			break
		}
		d = parent
	}
	var created []string
	defer func() {
		if err != nil {
			for i := len(created) - 1; i >= 0; i-- {
				err = errors.Join(err, os.Remove(created[i]))
			}
		}
	}()
	for i := len(missing) - 1; i >= 0; i-- {
		d := missing[i]
		if err := os.Mkdir(d, perm); err != nil {
			if errors.Is(err, os.ErrExist) {
				continue
			}
			return err
		}
		created = append(created, d)
		if _, err := SyncDir(filepath.Dir(d)); err != nil {
			return err
		}
	}
	return nil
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
