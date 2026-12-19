//go:build windows

package fsutil

import (
	"os"
	"path/filepath"
	"syscall"
)

// OpenShared opens a file for reading. Unlike os.Open it lets another
// process rename over the file or remove it meanwhile, as Unix does: the
// writer replaces and removes files that readers may hold open.
func OpenShared(path string) (*os.File, error) {
	p, err := syscall.UTF16PtrFromString(extendedPath(path))
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	const share = syscall.FILE_SHARE_READ | syscall.FILE_SHARE_WRITE | syscall.FILE_SHARE_DELETE
	h, err := syscall.CreateFile(p, syscall.GENERIC_READ, share, nil, syscall.OPEN_EXISTING, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(h), path), nil
}

// rename replaces with POSIX semantics, as os.Root does on Windows and
// os.Rename does not: a target another handle holds open, sharing delete
// access, is then replaced instead of making the rename fail.
func rename(from, to string) error {
	dir := filepath.Dir(to)
	if filepath.Dir(from) != dir {
		return os.Rename(from, to)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return root.Rename(filepath.Base(from), filepath.Base(to))
}
