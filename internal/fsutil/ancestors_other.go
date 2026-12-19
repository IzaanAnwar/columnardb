//go:build !windows

package fsutil

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// SyncAncestors syncs every directory above dir, up to the file system
// root, so that the entries leading to dir survive a crash whichever of
// them a caller created, now or in an earlier attempt that failed. The
// kernel walks dir/.., dir/../.. and so on, so each is the physical parent
// of the last whatever links or working directory dir was reached through.
// A directory it may not open is skipped, like one whose file system
// cannot sync directories; any other error is returned. It is meant for
// the directories a datastore is created in, which it does not own.
func SyncAncestors(dir string) error {
	up := string(filepath.Separator) + ".."
	var prev os.FileInfo
	for p := dir + up; ; p += up {
		info, err := os.Stat(p)
		if errors.Is(err, os.ErrPermission) {
			// Nothing above a directory we may not search can be reached.
			return nil
		}
		if err != nil {
			return fmt.Errorf("stat dir for sync: %w", err)
		}
		if prev != nil && os.SameFile(info, prev) {
			return nil
		}
		prev = info
		f, err := os.Open(p)
		if errors.Is(err, os.ErrPermission) {
			continue
		}
		if err != nil {
			return fmt.Errorf("open dir for sync: %w", err)
		}
		_, err = syncOpenDir(f, Full)
		_ = f.Close()
		if err != nil {
			return err
		}
	}
}
