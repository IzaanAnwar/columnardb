//go:build windows

package fsutil

import (
	"path/filepath"
	"strings"
)

// parentDir is the lexical parent of the absolute path: Windows does not
// resolve .. in an extended \\?\ path, which filepath.Dir keeps intact,
// and filepath.Dir of . or .. alone is ".".
func parentDir(dir string) string {
	if strings.HasPrefix(dir, `\\?\`) {
		return filepath.Dir(dir)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return filepath.Dir(dir)
	}
	return filepath.Dir(abs)
}
