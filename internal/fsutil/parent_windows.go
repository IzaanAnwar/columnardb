//go:build windows

package fsutil

import "path/filepath"

// parentDir is the lexical parent: Windows does not resolve .. in an
// extended \\?\ path, and filepath.Dir keeps that prefix.
func parentDir(dir string) string { return filepath.Dir(dir) }
