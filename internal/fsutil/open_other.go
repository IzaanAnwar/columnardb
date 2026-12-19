//go:build !windows

package fsutil

import "os"

// OpenShared opens a file for reading; another process may rename over it
// or remove it meanwhile.
func OpenShared(path string) (*os.File, error) { return os.Open(path) }
