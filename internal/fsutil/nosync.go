//go:build nosync

package fsutil

import "os"

// Built with -tags nosync for bench/loadcost.sh, which measures what
// durability costs a load: every sync returns at once.
func init() {
	Full = func(*os.File) error { return nil }
	Barrier = func(*os.File) error { return nil }
}
