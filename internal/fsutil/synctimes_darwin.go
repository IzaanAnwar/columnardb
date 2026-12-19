//go:build synctimes

package fsutil

import "os"

// Barrier falls back to Full off APFS, so only the fcntl itself is timed:
// each sync is logged as the kind that ran, and a failed fcntl is logged
// with its error before the full sync it falls back to.
func timeBarriers(timed func(string, func(*os.File) error) func(*os.File) error) {
	BarrierFcntl = timed("barrier", BarrierFcntl)
}
