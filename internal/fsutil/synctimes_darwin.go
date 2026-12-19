//go:build synctimes

package fsutil

import "os"

// Barrier falls back to Full off APFS, so only the fcntl itself is timed:
// each sync is logged once, as the kind that ran.
func timeBarriers(timed func(string, func(*os.File) error) func(*os.File) error) {
	BarrierFcntl = timed("barrier", BarrierFcntl)
}
