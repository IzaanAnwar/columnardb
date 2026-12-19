//go:build synctimes && !darwin

package fsutil

import "os"

func timeBarriers(timed func(string, func(*os.File) error) func(*os.File) error) {
	Barrier = timed("barrier", Barrier)
}
