//go:build synctimes

package fsutil

import (
	"fmt"
	"os"
	"sync"
	"time"
)

// Built with -tags synctimes for bench/run.sh: every sync appends
// "start_ns path ns err kind" (tab-separated) to $COLUMNARDB_SYNC_LOG.
func init() {
	p := os.Getenv("COLUMNARDB_SYNC_LOG")
	if p == "" {
		return
	}
	log, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		panic(fmt.Sprintf("open sync log: %v", err))
	}
	var mu sync.Mutex
	timed := func(kind string, sync func(*os.File) error) func(*os.File) error {
		return func(f *os.File) error {
			start := time.Now()
			err := sync(f)
			d := time.Since(start)
			mu.Lock()
			fmt.Fprintf(log, "%d\t%s\t%d\t%v\t%s\n", start.UnixNano(), f.Name(), d.Nanoseconds(), err, kind)
			mu.Unlock()
			return err
		}
	}
	Full = timed("full", Full)
	timeBarriers(timed)
}
