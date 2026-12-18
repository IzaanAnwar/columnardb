//go:build unix

// Command fsyncprobe measures how many small appends per second survive
// each kind of sync on the file system that holds the given path, the
// ceiling for any engine that syncs once per commit.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"syscall"
	"time"
)

type result struct {
	Sync   string  `json:"sync"`
	Syncs  int     `json:"syncs"`
	PerSec float64 `json:"per_sec"`
	MSEach float64 `json:"ms_each"`
}

func main() {
	path := flag.String("path", "", "scratch file to create, write and remove")
	n := flag.Int("n", 500, "write-and-sync rounds per sync kind")
	flag.Parse()
	if err := run(*path, *n); err != nil {
		fmt.Fprintln(os.Stderr, "fsyncprobe:", err)
		os.Exit(1)
	}
}

func run(path string, n int) (err error) {
	if path == "" || n <= 0 {
		return errors.New("need -path and a positive -n")
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, f.Close(), os.Remove(path))
	}()
	syncs := []struct {
		name string
		sync func() error
	}{
		// On macOS, Go's File.Sync issues F_FULLFSYNC, which waits for the
		// drive's write cache; fsync(2) returns before that.
		{"Go File.Sync (F_FULLFSYNC on macOS)", f.Sync},
		{"fsync(2)", func() error { return syscall.Fsync(int(f.Fd())) }},
	}
	enc := json.NewEncoder(os.Stdout)
	rec := make([]byte, 64)
	for _, s := range syncs {
		start := time.Now()
		for range n {
			if _, err := f.Write(rec); err != nil {
				return fmt.Errorf("write: %w", err)
			}
			if err := s.sync(); err != nil {
				return fmt.Errorf("%s: %w", s.name, err)
			}
		}
		d := time.Since(start)
		if err := enc.Encode(result{Sync: s.name, Syncs: n, PerSec: float64(n) / d.Seconds(), MSEach: float64(d.Microseconds()) / 1000 / float64(n)}); err != nil {
			return err
		}
	}
	return nil
}
