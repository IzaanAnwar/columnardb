package columnardb

import (
	"fmt"
	"runtime"

	"github.com/IzaanAnwar/columnardb/internal/engine"
)

// Durability says when an inserted row survives a crash.
type Durability uint8

const (
	durabilityUnknown Durability = iota
	// DurabilityFlush keeps no log: rows are durable once a flush writes
	// them to a segment. The fastest way to bulk load.
	DurabilityFlush
	// DurabilityProcess writes every insert to the log before returning, so
	// it survives the process crashing but not the machine losing power.
	DurabilityProcess
	// DurabilitySync fsyncs every insert to the log before returning, so it
	// survives power loss.
	DurabilitySync
)

const maxBlockRows = 1 << 20

type options struct {
	engine      engine.Options
	parallelism int
}

func defaultOptions() options {
	return options{parallelism: runtime.GOMAXPROCS(0)}
}

func applyOptions(opts []Option) (options, error) {
	o := defaultOptions()
	for _, opt := range opts {
		if err := opt(&o); err != nil {
			return o, fmt.Errorf("columnardb: %w", err)
		}
	}
	return o, nil
}

// Option configures Open and Create.
type Option func(*options) error

// ReadOnly opens the datastore without taking the writer lock. Any number
// of read-only handles, in any number of processes, can read while one
// writer writes; each query sees the latest committed state.
func ReadOnly() Option {
	return func(o *options) error { o.engine.ReadOnly = true; return nil }
}

// WithDurability sets when inserted rows become crash safe. The default is
// DurabilityProcess.
func WithDurability(d Durability) Option {
	return func(o *options) error {
		if d < DurabilityFlush || d > DurabilitySync {
			return fmt.Errorf("unknown durability %d", d)
		}
		o.engine.Durability = engine.Durability(d)
		return nil
	}
}

// WithSegmentRows sets how many buffered rows trigger writing a segment.
// Larger segments mean fewer files and better compression; the default is
// 1,048,576.
func WithSegmentRows(n int) Option {
	return func(o *options) error {
		if n < 1 {
			return fmt.Errorf("segment rows must be positive, got %d", n)
		}
		o.engine.SegmentRows = n
		return nil
	}
}

// WithBlockRows sets the rows per block, the unit of statistics, pruning
// and parallelism. It must be a multiple of 64; the default is 65,536.
func WithBlockRows(n int) Option {
	return func(o *options) error {
		if n < 64 || n%64 != 0 || n > maxBlockRows {
			return fmt.Errorf("block rows must be a multiple of 64 between 64 and %d, got %d", maxBlockRows, n)
		}
		o.engine.BlockRows = n
		return nil
	}
}

// WithParallelism sets how many goroutines a query uses. The default is
// GOMAXPROCS.
func WithParallelism(n int) Option {
	return func(o *options) error {
		if n < 1 {
			return fmt.Errorf("parallelism must be positive, got %d", n)
		}
		o.parallelism = n
		return nil
	}
}

// WithoutChecksums skips verifying data checksums on first read. Footers
// are still verified. Use it only when the storage already guarantees
// integrity.
func WithoutChecksums() Option {
	return func(o *options) error { o.engine.SkipChecksums = true; return nil }
}
