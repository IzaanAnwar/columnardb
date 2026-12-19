// Package columnardb is an embedded, append-only, columnar store for
// analytical queries over structured data, in pure Go.
//
// Data lives in immutable segment files under one directory. A single
// writer appends rows; any number of readers, in this process or others,
// query consistent snapshots without ever blocking it or each other.
package columnardb

import (
	"context"
	"fmt"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/engine"
	"github.com/IzaanAnwar/columnardb/internal/exec"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// DB is an open datastore. It is safe for concurrent use.
type DB struct {
	e           *engine.DB
	parallelism int
}

// Schema describes a datastore's columns.
type Schema = schema.Schema

// Column describes one column.
type Column = schema.Column

// ColumnType is a column's data type.
type ColumnType = schema.ColumnType

// Column types.
const (
	Int64     = schema.TypeInt64
	Float64   = schema.TypeFloat64
	Bool      = schema.TypeBool
	String    = schema.TypeString
	Timestamp = schema.TypeTimestamp
)

// Create makes a new datastore in dir and opens it for writing. It makes
// dir itself, or takes it over if it is empty or holds only what a failed
// Create left, but not the directories above it: if dir's parent does not
// exist, it fails with ErrNotFound. It
// syncs that parent, so the datastore survives a crash once Create returns
// if the parent's own entry does; a caller that made the parent makes it
// durable.
func Create(dir string, s *Schema, opts ...Option) (*DB, error) {
	o, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	e, err := engine.Create(dir, s, o.engine)
	if err != nil {
		return nil, err
	}
	return &DB{e: e, parallelism: o.parallelism}, nil
}

// Open opens an existing datastore. Without ReadOnly it takes the writer
// lock and fails with ErrLocked if another process holds it. It fails with
// ErrNotFound if dir holds no datastore, ErrCorrupt if the datastore fails
// a checksum or structural check, and ErrUnsupportedFormat if a newer
// release wrote it.
func Open(dir string, opts ...Option) (*DB, error) {
	o, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	e, err := engine.Open(dir, o.engine)
	if err != nil {
		return nil, err
	}
	return &DB{e: e, parallelism: o.parallelism}, nil
}

// Schema returns a copy of the current schema.
func (db *DB) Schema() *Schema { return db.e.Schema() }

// Dir returns the datastore directory.
func (db *DB) Dir() string { return db.e.Dir() }

// Close flushes buffered rows, releases the writer lock and closes every
// segment. Queries still running keep their snapshot until they finish. A
// writer broken by a failed commit or log write flushes nothing and
// returns that error, which wraps ErrBroken; under DurabilitySync the
// outcome of the batch that failed is unknown until the datastore is
// reopened. A Close that finds another under way waits for it and returns
// its result.
func (db *DB) Close() error { return db.e.Close() }

// Flush writes buffered rows to segments and makes them durable.
func (db *DB) Flush() error { return db.e.Flush() }

// Sync makes every inserted row durable without writing a segment: it
// fsyncs the write-ahead log. With DurabilityFlush it flushes instead. If
// the log fails to sync, the error wraps ErrBroken: rows inserted since the
// last sync may or may not be durable, and the DB takes no more writes
// until reopened.
func (db *DB) Sync() error { return db.e.Sync() }

// Delete removes the rows filter selects and returns how many it removed.
// It never rewrites data: each affected segment gets a new deletion vector,
// and the manifest switches to it atomically. Compact reclaims the space.
//
// Buffered rows are flushed first so they can be deleted too. Inserts wait
// while a delete runs; queries keep using their snapshots.
func (db *DB) Delete(ctx context.Context, filter Expr) (int64, error) {
	if filter == nil {
		return 0, fmt.Errorf("columnardb: Delete needs a filter; pass And() to delete every row")
	}
	return db.e.Delete(func(s *schema.Schema, parts []format.Part) ([]bitset.Bits, error) {
		hits, err := exec.MatchRows(ctx, exec.Source{Schema: s, Parts: parts}, filter, db.parallelism)
		if err != nil {
			return nil, fmt.Errorf("columnardb: %w", err)
		}
		return hits, nil
	})
}

// AddColumn appends a nullable column to the schema. It is instant: no
// segment is rewritten, and rows written before it read as null.
func (db *DB) AddColumn(c Column) error { return db.e.AddColumn(c) }

// CompactStats reports what Compact did.
type CompactStats struct {
	SegmentsBefore int
	SegmentsAfter  int
	RowsDropped    int64
}

// Compact merges small segments and rewrites segments with many deleted
// rows, so scans touch fewer files and deleted rows stop taking space.
// Segments an older release wrote are rewritten in the current format. It
// runs only when called: nothing happens in the background.
//
// Inserts and queries continue while it reads and writes; only the final
// manifest switch takes the lock. If a concurrent Delete touched the same
// segments, the compaction is abandoned and can be retried.
func (db *DB) Compact(ctx context.Context) (CompactStats, error) {
	s, err := db.e.Compact(ctx)
	return CompactStats(s), err
}
