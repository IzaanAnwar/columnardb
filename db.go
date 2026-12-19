// Package columnardb is an embedded, append-only, columnar store for
// analytical queries over structured data, in pure Go.
//
// Data lives in immutable segment files under one directory. A single
// writer appends rows; any number of readers, in this process or others,
// query consistent snapshots without ever blocking it or each other.
package columnardb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/wal"
)

const (
	segmentsDir = manifest.SegmentsDir
	walDir      = "wal"
	lockFile    = "LOCK"

	maxBufferedSegments = 4
)

// DB is an open datastore. It is safe for concurrent use.
type DB struct {
	dir  string
	opts options
	lock *fsutil.Lock

	// mu guards the fields below. Queries hold it only long enough to take
	// a snapshot, so scans never block writers.
	mu       sync.Mutex
	isClosed bool
	// closed is closed, with closeErr set, once Close has finished.
	closed   chan struct{}
	closeErr error
	man      *manifest.Manifest
	manInfo  os.FileInfo
	segs     []*liveSegment
	mem      *memtable
	log      *wal.Writer
	// broken is set when a commit may or may not have reached the disk;
	// only a reopen, which reads what did, can continue from there.
	broken error
	// flushAt is the buffered row count at which a failed automatic flush
	// is retried, and flushErr why it failed. Until a flush succeeds,
	// inserts stop at maxBufferedSegments segments' rows.
	flushAt  int
	flushErr error

	// nextSegID hands out segment ids to flushes and compactions, which
	// may run at the same time.
	nextSegID atomic.Uint64
	// compactions counts compactions in flight; Close waits for them so
	// none writes files after another process may have taken the lock.
	compactions sync.WaitGroup
	isClosing   atomic.Bool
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

// errEmptyPath keeps an empty path from meaning the working directory.
var errEmptyPath = errors.New("columnardb: the datastore path is empty")

// Create makes a new datastore in dir and opens it for writing. It makes
// dir itself, or takes it over if it is empty or holds only what a failed
// Create left, but not the directories above it: if dir's parent does not
// exist, it fails with ErrNotFound. It
// syncs that parent, so the datastore survives a crash once Create returns
// if the parent's own entry does; a caller that made the parent makes it
// durable.
func Create(dir string, s *Schema, opts ...Option) (*DB, error) {
	if dir == "" {
		return nil, errEmptyPath
	}
	o, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	if o.isReadOnly {
		return nil, fmt.Errorf("columnardb: cannot create a datastore read-only")
	}
	s = s.Clone()
	if s.Version == 0 {
		s.Version = 1
	}
	if err := schema.ValidateSchema(s); err != nil {
		return nil, fmt.Errorf("columnardb: %w", err)
	}
	// One path for every step: the root made, synced, written and opened
	// is then the same directory.
	dir = filepath.Clean(dir)
	switch err := os.Mkdir(dir, 0o755); {
	case errors.Is(err, os.ErrNotExist):
		return nil, fmt.Errorf("%w: parent directory %s does not exist; create it first", ErrNotFound, filepath.Dir(dir))
	case errors.Is(err, os.ErrExist):
		// Refuse a directory that is not ours before adding anything to it;
		// one holding a manifest is refused below as ErrExists.
		if _, err := os.Stat(filepath.Join(dir, manifest.FileName)); err != nil {
			if err := checkLeftovers(dir); err != nil {
				return nil, err
			}
		}
	case err != nil:
		return nil, fmt.Errorf("columnardb: create %s: %w", dir, err)
	}
	for _, d := range []string{segmentsDir, walDir} {
		if err := os.Mkdir(filepath.Join(dir, d), 0o755); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("columnardb: create %s: %w", filepath.Join(dir, d), err)
		}
	}
	// An earlier attempt may have made dir and failed before this sync.
	if err := fsutil.SyncParent(dir); err != nil {
		return nil, fmt.Errorf("columnardb: create %s: %w", dir, err)
	}
	lock, err := fsutil.TryLock(filepath.Join(dir, lockFile))
	if err != nil {
		return nil, fmt.Errorf("columnardb: %w", err)
	}
	if _, _, err := manifest.Load(dir); !errors.Is(err, manifest.ErrNotExist) {
		_ = lock.Unlock()
		if err == nil {
			return nil, ErrExists
		}
		return nil, fmt.Errorf("columnardb: %w", err)
	}
	// Again under the lock: another Create may have been under way.
	if err := checkLeftovers(dir); err != nil {
		_ = lock.Unlock()
		return nil, err
	}
	m := &manifest.Manifest{Format: manifest.CurrentFormat, Generation: 1, Schema: s, NextSegmentID: 1}
	if _, err := manifest.Save(dir, m); err != nil {
		_ = lock.Unlock()
		return nil, fmt.Errorf("columnardb: %w", err)
	}
	return open(dir, o, lock)
}

// checkLeftovers allows Create to take over dir only if it holds no more
// than a failed Create could have left: empty segment and log directories,
// the lock file (LOCK.held where locks are files) and a manifest
// temporary file.
func checkLeftovers(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("columnardb: %w", err)
	}
	for _, e := range entries {
		switch name := e.Name(); {
		case name == segmentsDir || name == walDir:
			inner, err := os.ReadDir(filepath.Join(dir, name))
			if err != nil {
				return fmt.Errorf("columnardb: %w", err)
			}
			if len(inner) > 0 {
				return fmt.Errorf("columnardb: %s holds files but no datastore; refusing to take it over", filepath.Join(dir, name))
			}
		case name == lockFile || name == lockFile+".held" || strings.HasPrefix(name, "."+manifest.FileName+".tmp-"):
		default:
			return fmt.Errorf("columnardb: %s holds %s but no datastore; refusing to take it over", dir, name)
		}
	}
	return nil
}

// Open opens an existing datastore. Without ReadOnly it takes the writer
// lock and fails with ErrLocked if another process holds it. It fails with
// ErrNotFound if dir holds no datastore, ErrCorrupt if the datastore fails
// a checksum or structural check, and ErrUnsupportedFormat if a newer
// release wrote it.
func Open(dir string, opts ...Option) (*DB, error) {
	if dir == "" {
		return nil, errEmptyPath
	}
	o, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(filepath.Join(dir, manifest.FileName)); errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	var lock *fsutil.Lock
	if !o.isReadOnly {
		if lock, err = fsutil.TryLock(filepath.Join(dir, lockFile)); err != nil {
			return nil, fmt.Errorf("columnardb: %w", err)
		}
	}
	return open(dir, o, lock)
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

func open(dir string, o options, lock *fsutil.Lock) (*DB, error) {
	db := &DB{dir: dir, opts: o, lock: lock}
	fail := func(err error) (*DB, error) {
		db.releaseSegments()
		if lock != nil {
			_ = lock.Unlock()
		}
		return nil, err
	}
	if err := db.loadCommitted(); err != nil {
		if errors.Is(err, manifest.ErrNotExist) {
			return fail(ErrNotFound)
		}
		return fail(err)
	}
	db.nextSegID.Store(db.man.NextSegmentID)
	if !o.isReadOnly {
		if err := db.recover(); err != nil {
			return fail(err)
		}
	}
	return db, nil
}

// Schema returns a copy of the current schema.
func (db *DB) Schema() *Schema {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.man.Schema.Clone()
}

// Dir returns the datastore directory.
func (db *DB) Dir() string { return db.dir }

// Close flushes buffered rows, releases the writer lock and closes every
// segment. Queries still running keep their snapshot until they finish. A
// writer broken by a failed commit or log write flushes nothing and
// returns that error, which wraps ErrBroken; under DurabilitySync the
// outcome of the batch that failed is unknown until the datastore is
// reopened. A Close that finds another under way waits for it and returns
// its result.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.isClosed {
		closed := db.closed
		db.mu.Unlock()
		<-closed
		return db.closeErr
	}
	defer db.mu.Unlock()
	var errs []error
	if !db.opts.isReadOnly {
		if db.broken == nil {
			errs = append(errs, db.flushLocked())
		} else {
			errs = append(errs, db.broken)
		}
		if db.log != nil {
			errs = append(errs, db.log.Close())
		}
	}
	db.isClosed = true
	db.closed = make(chan struct{})
	db.isClosing.Store(true)
	db.mu.Unlock()
	db.compactions.Wait()
	db.mu.Lock()
	db.releaseSegments()
	if db.lock != nil {
		errs = append(errs, db.lock.Unlock())
	}
	db.closeErr = errors.Join(errs...)
	close(db.closed)
	return db.closeErr
}

func (db *DB) checkWritable() error {
	if db.isClosed {
		return ErrClosed
	}
	if db.opts.isReadOnly {
		return ErrReadOnly
	}
	return db.broken
}
