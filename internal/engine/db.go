// Package engine stores a datastore: it opens, locks and recovers one,
// logs and buffers inserts, flushes them to segments, deletes, compacts
// and alters, and hands out snapshots for queries to read.
//
// It knows nothing of queries. Snapshots carry the parts a reader scans,
// and Delete asks its caller which rows of them to delete.
package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/IzaanAnwar/columnardb/internal/format"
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

	defaultSegmentRows = 1 << 20
)

// Errors columnardb exports and documents.
var (
	ErrClosed   = errors.New("columnardb: closed")
	ErrReadOnly = errors.New("columnardb: read-only")
	ErrExists   = errors.New("columnardb: datastore already exists")
	ErrNotFound = errors.New("columnardb: no datastore")
	ErrBroken   = errors.New("columnardb: the datastore handle can no longer write; reopen it")
)

// errEmptyPath keeps an empty path from meaning the working directory.
var errEmptyPath = errors.New("columnardb: the datastore path is empty")

// Durability says when an inserted row survives a crash.
type Durability uint8

// The values match columnardb.Durability's, which converts to this type.
const (
	durabilityUnknown Durability = iota
	// DurabilityFlush keeps no log: rows are durable once a flush writes
	// them to a segment.
	DurabilityFlush
	// DurabilityProcess writes every insert to the log before returning.
	DurabilityProcess
	// DurabilitySync fsyncs every insert to the log before returning.
	DurabilitySync
)

// Options configures Open and Create. A zero field takes its default.
type Options struct {
	ReadOnly      bool
	SkipChecksums bool
	// Durability defaults to DurabilityProcess.
	Durability Durability
	// BlockRows defaults to format.DefaultBlockRows.
	BlockRows int
	// SegmentRows defaults to 1,048,576.
	SegmentRows int
}

func (o Options) withDefaults() Options {
	if o.Durability == durabilityUnknown {
		o.Durability = DurabilityProcess
	}
	if o.BlockRows == 0 {
		o.BlockRows = format.DefaultBlockRows
	}
	if o.SegmentRows == 0 {
		o.SegmentRows = defaultSegmentRows
	}
	return o
}

// DB is an open datastore. It is safe for concurrent use.
type DB struct {
	dir  string
	opts Options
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

// Create makes a new datastore in dir, but not the directories above it,
// and opens it for writing.
func Create(dir string, s *schema.Schema, o Options) (*DB, error) {
	if dir == "" {
		return nil, errEmptyPath
	}
	o = o.withDefaults()
	if o.ReadOnly {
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
// lock.
func Open(dir string, o Options) (*DB, error) {
	if dir == "" {
		return nil, errEmptyPath
	}
	o = o.withDefaults()
	if _, err := os.Stat(filepath.Join(dir, manifest.FileName)); errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	var lock *fsutil.Lock
	if !o.ReadOnly {
		var err error
		if lock, err = fsutil.TryLock(filepath.Join(dir, lockFile)); err != nil {
			return nil, fmt.Errorf("columnardb: %w", err)
		}
	}
	return open(dir, o, lock)
}

func open(dir string, o Options, lock *fsutil.Lock) (*DB, error) {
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
	if !o.ReadOnly {
		if err := db.recover(); err != nil {
			return fail(err)
		}
	}
	return db, nil
}

// Schema returns a copy of the current schema.
func (db *DB) Schema() *schema.Schema {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.man.Schema.Clone()
}

// Dir returns the datastore directory.
func (db *DB) Dir() string { return db.dir }

// Close flushes buffered rows, releases the writer lock and closes every
// segment; snapshots still held keep theirs. A broken writer flushes
// nothing and returns why it broke. A Close that finds another under way
// waits for it and returns its result.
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
	if !db.opts.ReadOnly {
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
	if db.opts.ReadOnly {
		return ErrReadOnly
	}
	return db.broken
}
