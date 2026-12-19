package engine

import (
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// Snapshot is an immutable view of the datastore. A query works entirely
// on one snapshot, so it sees a consistent state no matter what the writer
// commits meanwhile. Release it once read.
type Snapshot struct {
	Schema *schema.Schema
	Parts  []format.Part
	mapped []*mappedSegment
	// segments describes Parts[:len(segments)], the committed ones; the
	// remaining parts hold buffered rows.
	segments []manifest.Segment
	buffered int
}

// Release lets go of the snapshot's segments.
func (s *Snapshot) Release() {
	for _, m := range s.mapped {
		m.release()
	}
	s.mapped = nil
}

// Snapshot returns the datastore's current state: committed segments and
// buffered rows.
func (db *DB) Snapshot() (*Snapshot, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.isClosed {
		return nil, ErrClosed
	}
	if db.opts.ReadOnly {
		if err := db.refreshLocked(); err != nil {
			return nil, err
		}
	}
	snap := &Snapshot{Schema: db.man.Schema}
	for _, s := range db.segs {
		s.mapped.acquire()
		snap.mapped = append(snap.mapped, s.mapped)
		snap.Parts = append(snap.Parts, format.Part{Seg: s.mapped.seg, Deleted: s.deleted})
		snap.segments = append(snap.segments, s.meta)
	}
	if db.mem != nil {
		snap.buffered = db.mem.rows
		memParts, err := db.mem.parts(db.opts.BlockRows)
		if err != nil {
			snap.Release()
			return nil, err
		}
		snap.Parts = append(snap.Parts, memParts...)
	}
	return snap, nil
}
