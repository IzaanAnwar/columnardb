package columnardb

import (
	"github.com/IzaanAnwar/columnardb/internal/exec"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// snapshot is an immutable view of the datastore. A query works entirely
// on one snapshot, so it sees a consistent state no matter what the writer
// commits meanwhile.
type snapshot struct {
	schema *schema.Schema
	parts  []format.Part
	mapped []*mappedSegment
	// segments describes parts[:len(segments)], the committed ones; the
	// remaining parts hold buffered rows.
	segments []manifest.Segment
	buffered int
}

func (s *snapshot) release() {
	for _, m := range s.mapped {
		m.release()
	}
	s.mapped = nil
}

func (s *snapshot) source() exec.Source { return exec.Source{Schema: s.schema, Parts: s.parts} }

func (db *DB) snapshot() (*snapshot, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.isClosed {
		return nil, ErrClosed
	}
	if db.opts.isReadOnly {
		if err := db.refreshLocked(); err != nil {
			return nil, err
		}
	}
	snap := &snapshot{schema: db.man.Schema}
	for _, s := range db.segs {
		s.mapped.acquire()
		snap.mapped = append(snap.mapped, s.mapped)
		snap.parts = append(snap.parts, format.Part{Seg: s.mapped.seg, Deleted: s.deleted})
		snap.segments = append(snap.segments, s.meta)
	}
	if db.mem != nil {
		snap.buffered = db.mem.rows
		memParts, err := db.mem.parts(db.opts.blockRows)
		if err != nil {
			snap.release()
			return nil, err
		}
		snap.parts = append(snap.parts, memParts...)
	}
	return snap, nil
}
