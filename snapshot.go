package columnardb

import (
	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// part is one segment of a snapshot: committed, or rows still in memory.
type part struct {
	seg     *format.Segment
	deleted bitset.Bits
}

// snapshot is an immutable view of the datastore. A query works entirely
// on one snapshot, so it sees a consistent state no matter what the writer
// commits meanwhile.
type snapshot struct {
	schema *schema.Schema
	parts  []part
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

func (s *snapshot) rows() int {
	n := 0
	for _, p := range s.parts {
		n += int(p.seg.Footer.Rows)
		if p.deleted != nil {
			n -= p.deleted.Count()
		}
	}
	return n
}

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
		snap.parts = append(snap.parts, part{seg: s.mapped.seg, deleted: s.deleted})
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
