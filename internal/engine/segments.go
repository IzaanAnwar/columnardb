package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// mappedSegment is an open segment file shared by the DB and by every
// snapshot that uses it. It is unmapped when the last of them lets go, so a
// compaction can replace a segment while queries still read the old one.
type mappedSegment struct {
	seg  *format.Segment
	refs atomic.Int64
}

func (m *mappedSegment) acquire() { m.refs.Add(1) }

func (m *mappedSegment) release() {
	if m.refs.Add(-1) == 0 {
		_ = m.seg.Close()
	}
}

// liveSegment is a committed segment as the current manifest describes it.
type liveSegment struct {
	meta    manifest.Segment
	mapped  *mappedSegment
	deleted bitset.Bits
}

// loadManifest is manifest.Load; tests swap it to change the datastore
// between the manifest's load and the opening of its segments.
var loadManifest = manifest.Load

func (db *DB) segmentPath(name string) string { return filepath.Join(db.dir, name) }

// applyManifest makes m the DB's committed state, reusing segments that are
// already open and opening the rest.
func (db *DB) applyManifest(m *manifest.Manifest, info os.FileInfo) error {
	open := make(map[uint64]*liveSegment, len(db.segs))
	for _, s := range db.segs {
		open[s.meta.ID] = s
	}
	next := make([]*liveSegment, 0, len(m.Segments))
	var opened []*mappedSegment
	for _, meta := range m.Segments {
		ls, err := db.loadSegment(meta, open[meta.ID], m.Schema)
		if err != nil {
			for _, o := range opened {
				o.release()
			}
			return err
		}
		if old := open[meta.ID]; old == nil || old.mapped != ls.mapped {
			opened = append(opened, ls.mapped)
		}
		next = append(next, ls)
	}
	kept := make(map[*mappedSegment]bool, len(next))
	for _, s := range next {
		kept[s.mapped] = true
	}
	for _, s := range db.segs {
		if !kept[s.mapped] {
			s.mapped.release()
		}
	}
	db.man, db.manInfo, db.segs = m, info, next
	return nil
}

func (db *DB) loadSegment(meta manifest.Segment, old *liveSegment, s *schema.Schema) (*liveSegment, error) {
	ls := &liveSegment{meta: meta}
	if old != nil && old.meta.File == meta.File {
		ls.mapped = old.mapped
		if old.meta.DeleteFile == meta.DeleteFile {
			ls.deleted = old.deleted
			return ls, nil
		}
	} else {
		seg, err := format.Open(db.segmentPath(meta.File), format.OpenOptions{SkipChecksums: db.opts.SkipChecksums})
		if err != nil {
			return nil, fmt.Errorf("columnardb: segment %d: %w", meta.ID, err)
		}
		if seg.Footer.Rows != meta.Rows {
			_ = seg.Close()
			return nil, fmt.Errorf("columnardb: segment %d has %d rows, manifest says %d: %w", meta.ID, seg.Footer.Rows, meta.Rows, format.ErrCorrupt)
		}
		if err := checkSegmentTypes(seg, s); err != nil {
			_ = seg.Close()
			return nil, fmt.Errorf("columnardb: segment %d: %w", meta.ID, err)
		}
		ls.mapped = &mappedSegment{seg: seg}
		ls.mapped.refs.Store(1)
	}
	if meta.DeleteFile != "" {
		deleted, err := format.ReadDeletes(db.segmentPath(meta.DeleteFile), meta.Rows)
		if err != nil {
			if old == nil || old.mapped != ls.mapped {
				ls.mapped.release()
			}
			return nil, fmt.Errorf("columnardb: segment %d: %w", meta.ID, err)
		}
		ls.deleted = deleted
	}
	return ls, nil
}

// checkSegmentTypes requires a segment's columns to be schema columns of
// the schema's types: readers pick a chunk's layout from the schema. The
// schema only gains columns, so a segment checked once stays valid.
func checkSegmentTypes(seg *format.Segment, s *schema.Schema) error {
	found := 0
	for _, c := range s.Columns {
		idx := seg.ColumnIndex(c.Name)
		if idx < 0 {
			continue
		}
		found++
		if t := seg.Footer.Columns[idx].Type; t != c.Type {
			return fmt.Errorf("stores %q as %s, schema says %s: %w", c.Name, t, c.Type, format.ErrCorrupt)
		}
	}
	if extra := len(seg.Footer.Columns) - found; extra > 0 {
		return fmt.Errorf("has %d columns the schema lacks: %w", extra, format.ErrCorrupt)
	}
	return nil
}

func (db *DB) releaseSegments() {
	for _, s := range db.segs {
		s.mapped.release()
	}
	db.segs = nil
}

// refreshLocked reloads the manifest when another process has replaced
// it. Only read-only handles need this; the writer is the one changing it.
func (db *DB) refreshLocked() error {
	info, err := os.Stat(filepath.Join(db.dir, manifest.FileName))
	if err != nil {
		return fmt.Errorf("columnardb: stat manifest: %w", err)
	}
	if db.manInfo != nil && sameManifest(info, db.manInfo) {
		return nil
	}
	return db.loadCommitted()
}

func sameManifest(a, b os.FileInfo) bool {
	return os.SameFile(a, b) && a.ModTime().Equal(b.ModTime()) && a.Size() == b.Size()
}

// loadCommitted loads the manifest and opens its segments. The writer may
// remove a segment between our reading the manifest and opening that
// segment, and Windows may then refuse it as pending deletion rather than
// report it missing: whatever the error, if the manifest has moved on by
// then, it retries.
func (db *DB) loadCommitted() error {
	const attempts = 5
	for i := 0; ; i++ {
		m, info, err := loadManifest(db.dir)
		if err != nil {
			return fmt.Errorf("columnardb: %w", err)
		}
		err = db.applyManifest(m, info)
		if err == nil || i == attempts-1 {
			return err
		}
		if now, serr := os.Stat(filepath.Join(db.dir, manifest.FileName)); serr != nil || sameManifest(now, info) {
			return err
		}
	}
}
