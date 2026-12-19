package engine

import (
	"context"
	"fmt"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

const (
	// A segment under this fraction of the target size is merged with its
	// neighbours.
	smallSegmentFraction = 2
	// A segment with more than this fraction of rows deleted is rewritten.
	deletedFractionLimit = 5
)

// CompactStats reports what Compact did. columnardb.CompactStats converts
// from it.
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
	db.mu.Lock()
	if err := db.checkWritable(); err != nil {
		db.mu.Unlock()
		return CompactStats{}, err
	}
	if err := db.flushLocked(); err != nil {
		db.mu.Unlock()
		return CompactStats{}, err
	}
	db.compactions.Add(1)
	defer db.compactions.Done()
	base := db.man.Clone()
	inputs := make([]*liveSegment, len(db.segs))
	copy(inputs, db.segs)
	for _, s := range inputs {
		s.mapped.acquire()
	}
	db.mu.Unlock()
	defer func() {
		for _, s := range inputs {
			s.mapped.release()
		}
	}()

	stats := CompactStats{SegmentsBefore: len(base.Segments)}
	runs := planCompaction(inputs, db.opts.SegmentRows)
	if len(runs) == 0 {
		stats.SegmentsAfter = stats.SegmentsBefore
		return stats, nil
	}
	work := base.Clone()
	replaced := map[int][]manifest.Segment{}
	var written []string
	for _, r := range runs {
		if err := ctx.Err(); err != nil {
			removeFiles(db, written)
			return stats, err
		}
		if db.isClosing.Load() {
			removeFiles(db, written)
			return stats, ErrClosed
		}
		segs, dropped, err := db.rewriteRun(work, inputs[r.from:r.to])
		if err != nil {
			removeFiles(db, written)
			return stats, err
		}
		for _, s := range segs {
			written = append(written, s.File)
		}
		replaced[r.from] = segs
		stats.RowsDropped += dropped
	}
	return db.commitCompaction(base, work, runs, replaced, written, stats)
}

type segmentRun struct{ from, to int }

// planCompaction picks runs of adjacent segments to merge. Adjacency keeps
// rows in insertion order across the datastore. A segment with an older
// footer version is rewritten even alone, so datastores move to the current
// format as they are compacted.
func planCompaction(segs []*liveSegment, target int) []segmentRun {
	needsWork := func(s *liveSegment) bool {
		live := s.meta.Rows - s.meta.Deleted
		return int(live) < target/smallSegmentFraction || s.meta.Deleted*deletedFractionLimit > s.meta.Rows || s.olderFormat()
	}
	var runs []segmentRun
	for i := 0; i < len(segs); {
		if !needsWork(segs[i]) {
			i++
			continue
		}
		j, rows := i, uint64(0)
		for j < len(segs) && needsWork(segs[j]) && (j == i || rows+segs[j].meta.Rows-segs[j].meta.Deleted <= uint64(target)) {
			rows += segs[j].meta.Rows - segs[j].meta.Deleted
			j++
		}
		if j-i > 1 || segs[i].meta.Deleted > 0 || segs[i].olderFormat() {
			runs = append(runs, segmentRun{i, j})
		}
		i = j
	}
	return runs
}

func (s *liveSegment) olderFormat() bool { return s.mapped.seg.Footer.Version < format.FormatVersion }

func (db *DB) rewriteRun(m *manifest.Manifest, run []*liveSegment) ([]manifest.Segment, int64, error) {
	s := m.Schema
	vecs := make([]*vector.Vector, len(s.Columns))
	for i, c := range s.Columns {
		vecs[i] = vector.New(c.Type, 0)
	}
	var dropped int64
	for _, ls := range run {
		seg := ls.mapped.seg
		if ls.deleted != nil {
			dropped += int64(ls.deleted.Count())
		}
		for i, c := range s.Columns {
			v, err := seg.DecodeColumn(seg.ColumnIndex(c.Name), c.Type, ls.deleted)
			if err != nil {
				return nil, 0, fmt.Errorf("columnardb: compact segment %d: %w", ls.meta.ID, err)
			}
			vecs[i].AppendVector(v)
		}
	}
	var out []manifest.Segment
	for from := 0; from < vecs[0].N; from += db.opts.SegmentRows {
		n := min(db.opts.SegmentRows, vecs[0].N-from)
		part := make([]*vector.Vector, len(vecs))
		for i, v := range vecs {
			part[i] = v.Slice(from, n)
		}
		seg, err := db.writeSegment(m, part)
		if err != nil {
			removeManifestFiles(db, out)
			return nil, 0, err
		}
		out = append(out, seg)
	}
	return out, dropped, nil
}

func removeManifestFiles(db *DB, segs []manifest.Segment) {
	for _, s := range segs {
		removeFiles(db, []string{s.File})
	}
}

func (db *DB) commitCompaction(base, work *manifest.Manifest, runs []segmentRun, replaced map[int][]manifest.Segment, written []string, stats CompactStats) (CompactStats, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkWritable(); err != nil {
		removeFiles(db, written)
		return stats, err
	}
	current := db.man.Clone()
	if !sameSchema(current.Schema, base.Schema) || !hasPrefixSegments(current.Segments, base.Segments) {
		removeFiles(db, written)
		return stats, fmt.Errorf("columnardb: the datastore changed during compaction; run Compact again")
	}
	var next []manifest.Segment
	var obsolete []string
	inRun := map[int]bool{}
	for _, r := range runs {
		for i := r.from; i < r.to; i++ {
			inRun[i] = true
			obsolete = append(obsolete, base.Segments[i].File)
			if f := base.Segments[i].DeleteFile; f != "" {
				obsolete = append(obsolete, f)
			}
		}
	}
	for i, s := range base.Segments {
		if segs, ok := replaced[i]; ok {
			next = append(next, segs...)
		}
		if !inRun[i] {
			next = append(next, s)
		}
	}
	current.Segments = append(next, current.Segments[len(base.Segments):]...)
	current.NextSegmentID = max(current.NextSegmentID, work.NextSegmentID)
	synced, err := db.commitManifest(current, written)
	if err != nil {
		return stats, err
	}
	if synced {
		db.removeObsolete(obsolete)
	}
	stats.SegmentsAfter = len(current.Segments)
	return stats, nil
}

func sameSchema(a, b *schema.Schema) bool { return a.Version == b.Version }

// hasPrefixSegments reports whether cur still starts with exactly the
// segments of base, with the same deletion state: only new segments, from
// flushes, may have been added since.
func hasPrefixSegments(cur, base []manifest.Segment) bool {
	if len(cur) < len(base) {
		return false
	}
	for i := range base {
		if cur[i] != base[i] {
			return false
		}
	}
	return true
}
