package columnardb

import (
	"context"
	"fmt"
	"os"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
)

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
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkWritable(); err != nil {
		return 0, err
	}
	if err := db.flushLocked(); err != nil {
		return 0, err
	}
	root, err := bindFilter(db.man.Schema, filter)
	if err != nil {
		return 0, fmt.Errorf("columnardb: %w", err)
	}
	snap := &snapshot{schema: db.man.Schema}
	for _, s := range db.segs {
		snap.parts = append(snap.parts, part{seg: s.mapped.seg, deleted: s.deleted})
	}
	sc, err := newScan(snap, root, db.opts.parallelism)
	if err != nil {
		return 0, err
	}
	hits := make([]bitset.Bits, len(sc.tasks))
	err = sc.run(ctx, func(_ int, s *blockSel) error {
		if s.bits == nil {
			hits[s.index] = bitset.Ones(s.rows)
		} else {
			hits[s.index] = s.bits.Clone()
		}
		return nil
	}, nil)
	if err != nil {
		return 0, fmt.Errorf("columnardb: %w", err)
	}
	return db.commitDeletes(snap, sc.tasks, hits)
}

func (db *DB) commitDeletes(snap *snapshot, tasks []blockTask, hits []bitset.Bits) (int64, error) {
	perPart := map[*part]bitset.Bits{}
	for i, h := range hits {
		if h == nil {
			continue
		}
		t := &tasks[i]
		del, ok := perPart[t.part]
		if !ok {
			del = bitset.New(int(t.part.seg.Footer.Rows))
			if t.part.deleted != nil {
				copy(del, t.part.deleted)
			}
			perPart[t.part] = del
		}
		start := t.blk * int(t.part.seg.Footer.BlockRows)
		h.ForEach(func(r int) { del.Set(start + r) })
	}
	if len(perPart) == 0 {
		return 0, nil
	}
	m := db.man.Clone()
	gen := m.Generation + 1
	var removed int64
	var written, obsolete []string
	kept := m.Segments[:0]
	for i, seg := range m.Segments {
		del, ok := perPart[&snap.parts[i]]
		if !ok {
			kept = append(kept, seg)
			continue
		}
		count := uint64(del.Count())
		removed += int64(count - seg.Deleted)
		if seg.DeleteFile != "" {
			obsolete = append(obsolete, seg.DeleteFile)
		}
		if count == seg.Rows {
			obsolete = append(obsolete, seg.File)
			continue
		}
		seg.DeleteFile, seg.Deleted = manifest.DeletesFile(seg.ID, gen), count
		if err := format.WriteDeletes(db.segmentPath(seg.DeleteFile), del, seg.Rows); err != nil {
			removeFiles(db, written)
			return 0, fmt.Errorf("columnardb: %w", err)
		}
		written = append(written, seg.DeleteFile)
		kept = append(kept, seg)
	}
	m.Segments = kept
	synced, err := db.commitManifest(m, written)
	if err != nil {
		return 0, err
	}
	if synced {
		db.removeObsolete(obsolete)
	}
	return removed, nil
}

// removeObsolete deletes files the manifest no longer names; recovery
// deletes any it skips. On Unix a file stays readable through existing
// mappings after removal, so queries running on older snapshots are
// unaffected.
func (db *DB) removeObsolete(names []string) {
	for _, n := range names {
		_ = os.Remove(db.segmentPath(n))
	}
}
