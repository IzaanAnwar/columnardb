package columnardb

import (
	"context"
	"fmt"
	"os"
	"slices"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/exec"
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
	parts := make([]format.Part, len(db.segs))
	for i, s := range db.segs {
		parts[i] = format.Part{Seg: s.mapped.seg, Deleted: s.deleted}
	}
	hits, err := exec.MatchRows(ctx, exec.Source{Schema: db.man.Schema, Parts: parts}, filter, db.opts.parallelism)
	if err != nil {
		return 0, fmt.Errorf("columnardb: %w", err)
	}
	return db.commitDeletes(parts, hits)
}

// commitDeletes adds hits, the newly deleted rows of each committed
// segment, to its deletion vector.
func (db *DB) commitDeletes(parts []format.Part, hits []bitset.Bits) (int64, error) {
	if !slices.ContainsFunc(hits, func(h bitset.Bits) bool { return h != nil }) {
		return 0, nil
	}
	m := db.man.Clone()
	gen := m.Generation + 1
	var removed int64
	var written, obsolete []string
	kept := m.Segments[:0]
	for i, seg := range m.Segments {
		del := hits[i]
		if del == nil {
			kept = append(kept, seg)
			continue
		}
		if d := parts[i].Deleted; d != nil {
			del.Or(d)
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
