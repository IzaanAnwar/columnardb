package columnardb

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
	"github.com/IzaanAnwar/columnardb/internal/wal"
)

// flushLocked turns buffered rows into segments. The order makes every
// crash recoverable: segment files are durable before the manifest names
// them, and the log is dropped only after the manifest says its rows are in
// segments.
func (db *DB) flushLocked() error {
	if db.mem == nil || db.mem.rows == 0 {
		return nil
	}
	m := db.man.Clone()
	var written []string
	for from := 0; from < db.mem.rows; from += db.opts.segmentRows {
		n := min(db.opts.segmentRows, db.mem.rows-from)
		vecs := make([]*vector.Vector, len(db.mem.vecs))
		for i, v := range db.mem.vecs {
			vecs[i] = v.Slice(from, n)
		}
		seg, err := db.writeSegment(m, vecs)
		if err != nil {
			removeFiles(db, written)
			return err
		}
		written = append(written, seg.File)
		m.Segments = append(m.Segments, seg)
	}
	m.WALFlushed = db.log.Seq()
	if err := db.commitManifest(m); err != nil {
		removeFiles(db, written)
		return err
	}
	db.mem.reset(m.Schema)
	return db.rotateLog()
}

// writeSegment sorts vecs by the schema's sort key and writes them as a new
// segment file, reserving its id in m.
func (db *DB) writeSegment(m *manifest.Manifest, vecs []*vector.Vector) (manifest.Segment, error) {
	s := m.Schema
	if len(s.SortBy) > 0 {
		vecs = sortVectors(s, vecs)
	}
	specs := make([]format.ColumnSpec, len(s.Columns))
	for i, c := range s.Columns {
		specs[i] = format.ColumnSpec{Name: c.Name, Type: c.Type}
	}
	id := db.nextSegID.Add(1) - 1
	m.NextSegmentID = max(m.NextSegmentID, id+1)
	name := segmentFileName(id)
	size, err := writeSegmentFile(db.segmentPath(name), specs, vecs, format.WriteOptions{BlockRows: db.opts.blockRows, SortedBy: s.SortBy})
	if err != nil {
		return manifest.Segment{}, fmt.Errorf("columnardb: write segment %d: %w", id, err)
	}
	return manifest.Segment{ID: id, File: name, Rows: uint64(vecs[0].N), Bytes: size}, nil
}

func writeSegmentFile(path string, specs []format.ColumnSpec, vecs []*vector.Vector, opts format.WriteOptions) (int64, error) {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, err
	}
	_, size, err := format.Write(f, specs, vecs, opts)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err == nil {
		err = fsutil.SyncDir(filepath.Dir(path))
	}
	if err != nil {
		_ = os.Remove(tmp)
		return 0, err
	}
	return size, nil
}

func (db *DB) commitManifest(m *manifest.Manifest) error {
	m.Generation++
	if err := manifest.Save(db.dir, m); err != nil {
		return fmt.Errorf("columnardb: %w", err)
	}
	info, err := os.Stat(filepath.Join(db.dir, manifest.FileName))
	if err != nil {
		return fmt.Errorf("columnardb: stat manifest: %w", err)
	}
	return db.applyManifest(m, info)
}

func (db *DB) rotateLog() error {
	old := db.log
	next, err := wal.Create(filepath.Join(db.dir, walDir), old.Seq()+1)
	if err != nil {
		return fmt.Errorf("columnardb: %w", err)
	}
	db.log = next
	return errors.Join(old.Close(), os.Remove(wal.Path(filepath.Join(db.dir, walDir), old.Seq())))
}

func removeFiles(db *DB, names []string) {
	for _, n := range names {
		_ = os.Remove(db.segmentPath(n))
	}
}

// sortVectors orders rows by the sort key, nulls first, keeping equal keys
// in insertion order.
func sortVectors(s *schema.Schema, vecs []*vector.Vector) []*vector.Vector {
	keys := make([]*vector.Vector, len(s.SortBy))
	for i, name := range s.SortBy {
		c, _ := s.Lookup(name)
		keys[i] = vecs[c.Index]
	}
	perm := make([]int, vecs[0].N)
	for i := range perm {
		perm[i] = i
	}
	slices.SortStableFunc(perm, func(a, b int) int {
		for _, k := range keys {
			if c := compareValues(k, a, b); c != 0 {
				return c
			}
		}
		return 0
	})
	out := make([]*vector.Vector, len(vecs))
	for i, v := range vecs {
		out[i] = v.Permute(perm)
	}
	return out
}

// compareValues orders rows a and b of v, nulls first.
func compareValues(v *vector.Vector, a, b int) int {
	na, nb := v.IsNull(a), v.IsNull(b)
	switch {
	case na && nb:
		return 0
	case na:
		return -1
	case nb:
		return 1
	}
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		return cmp.Compare(v.Ints[a], v.Ints[b])
	case schema.TypeFloat64:
		return cmp.Compare(v.Floats[a], v.Floats[b])
	case schema.TypeBool:
		x, y := v.Bools.Get(a), v.Bools.Get(b)
		switch {
		case x == y:
			return 0
		case !x:
			return -1
		}
		return 1
	}
	return cmp.Compare(v.Strs[a], v.Strs[b])
}
