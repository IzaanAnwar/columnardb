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
// crash recoverable: segment files reach the disk before the manifest that
// names them, and the log is dropped only after that manifest is durable.
func (db *DB) flushLocked() error {
	if db.mem == nil || db.mem.rows == 0 {
		return nil
	}
	if err := db.flushRows(); err != nil {
		return err
	}
	db.flushAt, db.flushErr = 0, nil
	return nil
}

func (db *DB) flushRows() error {
	m := db.man.Clone()
	written, err := db.writeBuffer(m)
	if err != nil {
		return err
	}
	if db.log.Size() == 0 && db.log.Err() == nil {
		// The buffer holds no row of the current log, only rows replayed
		// from earlier ones or, without a log, inserted unlogged: retiring
		// the earlier logs suffices, and the empty one stays in use. A log
		// that failed an append may hold a partial record, so it rotates.
		m.WALFlushed = db.log.Seq() - 1
		if _, err := db.commitManifest(m, written); err != nil {
			return err
		}
		db.mem.flushed(m.Schema)
		return nil
	}
	// The next log exists before the manifest retires the current one, so
	// no insert is ever acknowledged into a log recovery will discard.
	logDir := filepath.Join(db.dir, walDir)
	next, err := wal.Create(logDir, db.log.Seq()+1)
	if err != nil {
		removeFiles(db, written)
		return fmt.Errorf("columnardb: %w", err)
	}
	m.WALFlushed = db.log.Seq()
	synced, err := db.commitManifest(m, written)
	if err != nil {
		_ = next.Close()
		if db.broken == nil {
			_ = os.Remove(wal.Path(logDir, next.Seq()))
		}
		return err
	}
	db.mem.flushed(m.Schema)
	old := db.log
	db.log = next
	// Recovery deletes logs the manifest has retired, so a failure or a skip
	// here loses nothing.
	_ = old.Close()
	if synced {
		_ = os.Remove(wal.Path(logDir, old.Seq()))
	}
	return nil
}

// writeBuffer writes the buffered rows as segments, adding them to m, and
// returns their file names.
func (db *DB) writeBuffer(m *manifest.Manifest) ([]string, error) {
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
			return nil, err
		}
		written = append(written, seg.File)
		m.Segments = append(m.Segments, seg)
	}
	return written, nil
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
	name := manifest.SegmentFile(id)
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
		err = fsutil.Barrier(f)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = fsutil.Rename(tmp, path)
	}
	if err == nil {
		err = fsutil.OrderDir(filepath.Dir(path))
	}
	if err != nil {
		_ = os.Remove(tmp)
		return 0, err
	}
	return size, nil
}

// commitManifest publishes m. If it fails before the new manifest is in
// place, the new files in written are removed. If the manifest may already
// be in place, they are kept, since it names them, and the handle is broken
// until reopened. It reports whether the manifest's directory was synced:
// only then may files the old manifest names be removed.
func (db *DB) commitManifest(m *manifest.Manifest, written []string) (synced bool, err error) {
	if err := fsutil.SyncOtherDevices(db.dir, filepath.Join(db.dir, segmentsDir), filepath.Join(db.dir, walDir)); err != nil {
		removeFiles(db, written)
		return false, fmt.Errorf("columnardb: %w", err)
	}
	m.Generation++
	synced, err = manifest.Save(db.dir, m)
	if err != nil {
		if errors.Is(err, fsutil.ErrUnsynced) {
			db.broken = fmt.Errorf("columnardb: a commit may not be durable, reopen the datastore: %w", err)
			return false, db.broken
		}
		removeFiles(db, written)
		return false, fmt.Errorf("columnardb: %w", err)
	}
	info, err := os.Stat(filepath.Join(db.dir, manifest.FileName))
	if err != nil {
		err = fmt.Errorf("stat manifest: %w", err)
	} else {
		err = db.applyManifest(m, info)
	}
	if err != nil {
		// The manifest on disk has retired the log this handle writes to.
		db.broken = fmt.Errorf("columnardb: a commit is on disk but not loaded, reopen the datastore: %w", err)
		return false, db.broken
	}
	return synced, nil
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
