package engine

import (
	"context"
	"fmt"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// Stats describes how a datastore is stored. columnardb.Stats, which
// documents the fields, converts from it.
type Stats struct {
	Rows         int64
	DeletedRows  int64
	BufferedRows int64
	Bytes        int64
	Segments     []SegmentStats
	Columns      []ColumnStats
}

// SegmentStats describes one segment.
type SegmentStats struct {
	ID          uint64
	File        string
	Rows        int64
	DeletedRows int64
	Bytes       int64
	SortedBy    []string
}

// ColumnStats describes one column across every segment.
type ColumnStats struct {
	Name      string
	Type      schema.ColumnType
	Nulls     int64
	Bytes     int64
	RawBytes  int64
	Encodings map[string]int
}

// Stats reports rows, sizes and encodings, from segment footers only.
func (db *DB) Stats() (Stats, error) {
	snap, err := db.Snapshot()
	if err != nil {
		return Stats{}, err
	}
	defer snap.Release()
	buffered := int64(snap.buffered)
	st := Stats{BufferedRows: buffered}
	cols := map[string]*ColumnStats{}
	for _, c := range snap.Schema.Columns {
		st.Columns = append(st.Columns, ColumnStats{Name: c.Name, Type: c.Type, Encodings: map[string]int{}})
	}
	for i := range st.Columns {
		cols[st.Columns[i].Name] = &st.Columns[i]
	}
	for i, m := range snap.segments {
		f := snap.Parts[i].Seg.Footer
		st.Segments = append(st.Segments, SegmentStats{ID: m.ID, File: m.File, Rows: int64(m.Rows), DeletedRows: int64(m.Deleted), Bytes: m.Bytes, SortedBy: f.SortedBy})
		st.Rows += int64(m.Rows - m.Deleted)
		st.DeletedRows += int64(m.Deleted)
		st.Bytes += m.Bytes
		for c := range f.Columns {
			if cs := cols[f.Columns[c].Name]; cs != nil {
				addColumnStats(cs, &f.Columns[c], snap.Parts[i].Seg)
			}
		}
	}
	st.Rows += buffered
	return st, nil
}

var encodingNames = map[uint8]string{format.EncConst: "const", format.EncFOR: "for", format.EncPlain: "plain", format.EncBitmap: "bitmap"}

func addColumnStats(cs *ColumnStats, c *format.Column, seg *format.Segment) {
	cs.Nulls += int64(c.Nulls)
	cs.Bytes += int64(c.DictOffs.Len + c.DictData.Len)
	for b := range c.Chunks {
		k := &c.Chunks[b]
		cs.Bytes += int64(k.Data.Len + k.Valid.Len + k.Aux.Len)
		name := encodingNames[k.Enc]
		switch k.Enc {
		case format.EncFOR:
			name = fmt.Sprintf("for%d", int(k.Width)*8)
		case format.EncDecimal:
			name = fmt.Sprintf("dec%d", int(k.Width)*8)
		case format.EncRLE:
			name = fmt.Sprintf("rle%d", int(k.Width)*8)
		case format.EncIntDict:
			name = fmt.Sprintf("intdict%d/%d", int(k.Width)*8, int(k.CodeWidth())*8)
		}
		if c.StrKind == format.StrDict && k.Enc != format.EncPlain {
			name = "dict+" + name
		}
		cs.Encodings[name]++
		cs.RawBytes += rawBytes(c, k, seg, b)
	}
}

func rawBytes(c *format.Column, k *format.Chunk, seg *format.Segment, blk int) int64 {
	switch c.Type {
	case schema.TypeBool:
		return int64(k.Rows)
	case schema.TypeString:
		if c.StrKind == format.StrPlain {
			return int64(k.Data.Len) + 4*int64(k.Rows)
		}
		dict, err := seg.Dict(seg.ColumnIndex(c.Name))
		if err != nil || dict == nil || dict.Len() == 0 {
			return 0
		}
		avg := float64(c.DictData.Len) / float64(dict.Len())
		return int64(float64(k.Rows-k.Nulls)*avg) + 4*int64(k.Rows)
	}
	return 8 * int64(k.Rows)
}

// Verify reads every segment in full and checks every checksum, plus that
// the manifest and the segments agree.
func (db *DB) Verify(ctx context.Context) error {
	snap, err := db.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Release()
	for i, p := range snap.Parts {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := p.Seg.Verify(); err != nil {
			return fmt.Errorf("columnardb: segment %d of the snapshot: %w", i, err)
		}
		if err := checkSegmentTypes(p.Seg, snap.Schema); err != nil {
			return fmt.Errorf("columnardb: segment %d of the snapshot: %w", i, err)
		}
	}
	return nil
}
