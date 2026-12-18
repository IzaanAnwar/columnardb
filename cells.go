package columnardb

import (
	"cmp"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// cellReader reads single values of one column chunk. It serves late
// materialization: after sorting, only the winning rows are read.
type cellReader struct {
	typ    schema.ColumnType
	valid  []uint64
	ints   func(int) int64
	floats func(int) float64
	bools  func(int) bool
	strs   func(int) string
	isGone bool
}

func newCellReader(seg *format.Segment, col int, typ schema.ColumnType, blk int) (*cellReader, error) {
	r := &cellReader{typ: typ}
	if col < 0 {
		r.isGone = true
		return r, nil
	}
	cv, err := seg.Chunk(col, blk)
	if err != nil {
		return nil, err
	}
	r.valid = format.Words(cv.Valid)
	switch typ {
	case schema.TypeInt64, schema.TypeTimestamp:
		r.ints = format.IntReader(cv)
	case schema.TypeFloat64:
		r.floats = format.FloatReader(cv)
	case schema.TypeBool:
		r.bools = format.BoolReader(cv)
	case schema.TypeString:
		dict, err := seg.Dict(col)
		if err != nil {
			return nil, err
		}
		r.strs = format.StringReader(cv, dict)
	}
	return r, nil
}

func (r *cellReader) isNull(i int) bool {
	return r.isGone || (r.valid != nil && r.valid[i>>6]&(1<<(uint(i)&63)) == 0)
}

func (r *cellReader) appendTo(v *vector.Vector, i int) {
	if r.isNull(i) {
		v.AppendNull()
		return
	}
	switch r.typ {
	case schema.TypeInt64, schema.TypeTimestamp:
		v.AppendInt(r.ints(i))
	case schema.TypeFloat64:
		v.AppendFloat(r.floats(i))
	case schema.TypeBool:
		v.AppendBool(r.bools(i))
	case schema.TypeString:
		v.AppendString(r.strs(i))
	}
}

// value returns the value boxed, with timestamps as epoch milliseconds so
// that group keys compare and encode like the integers they are stored as.
func (r *cellReader) value(i int) any {
	if r.isNull(i) {
		return nil
	}
	switch r.typ {
	case schema.TypeInt64, schema.TypeTimestamp:
		return r.ints(i)
	case schema.TypeFloat64:
		return r.floats(i)
	case schema.TypeBool:
		return r.bools(i)
	}
	return r.strs(i)
}

func (r *cellReader) key(i int) sortKey {
	if r.isNull(i) {
		return sortKey{isNull: true}
	}
	switch r.typ {
	case schema.TypeInt64, schema.TypeTimestamp:
		return sortKey{i: r.ints(i)}
	case schema.TypeFloat64:
		return sortKey{f: r.floats(i)}
	case schema.TypeBool:
		if r.bools(i) {
			return sortKey{i: 1}
		}
		return sortKey{}
	}
	return sortKey{s: r.strs(i)}
}

// sortKey is one value used for ordering; only the field matching the
// column's type is set.
type sortKey struct {
	isNull bool
	i      int64
	f      float64
	s      string
}

func compareKeys(t schema.ColumnType, a, b sortKey) int {
	switch {
	case a.isNull && b.isNull:
		return 0
	case a.isNull:
		return -1
	case b.isNull:
		return 1
	}
	switch t {
	case schema.TypeFloat64:
		return cmp.Compare(a.f, b.f)
	case schema.TypeString:
		return cmp.Compare(a.s, b.s)
	}
	return cmp.Compare(a.i, b.i)
}

type readerKey struct {
	seg *format.Segment
	col int
	blk int
}

// readerCache reuses cell readers while materializing rows in any order.
type readerCache map[readerKey]*cellReader

func (c readerCache) get(seg *format.Segment, name string, typ schema.ColumnType, blk int) (*cellReader, error) {
	col := seg.ColumnIndex(name)
	k := readerKey{seg, col, blk}
	if r, ok := c[k]; ok {
		return r, nil
	}
	r, err := newCellReader(seg, col, typ, blk)
	if err != nil {
		return nil, err
	}
	c[k] = r
	return r, nil
}
