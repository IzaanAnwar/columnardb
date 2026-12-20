package format

import (
	"fmt"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// AppendBlock appends the rows of block blk selected by sel (nil selects
// every row) from column col to dst.
func (s *Segment) AppendBlock(dst *vector.Vector, col, blk int, sel bitset.Bits) error {
	if c := &s.Footer.Columns[col]; c.Type != dst.Type {
		return fmt.Errorf("%w: column %q holds %s, not %s", ErrCorrupt, c.Name, c.Type, dst.Type)
	}
	cv, err := s.Chunk(col, blk)
	if err != nil {
		return err
	}
	cv, release := Expanded(cv)
	defer release()
	var dict *Dict
	if s.Footer.Columns[col].StrKind == StrDict {
		if dict, err = s.Dict(col); err != nil {
			return err
		}
	}
	n := int(cv.Rows)
	valid := Words(cv.Valid)
	each := func(fn func(i int)) {
		if sel == nil {
			for i := 0; i < n; i++ {
				fn(i)
			}
			return
		}
		sel.ForEach(fn)
	}
	isNull := func(i int) bool { return valid != nil && valid[i>>6]&(1<<(uint(i)&63)) == 0 }

	switch dst.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		get := IntReader(cv)
		each(func(i int) {
			if isNull(i) {
				dst.AppendNull()
			} else {
				dst.AppendInt(get(i))
			}
		})
	case schema.TypeFloat64:
		get := FloatReader(cv)
		each(func(i int) {
			if isNull(i) {
				dst.AppendNull()
			} else {
				dst.AppendFloat(get(i))
			}
		})
	case schema.TypeBool:
		get := BoolReader(cv)
		each(func(i int) {
			if isNull(i) {
				dst.AppendNull()
			} else {
				dst.AppendBool(get(i))
			}
		})
	case schema.TypeString:
		get := StringReader(cv, dict)
		each(func(i int) {
			if isNull(i) {
				dst.AppendNull()
			} else {
				dst.AppendString(get(i))
			}
		})
	}
	return nil
}

// IntReader returns a function reading row i of an integer chunk (or the
// codes of a dictionary string chunk). On runs the function keeps a cursor,
// so it must not be shared between goroutines, and a caller reading most
// of the block's rows is faster expanding them first (see Expanded).
func IntReader(cv ChunkView) func(i int) int64 {
	base := cv.Base
	switch cv.Enc {
	case EncConst:
		return func(int) int64 { return base }
	case EncRLE:
		return runReader(cv)
	case EncIntDict:
		return intDictReader(cv)
	}
	switch cv.Width {
	case 1:
		d := View[uint8](cv.Data)
		return func(i int) int64 { return base + int64(d[i]) }
	case 2:
		d := View[uint16](cv.Data)
		return func(i int) int64 { return base + int64(d[i]) }
	case 4:
		d := View[uint32](cv.Data)
		return func(i int) int64 { return base + int64(d[i]) }
	default:
		d := View[uint64](cv.Data)
		return func(i int) int64 { return int64(uint64(base) + d[i]) }
	}
}

// FloatReader returns a function reading row i of a float chunk.
func FloatReader(cv ChunkView) func(i int) float64 {
	switch cv.Enc {
	case EncConst:
		c := math.Float64frombits(uint64(cv.Base))
		return func(int) float64 { return c }
	case EncDecimal:
		return decimalReader(cv)
	}
	d := View[float64](cv.Data)
	return func(i int) float64 { return d[i] }
}

// GatherFloats sets dst[i] to row rows[i] of a float chunk, decoded as
// FloatReader decodes it.
func GatherFloats(cv ChunkView, rows []int32, dst []float64) {
	dst = dst[:len(rows)]
	switch cv.Enc {
	case EncConst:
		x := math.Float64frombits(uint64(cv.Base))
		for i := range dst {
			dst[i] = x
		}
	case EncDecimal:
		p := pow10[cv.Exp]
		switch cv.Width {
		case 1:
			gatherDecimals(View[uint8](cv.Data), cv.Base, p, rows, dst)
		case 2:
			gatherDecimals(View[uint16](cv.Data), cv.Base, p, rows, dst)
		default:
			gatherDecimals(View[uint32](cv.Data), cv.Base, p, rows, dst)
		}
	default:
		d := View[float64](cv.Data)
		for i, r := range rows {
			dst[i] = d[r]
		}
	}
}

func gatherDecimals[T Unsigned](d []T, base int64, p float64, rows []int32, dst []float64) {
	for i, r := range rows {
		dst[i] = decodeDecimal(base+int64(d[r]), p)
	}
}

func decimalReader(cv ChunkView) func(i int) float64 {
	switch cv.Width {
	case 1:
		return decimalReaderOf(View[uint8](cv.Data), cv.Base, pow10[cv.Exp])
	case 2:
		return decimalReaderOf(View[uint16](cv.Data), cv.Base, pow10[cv.Exp])
	default:
		return decimalReaderOf(View[uint32](cv.Data), cv.Base, pow10[cv.Exp])
	}
}

func decimalReaderOf[T Unsigned](d []T, base int64, p float64) func(i int) float64 {
	return func(i int) float64 { return decodeDecimal(base+int64(d[i]), p) }
}

// BoolReader returns a function reading row i of a bool chunk.
func BoolReader(cv ChunkView) func(i int) bool {
	if cv.Enc == EncConst {
		c := cv.Base == 1
		return func(int) bool { return c }
	}
	w := Words(cv.Data)
	return func(i int) bool { return w[i>>6]&(1<<(uint(i)&63)) != 0 }
}

// StringReader returns a function reading row i of a string chunk as a
// copied string.
func StringReader(cv ChunkView, dict *Dict) func(i int) string {
	if dict != nil {
		code := IntReader(cv)
		return func(i int) string { return dict.String(int(code(i))) }
	}
	offs := View[uint32](cv.Aux)
	data := cv.Data
	return func(i int) string { return string(data[offs[i]:offs[i+1]]) }
}

// StringBytesReader is StringReader without the copy; the bytes belong to
// the segment and must not outlive it.
func StringBytesReader(cv ChunkView, dict *Dict) func(i int) []byte {
	if dict != nil {
		code := IntReader(cv)
		return func(i int) []byte { return dict.Bytes(int(code(i))) }
	}
	offs := View[uint32](cv.Aux)
	data := cv.Data
	return func(i int) []byte { return data[offs[i]:offs[i+1]] }
}

// DecodeColumn decodes every row of column col whose bit is not set in
// deleted (nil deletes nothing).
func (s *Segment) DecodeColumn(col int, t schema.ColumnType, deleted bitset.Bits) (*vector.Vector, error) {
	out := vector.New(t, int(s.Footer.Rows))
	br := int(s.Footer.BlockRows)
	for b := 0; b < s.Footer.NumBlocks(); b++ {
		var sel bitset.Bits
		if deleted != nil {
			n := s.Footer.BlockLen(b)
			sel = bitset.Ones(n)
			sel.AndNot(deleted.Slice(b*br, n))
		}
		if col < 0 {
			appendNulls(out, s.Footer.BlockLen(b), sel)
			continue
		}
		if err := s.AppendBlock(out, col, b, sel); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func appendNulls(v *vector.Vector, n int, sel bitset.Bits) {
	if sel != nil {
		n = sel.Count()
	}
	for i := 0; i < n; i++ {
		v.AppendNull()
	}
}
