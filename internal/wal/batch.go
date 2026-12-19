package wal

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// AppendBatch encodes a batch of rows (one vector per column, in schema
// order) onto dst.
func AppendBatch(dst []byte, vecs []*vector.Vector) []byte {
	n := 0
	if len(vecs) > 0 {
		n = vecs[0].N
	}
	dst = binary.AppendUvarint(dst, uint64(n))
	dst = binary.AppendUvarint(dst, uint64(len(vecs)))
	for _, v := range vecs {
		if v.Valid == nil {
			dst = append(dst, 0)
		} else {
			dst = append(dst, 1)
			dst = appendWords(dst, v.Valid[:bitset.Words(n)])
		}
		switch v.Type {
		case schema.TypeInt64, schema.TypeTimestamp:
			for _, x := range v.Ints[:n] {
				dst = binary.LittleEndian.AppendUint64(dst, uint64(x))
			}
		case schema.TypeFloat64:
			for _, x := range v.Floats[:n] {
				dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(x))
			}
		case schema.TypeBool:
			dst = appendWords(dst, v.Bools[:bitset.Words(n)])
		case schema.TypeString:
			for _, s := range v.Strs[:n] {
				dst = binary.AppendUvarint(dst, uint64(len(s)))
				dst = append(dst, s...)
			}
		}
	}
	return dst
}

func appendWords(dst []byte, words []uint64) []byte {
	for _, w := range words {
		dst = binary.LittleEndian.AppendUint64(dst, w)
	}
	return dst
}

type reader struct {
	b   []byte
	err error
}

func (r *reader) fail() {
	if r.err == nil {
		r.err = fmt.Errorf("wal: truncated batch")
	}
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	x, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.fail()
		return 0
	}
	r.b = r.b[n:]
	return x
}

func (r *reader) u64() uint64 {
	if r.err != nil || len(r.b) < 8 {
		r.fail()
		return 0
	}
	x := binary.LittleEndian.Uint64(r.b)
	r.b = r.b[8:]
	return x
}

func (r *reader) take(n uint64) []byte {
	if r.err != nil || uint64(len(r.b)) < n {
		r.fail()
		return nil
	}
	b := r.b[:n]
	r.b = r.b[n:]
	return b
}

// fitsColumn checks that a column of n values fits in the rest of the
// record before anything is allocated for it, so a corrupt count cannot
// demand more memory than the record holds: a value takes at least 8
// bytes, a bool a bit and a string its one-byte length.
func (r *reader) fitsColumn(t schema.ColumnType, n int) bool {
	switch t {
	case schema.TypeBool:
		return r.fitsWords(n/64 + min(n%64, 1))
	case schema.TypeString:
		return r.fits(n)
	}
	return r.fitsWords(n)
}

// fitsWords checks that n more 8-byte words exist. It divides rather than
// multiplies, which could overflow.
func (r *reader) fitsWords(n int) bool {
	if r.err == nil && n > len(r.b)/8 {
		r.err = fmt.Errorf("%w: wal batch needs %d more words, has %d bytes", format.ErrCorrupt, n, len(r.b))
	}
	return r.err == nil
}

// fits checks that n more bytes exist.
func (r *reader) fits(n int) bool {
	if r.err == nil && n > len(r.b) {
		r.err = fmt.Errorf("%w: wal batch needs %d more bytes, has %d", format.ErrCorrupt, n, len(r.b))
	}
	return r.err == nil
}

func (r *reader) words(n int) bitset.Bits {
	w := make(bitset.Bits, bitset.Words(n))
	for i := range w {
		w[i] = r.u64()
	}
	return w
}

// DecodeBatch decodes a batch written by AppendBatch for columns of the
// given types.
func DecodeBatch(payload []byte, types []schema.ColumnType) ([]*vector.Vector, error) {
	r := &reader{b: payload}
	n64 := r.uvarint()
	cols := r.uvarint()
	if r.err == nil && cols != uint64(len(types)) {
		return nil, fmt.Errorf("wal: batch has %d columns, schema has %d", cols, len(types))
	}
	if r.err == nil && (n64 > uint64(len(payload))*8 || n64 > math.MaxInt) {
		return nil, fmt.Errorf("wal: implausible row count %d", n64)
	}
	n := int(n64)
	vecs := make([]*vector.Vector, len(types))
	for c, t := range types {
		v := &vector.Vector{Type: t, N: n}
		if flag := r.take(1); flag != nil && flag[0] == 1 && r.fitsColumn(schema.TypeBool, n) {
			v.Valid = r.words(n)
		}
		if !r.fitsColumn(t, n) {
			return nil, r.err
		}
		switch t {
		case schema.TypeInt64, schema.TypeTimestamp:
			v.Ints = make([]int64, n)
			for i := range v.Ints {
				v.Ints[i] = int64(r.u64())
			}
		case schema.TypeFloat64:
			v.Floats = make([]float64, n)
			for i := range v.Floats {
				v.Floats[i] = math.Float64frombits(r.u64())
			}
		case schema.TypeBool:
			v.Bools = r.words(n)
		case schema.TypeString:
			v.Strs = make([]string, n)
			for i := range v.Strs {
				v.Strs[i] = string(r.take(r.uvarint()))
			}
		}
		if r.err != nil {
			return nil, r.err
		}
		vecs[c] = v
	}
	return vecs, nil
}
