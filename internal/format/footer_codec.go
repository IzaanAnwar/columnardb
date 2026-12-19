package format

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/schema"
)

type enc struct{ b []byte }

func (e *enc) uv(x uint64)     { e.b = binary.AppendUvarint(e.b, x) }
func (e *enc) sv(x int64)      { e.b = binary.AppendVarint(e.b, x) }
func (e *enc) u64(x uint64)    { e.b = binary.LittleEndian.AppendUint64(e.b, x) }
func (e *enc) u32(x uint32)    { e.b = binary.LittleEndian.AppendUint32(e.b, x) }
func (e *enc) u8(x uint8)      { e.b = append(e.b, x) }
func (e *enc) str(s string)    { e.uv(uint64(len(s))); e.b = append(e.b, s...) }
func (e *enc) region(r Region) { e.uv(r.Off); e.uv(r.Len); e.u32(r.CRC) }
func (e *enc) boolean(v bool) {
	if v {
		e.u8(1)
	} else {
		e.u8(0)
	}
}

func encodeFooter(f *Footer) []byte {
	e := &enc{}
	e.uv(uint64(f.Version))
	e.uv(f.Rows)
	e.uv(uint64(f.BlockRows))
	e.uv(uint64(len(f.SortedBy)))
	for _, s := range f.SortedBy {
		e.str(s)
	}
	e.uv(uint64(len(f.Columns)))
	for i := range f.Columns {
		c := &f.Columns[i]
		e.str(c.Name)
		e.str(string(c.Type))
		e.uv(c.Nulls)
		e.boolean(c.HasStats)
		e.u64(c.Min)
		e.u64(c.Max)
		e.boolean(c.HasStrStats)
		e.str(c.MinStr)
		e.str(c.MaxStr)
		e.u8(c.StrKind)
		e.uv(uint64(c.DictLen))
		e.region(c.DictOffs)
		e.region(c.DictData)
		e.uv(uint64(len(c.Chunks)))
		for j := range c.Chunks {
			k := &c.Chunks[j]
			e.u8(k.Enc)
			e.u8(packWidth(k))
			e.sv(k.Base)
			e.uv(uint64(k.Rows))
			e.uv(uint64(k.Nulls))
			e.boolean(k.HasStats)
			e.u64(k.Min)
			e.u64(k.Max)
			e.region(k.Data)
			e.region(k.Valid)
			e.region(k.Aux)
		}
	}
	return e.b
}

type dec struct {
	b   []byte
	err error
}

func (d *dec) fail() {
	if d.err == nil {
		d.err = fmt.Errorf("%w: truncated footer", ErrCorrupt)
	}
}

func (d *dec) uv() uint64 {
	if d.err != nil {
		return 0
	}
	x, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return x
}

func (d *dec) sv() int64 {
	if d.err != nil {
		return 0
	}
	x, n := binary.Varint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return x
}

func (d *dec) u64() uint64 {
	if d.err != nil || len(d.b) < 8 {
		d.fail()
		return 0
	}
	x := binary.LittleEndian.Uint64(d.b)
	d.b = d.b[8:]
	return x
}

func (d *dec) u32() uint32 {
	if d.err != nil || len(d.b) < 4 {
		d.fail()
		return 0
	}
	x := binary.LittleEndian.Uint32(d.b)
	d.b = d.b[4:]
	return x
}

func (d *dec) u8() uint8 {
	if d.err != nil || len(d.b) < 1 {
		d.fail()
		return 0
	}
	x := d.b[0]
	d.b = d.b[1:]
	return x
}

func (d *dec) str() string {
	n := d.uv()
	if d.err != nil || uint64(len(d.b)) < n {
		d.fail()
		return ""
	}
	s := string(d.b[:n])
	d.b = d.b[n:]
	return s
}

func (d *dec) region() Region { return Region{Off: d.uv(), Len: d.uv(), CRC: d.u32()} }

// count reads a length and rejects one larger than the bytes left could
// possibly describe, so a corrupt footer cannot trigger a huge allocation.
func (d *dec) count(minBytesEach int) int {
	n := d.uv()
	if d.err == nil && n > uint64(len(d.b)/minBytesEach+1) {
		d.err = fmt.Errorf("%w: implausible count %d in footer", ErrCorrupt, n)
	}
	if d.err != nil {
		return 0
	}
	return int(n)
}

// The fewest bytes a column or chunk record takes in the footer: counts are
// bounded by them, so a footer cannot ask for more records than it holds.
// A sort key names a column, so each one also stands for a column record.
const (
	minColumnBytes  = 38
	minChunkBytes   = 40
	minSortKeyBytes = 1 + minColumnBytes
)

func decodeFooter(b []byte) (*Footer, error) {
	d := &dec{b: b}
	f := &Footer{}
	f.Version = uint32(d.uv())
	f.Rows = d.uv()
	f.BlockRows = uint32(d.uv())
	ns := d.count(minSortKeyBytes)
	for i := 0; i < ns; i++ {
		f.SortedBy = append(f.SortedBy, d.str())
	}
	nc := d.count(minColumnBytes)
	f.Columns = make([]Column, nc)
	for i := 0; i < nc && d.err == nil; i++ {
		c := &f.Columns[i]
		c.Name = d.str()
		c.Type = schema.ColumnType(d.str())
		c.Nulls = d.uv()
		c.HasStats = d.u8() == 1
		c.Min = d.u64()
		c.Max = d.u64()
		c.HasStrStats = d.u8() == 1
		c.MinStr = d.str()
		c.MaxStr = d.str()
		c.StrKind = d.u8()
		c.DictLen = uint32(d.uv())
		c.DictOffs = d.region()
		c.DictData = d.region()
		nk := d.count(minChunkBytes)
		c.Chunks = make([]Chunk, nk)
		for j := 0; j < nk && d.err == nil; j++ {
			k := &c.Chunks[j]
			k.Enc = d.u8()
			unpackWidth(k, d.u8())
			k.Base = d.sv()
			k.Rows = uint32(d.uv())
			k.Nulls = uint32(d.uv())
			k.HasStats = d.u8() == 1
			k.Min = d.u64()
			k.Max = d.u64()
			k.Data = d.region()
			k.Valid = d.region()
			k.Aux = d.region()
		}
	}
	if d.err != nil {
		return nil, d.err
	}
	if f.Version != FormatVersion {
		return nil, fmt.Errorf("unsupported segment format version %d", f.Version)
	}
	if f.BlockRows == 0 || f.BlockRows%64 != 0 || f.BlockRows > MaxBlockRows {
		return nil, fmt.Errorf("%w: block size %d is not a multiple of 64 from 64 to %d", ErrCorrupt, f.BlockRows, MaxBlockRows)
	}
	if f.Rows > math.MaxInt || (f.Rows > 0 && len(f.Columns) == 0) {
		return nil, fmt.Errorf("%w: %d rows in %d columns", ErrCorrupt, f.Rows, len(f.Columns))
	}
	nb := f.NumBlocks()
	for i := range f.Columns {
		if len(f.Columns[i].Chunks) != nb {
			return nil, fmt.Errorf("%w: column %q has %d chunks, want %d", ErrCorrupt, f.Columns[i].Name, len(f.Columns[i].Chunks), nb)
		}
		for b := range f.Columns[i].Chunks {
			if int(f.Columns[i].Chunks[b].Rows) != f.BlockLen(b) {
				return nil, fmt.Errorf("%w: column %q block %d has %d rows, want %d", ErrCorrupt, f.Columns[i].Name, b, f.Columns[i].Chunks[b].Rows, f.BlockLen(b))
			}
		}
	}
	return f, nil
}

// packWidth stores a decimal chunk's exponent in the high nibble of its
// width byte, so the footer layout stays the same for every encoding and
// older readers fail on the unknown encoding rather than misparse.
func packWidth(k *Chunk) uint8 {
	if k.Enc == EncDecimal {
		return k.Width | k.Exp<<4
	}
	return k.Width
}

func unpackWidth(k *Chunk, b uint8) {
	k.Width = b
	if k.Enc == EncDecimal {
		k.Width, k.Exp = b&0x0f, b>>4
	}
}
