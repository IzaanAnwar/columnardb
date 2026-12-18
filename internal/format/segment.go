package format

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// Segment is an open, read-only segment. Its bytes are memory-mapped when
// it comes from a file, so opening is cheap and only the regions a query
// touches are ever paged in.
type Segment struct {
	Footer  *Footer
	data    []byte
	release func() error

	byName     map[string]int
	chunkCheck []atomic.Bool
	dictOnce   []sync.Once
	dicts      []*Dict
	dictErrs   []error
	skipChecks bool
}

// ChunkView is a chunk with its regions resolved to bytes.
type ChunkView struct {
	*Chunk
	Data, Valid, Aux []byte
}

// OpenOptions controls how a segment is opened.
type OpenOptions struct {
	// SkipChecksums disables lazy CRC checks of data regions. The footer is
	// always checked.
	SkipChecksums bool
}

// Open memory-maps the segment file at path.
func Open(path string, opts OpenOptions) (*Segment, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("format: open segment: %w", err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("format: stat segment: %w", err)
	}
	data, release, err := mapFile(f, st.Size())
	if err != nil {
		return nil, fmt.Errorf("format: map %s: %w", path, err)
	}
	s, err := newSegment(data, release, opts)
	if err != nil {
		_ = release()
		return nil, fmt.Errorf("format: %s: %w", path, err)
	}
	return s, nil
}

// FromBytes opens a segment held in memory.
func FromBytes(data []byte, opts OpenOptions) (*Segment, error) {
	if len(data) > 0 && uintptr(unsafe.Pointer(&data[0]))%regionAlign != 0 {
		aligned := make([]uint64, (len(data)+7)/8)
		buf := unsafe.Slice((*byte)(unsafe.Pointer(&aligned[0])), len(data))
		copy(buf, data)
		data = buf
	}
	return newSegment(data, func() error { return nil }, opts)
}

func newSegment(data []byte, release func() error, opts OpenOptions) (*Segment, error) {
	if !hostIsLittleEndian() {
		return nil, fmt.Errorf("format: big-endian hosts are not supported")
	}
	if len(data) < headerSize+trailerSize || !bytes.Equal(data[:headerSize], headerMagic[:]) {
		return nil, fmt.Errorf("%w: bad header", ErrCorrupt)
	}
	tr := data[len(data)-trailerSize:]
	if !bytes.Equal(tr[8:], trailerMagic[:]) {
		return nil, fmt.Errorf("%w: bad trailer", ErrCorrupt)
	}
	flen := uint64(binary.LittleEndian.Uint32(tr))
	if flen > uint64(len(data)-headerSize-trailerSize) {
		return nil, fmt.Errorf("%w: footer length %d out of range", ErrCorrupt, flen)
	}
	footerBytes := data[uint64(len(data)-trailerSize)-flen : len(data)-trailerSize]
	if crc32.Checksum(footerBytes, castagnoli) != binary.LittleEndian.Uint32(tr[4:]) {
		return nil, fmt.Errorf("%w: footer checksum mismatch", ErrCorrupt)
	}
	f, err := decodeFooter(footerBytes)
	if err != nil {
		return nil, err
	}
	s := &Segment{Footer: f, data: data, release: release, skipChecks: opts.SkipChecksums}
	limit := uint64(len(data)) - trailerSize - flen
	if err := s.checkBounds(limit); err != nil {
		return nil, err
	}
	nc := len(f.Columns)
	s.byName = make(map[string]int, nc)
	for i, c := range f.Columns {
		s.byName[c.Name] = i
	}
	s.chunkCheck = make([]atomic.Bool, nc*f.NumBlocks())
	s.dictOnce = make([]sync.Once, nc)
	s.dicts = make([]*Dict, nc)
	s.dictErrs = make([]error, nc)
	return s, nil
}

func (s *Segment) checkBounds(limit uint64) error {
	inBounds := func(r Region) bool {
		return r.Len == 0 || (r.Off >= headerSize && r.Off <= limit && r.Len <= limit-r.Off && r.Off%regionAlign == 0)
	}
	for _, c := range s.Footer.Columns {
		if !inBounds(c.DictOffs) || !inBounds(c.DictData) {
			return fmt.Errorf("%w: column %q dictionary out of bounds", ErrCorrupt, c.Name)
		}
		if err := checkColumn(&c); err != nil {
			return fmt.Errorf("%w: column %q: %v", ErrCorrupt, c.Name, err)
		}
		for b, k := range c.Chunks {
			if !inBounds(k.Data) || !inBounds(k.Valid) || !inBounds(k.Aux) {
				return fmt.Errorf("%w: column %q block %d out of bounds", ErrCorrupt, c.Name, b)
			}
			if err := checkChunkShape(&c, &k); err != nil {
				return fmt.Errorf("%w: column %q block %d: %v", ErrCorrupt, c.Name, b, err)
			}
		}
	}
	return nil
}

func checkChunkShape(c *Column, k *Chunk) error {
	rows := uint64(k.Rows)
	if k.Nulls > k.Rows || (k.Nulls == 0) != (k.Valid.Len == 0) {
		return fmt.Errorf("%d of %d rows null with %d validity bytes", k.Nulls, k.Rows, k.Valid.Len)
	}
	if k.Valid.Len != 0 && k.Valid.Len != uint64(bitsetBytes(rows)) {
		return fmt.Errorf("validity is %d bytes, want %d", k.Valid.Len, bitsetBytes(rows))
	}
	if !encodingFits(c, k) {
		return fmt.Errorf("encoding %d does not belong on a %s column", k.Enc, c.Type)
	}
	switch k.Enc {
	case EncConst:
	case EncFOR:
		if k.Width != 1 && k.Width != 2 && k.Width != 4 && k.Width != 8 {
			return fmt.Errorf("bad width %d", k.Width)
		}
		if k.Data.Len != rows*uint64(k.Width) {
			return fmt.Errorf("data is %d bytes, want %d", k.Data.Len, rows*uint64(k.Width))
		}
	case EncDecimal:
		if k.Width != 1 && k.Width != 2 && k.Width != 4 {
			return fmt.Errorf("bad decimal width %d", k.Width)
		}
		if err := checkDecimalStats(k); err != nil {
			return err
		}
		if k.Data.Len != rows*uint64(k.Width) {
			return fmt.Errorf("data is %d bytes, want %d", k.Data.Len, rows*uint64(k.Width))
		}
	case EncBitmap:
		if k.Data.Len != uint64(bitsetBytes(rows)) {
			return fmt.Errorf("bitmap is %d bytes, want %d", k.Data.Len, bitsetBytes(rows))
		}
	case EncPlain:
		if k.Aux.Len == 0 && k.Data.Len != rows*8 {
			return fmt.Errorf("float data is %d bytes, want %d", k.Data.Len, rows*8)
		}
		if k.Aux.Len != 0 && k.Aux.Len != (rows+1)*4 {
			return fmt.Errorf("string offsets are %d bytes, want %d", k.Aux.Len, (rows+1)*4)
		}
	default:
		return fmt.Errorf("unknown encoding %d", k.Enc)
	}
	return nil
}

// encodingFits keeps every reader, which picks its layout from the column
// type and the encoding, from meeting a combination it would misread.
func encodingFits(c *Column, k *Chunk) bool {
	switch c.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		return k.Enc == EncConst || k.Enc == EncFOR
	case schema.TypeFloat64:
		return k.Enc == EncConst || k.Enc == EncDecimal || (k.Enc == EncPlain && k.Aux.Len == 0)
	case schema.TypeBool:
		return k.Enc == EncBitmap || (k.Enc == EncConst && (k.Base == 0 || k.Base == 1))
	case schema.TypeString:
		if c.StrKind == StrPlain {
			return k.Enc == EncPlain && k.Aux.Len != 0
		}
		// Dictionary codes: a constant must name an entry; FOR codes are
		// checked against the dictionary when the chunk is first read.
		return (k.Enc == EncConst && (!k.HasStats || (k.Base >= 0 && k.Base < int64(c.DictLen)))) ||
			(k.Enc == EncFOR && k.Base >= 0 && k.Width <= 4)
	}
	return false
}

// checkColumn holds a column's own fields to what its type allows.
func checkColumn(c *Column) error {
	switch c.Type {
	case schema.TypeString:
		if c.StrKind != StrDict && c.StrKind != StrPlain {
			return fmt.Errorf("string kind %d", c.StrKind)
		}
		if c.StrKind == StrDict && c.DictLen > 0 && c.DictOffs.Len != 4*(uint64(c.DictLen)+1) {
			return fmt.Errorf("dictionary of %d entries has %d offset bytes", c.DictLen, c.DictOffs.Len)
		}
	case schema.TypeInt64, schema.TypeTimestamp, schema.TypeFloat64, schema.TypeBool:
		if c.StrKind != 0 || c.DictLen != 0 || c.DictOffs.Len != 0 || c.DictData.Len != 0 {
			return fmt.Errorf("dictionary on a %s column", c.Type)
		}
	default:
		return fmt.Errorf("unknown type %q", c.Type)
	}
	return nil
}

// checkDecimalStats ties a decimal chunk's base and offsets to its stats:
// the base is the integer the writer picks for the minimum and the maximum
// is an offset the width can hold, so a damaged base can neither shift
// values nor defeat pruning.
func checkDecimalStats(k *Chunk) error {
	if !k.HasStats {
		return fmt.Errorf("decimal chunk without values")
	}
	maxD := int64(1)<<(8*int64(k.Width)) - 1
	p := pow10[k.Exp]
	if base, ok := toDecimal(k.MinFloat(), p); !ok || base != k.Base {
		return fmt.Errorf("decimal base %d is not the minimum's integer", k.Base)
	}
	n, ok := toDecimal(k.MaxFloat(), p)
	if !ok || n < k.Base || n-k.Base > maxD {
		return fmt.Errorf("decimal chunk maximum is not reachable from base %d", k.Base)
	}
	return nil
}

func bitsetBytes(rows uint64) int { return int((rows+63)/64) * 8 }

// Close releases the segment's memory. No view obtained from it may be used
// afterwards.
func (s *Segment) Close() error { return s.release() }

// ColumnIndex returns the position of a column, or -1 if the segment has
// no such column (it was added to the schema after this segment).
func (s *Segment) ColumnIndex(name string) int {
	if i, ok := s.byName[name]; ok {
		return i
	}
	return -1
}

// Size returns the segment's size in bytes.
func (s *Segment) Size() int { return len(s.data) }

func (s *Segment) bytesOf(r Region) []byte {
	if r.Len == 0 {
		return nil
	}
	return s.data[r.Off : r.Off+r.Len : r.Off+r.Len]
}

func (s *Segment) checked(r Region) ([]byte, error) {
	if s.skipChecks {
		return s.bytesOf(r), nil
	}
	return s.verified(r)
}

func (s *Segment) verified(r Region) ([]byte, error) {
	b := s.bytesOf(r)
	if b != nil && crc32.Checksum(b, castagnoli) != r.CRC {
		return nil, fmt.Errorf("%w: checksum mismatch at offset %d", ErrCorrupt, r.Off)
	}
	return b, nil
}

// Chunk returns column col's chunk for block blk. Its regions are checksum
// verified the first time they are read in this process.
func (s *Segment) Chunk(col, blk int) (ChunkView, error) {
	k := &s.Footer.Columns[col].Chunks[blk]
	v := ChunkView{Chunk: k}
	flag := &s.chunkCheck[col*s.Footer.NumBlocks()+blk]
	if flag.Load() {
		v.Data, v.Valid, v.Aux = s.bytesOf(k.Data), s.bytesOf(k.Valid), s.bytesOf(k.Aux)
		return v, nil
	}
	var err error
	if v.Data, err = s.checked(k.Data); err != nil {
		return v, err
	}
	if v.Valid, err = s.checked(k.Valid); err != nil {
		return v, err
	}
	if v.Aux, err = s.checked(k.Aux); err != nil {
		return v, err
	}
	if v.Aux != nil {
		if err := validateOffsets(View[uint32](v.Aux), len(v.Data)); err != nil {
			return v, fmt.Errorf("column %q block %d: %w", s.Footer.Columns[col].Name, blk, err)
		}
	}
	if c := &s.Footer.Columns[col]; c.Type == schema.TypeString && c.StrKind == StrDict && k.Enc == EncFOR {
		if top := uint64(k.Base) + maxOffset(v.Data, k.Width); top >= uint64(c.DictLen) {
			return v, fmt.Errorf("%w: column %q block %d: dictionary code %d of %d entries", ErrCorrupt, c.Name, blk, top, c.DictLen)
		}
	}
	flag.Store(true)
	return v, nil
}

// Verify checks every checksum in the segment, even when it was opened
// without them.
func (s *Segment) Verify() error {
	for c := range s.Footer.Columns {
		col := &s.Footer.Columns[c]
		if _, err := s.verified(col.DictOffs); err != nil {
			return fmt.Errorf("column %q dictionary: %w", col.Name, err)
		}
		if _, err := s.verified(col.DictData); err != nil {
			return fmt.Errorf("column %q dictionary: %w", col.Name, err)
		}
		for b := range col.Chunks {
			k := &col.Chunks[b]
			for _, r := range []Region{k.Data, k.Valid, k.Aux} {
				if _, err := s.verified(r); err != nil {
					return fmt.Errorf("column %q block %d: %w", col.Name, b, err)
				}
			}
		}
	}
	return nil
}

func maxOffset(data []byte, width uint8) uint64 {
	switch width {
	case 1:
		return maxOf(View[uint8](data))
	case 2:
		return maxOf(View[uint16](data))
	}
	return maxOf(View[uint32](data))
}

func maxOf[T Unsigned](d []T) uint64 {
	var m T
	for _, x := range d {
		m = max(m, x)
	}
	return uint64(m)
}
