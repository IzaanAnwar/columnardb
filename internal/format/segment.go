package format

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/fsutil"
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

// Part is a segment as a reader scans it: its rows less those its deletion
// vector marks. Rows still in memory are parts with no deletions.
type Part struct {
	Seg     *Segment
	Deleted bitset.Bits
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
	f, err := fsutil.OpenShared(path)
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
	if err := s.indexColumns(); err != nil {
		return nil, err
	}
	nc := len(f.Columns)
	s.chunkCheck = make([]atomic.Bool, nc*f.NumBlocks())
	s.dictOnce = make([]sync.Once, nc)
	s.dicts = make([]*Dict, nc)
	s.dictErrs = make([]error, nc)
	return s, nil
}

// indexColumns maps names to columns. The writer takes names and sort keys
// from a validated schema, so both are distinct and every key is a column.
func (s *Segment) indexColumns() error {
	f := s.Footer
	s.byName = make(map[string]int, len(f.Columns))
	for i, c := range f.Columns {
		if _, dup := s.byName[c.Name]; dup {
			return fmt.Errorf("%w: column %q appears twice", ErrCorrupt, c.Name)
		}
		s.byName[c.Name] = i
	}
	keys := make(map[string]bool, len(f.SortedBy))
	for _, k := range f.SortedBy {
		if _, ok := s.byName[k]; !ok || keys[k] {
			return fmt.Errorf("%w: sort key %q is not a distinct column", ErrCorrupt, k)
		}
		keys[k] = true
	}
	return nil
}

func (s *Segment) checkBounds(limit uint64) error {
	inBounds := func(r Region) bool {
		return r.Len == 0 || (r.Off >= headerSize && r.Off <= limit && r.Len <= limit-r.Off && r.Off%regionAlign == 0)
	}
	for i := range s.Footer.Columns {
		c := &s.Footer.Columns[i]
		if !inBounds(c.DictOffs) || !inBounds(c.DictData) {
			return fmt.Errorf("%w: column %q dictionary out of bounds", ErrCorrupt, c.Name)
		}
		for b := range c.Chunks {
			k := &c.Chunks[b]
			if !inBounds(k.Data) || !inBounds(k.Valid) || !inBounds(k.Aux) {
				return fmt.Errorf("%w: column %q block %d out of bounds", ErrCorrupt, c.Name, b)
			}
			if err := checkChunkShape(c, k); err != nil {
				return fmt.Errorf("%w: column %q block %d: %v", ErrCorrupt, c.Name, b, err)
			}
		}
		if err := checkColumn(c); err != nil {
			return fmt.Errorf("%w: column %q: %v", ErrCorrupt, c.Name, err)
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
	if k.Aux.Len != 0 && k.Enc != EncPlain && k.Enc != EncRLE && k.Enc != EncIntDict {
		return fmt.Errorf("encoding %d with %d auxiliary bytes", k.Enc, k.Aux.Len)
	}
	if err := checkStats(c, k); err != nil {
		return err
	}
	switch k.Enc {
	case EncConst:
	case EncFOR:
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
	case EncRLE:
		runs := k.Aux.Len / 2
		if rows > maxRLERows || k.Aux.Len%2 != 0 || runs < 2 || runs > rows {
			return fmt.Errorf("%d bytes of run ends for %d rows", k.Aux.Len, rows)
		}
		if k.Data.Len != runs*uint64(k.Width) {
			return fmt.Errorf("run values are %d bytes, want %d", k.Data.Len, runs*uint64(k.Width))
		}
	case EncIntDict:
		if k.Width == 0 {
			return fmt.Errorf("dictionary of width 0")
		}
		values := k.Aux.Len / uint64(k.Width)
		if k.Aux.Len%uint64(k.Width) != 0 || values < 2 || values > rows {
			return fmt.Errorf("%d dictionary bytes of width %d for %d rows", k.Aux.Len, k.Width, rows)
		}
		if k.Data.Len != rows*uint64(k.CodeWidth()) {
			return fmt.Errorf("codes are %d bytes, want %d", k.Data.Len, rows*uint64(k.CodeWidth()))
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
		return k.Enc == EncConst || k.Enc == EncFOR || k.Enc == EncRLE || k.Enc == EncIntDict
	case schema.TypeFloat64:
		return k.Enc == EncConst || k.Enc == EncDecimal || (k.Enc == EncPlain && k.Aux.Len == 0)
	case schema.TypeBool:
		return k.Enc == EncBitmap || k.Enc == EncConst
	case schema.TypeString:
		if c.StrKind == StrPlain {
			return k.Enc == EncPlain && k.Aux.Len != 0
		}
		return k.Enc == EncConst || k.Enc == EncFOR || k.Enc == EncRLE || k.Enc == EncIntDict
	}
	return false
}

// checkStats holds a chunk's statistics to what the writer records. Readers
// take dictionary codes, constants and group key widths from them, and a
// FOR chunk's offsets are held to them when it is first read.
func checkStats(c *Column, k *Chunk) error {
	if k.HasStats != (k.Nulls < k.Rows) {
		return fmt.Errorf("statistics flag %t with %d of %d rows null", k.HasStats, k.Nulls, k.Rows)
	}
	if !k.HasStats {
		if k.Base != 0 || k.Min != 0 || k.Max != 0 || (k.Enc != EncConst && c.StrKind != StrPlain) {
			return fmt.Errorf("a block of nulls with encoding %d, base %d and statistics %d to %d", k.Enc, k.Base, k.Min, k.Max)
		}
		return nil
	}
	if k.Enc == EncConst && (uint64(k.Base) != k.Min || k.Min != k.Max) {
		return fmt.Errorf("constant %d with statistics %d to %d", k.Base, k.Min, k.Max)
	}
	lo, hi, ok := codeDomain(c)
	if !ok {
		return nil
	}
	minV, maxV := int64(k.Min), int64(k.Max)
	if minV < lo || minV > maxV || maxV > hi {
		return fmt.Errorf("statistics %d to %d outside %d to %d", minV, maxV, lo, hi)
	}
	if (k.Enc == EncFOR || k.Enc == EncRLE || k.Enc == EncIntDict) && (k.Base != minV || minV == maxV || k.Width != ByteWidth(k.Max-k.Min)) {
		return fmt.Errorf("base %d and width %d do not frame statistics %d to %d", k.Base, k.Width, minV, maxV)
	}
	return nil
}

// codeDomain returns the range of the integers a column's chunks store, or
// false for floats and plain strings.
func codeDomain(c *Column) (lo, hi int64, ok bool) {
	switch {
	case c.Type == schema.TypeInt64 || c.Type == schema.TypeTimestamp:
		return math.MinInt64, math.MaxInt64, true
	case c.Type == schema.TypeBool:
		return 0, 1, true
	case c.Type == schema.TypeString && c.StrKind == StrDict:
		return 0, int64(c.DictLen) - 1, true
	}
	return 0, 0, false
}

// checkColumn holds a column's own fields to what its type allows and its
// statistics to those of its chunks.
func checkColumn(c *Column) error {
	switch c.Type {
	case schema.TypeString:
		if c.StrKind != StrDict && c.StrKind != StrPlain {
			return fmt.Errorf("string kind %d", c.StrKind)
		}
		var offs uint64
		if c.StrKind == StrDict && c.DictLen > 0 {
			offs = 4 * (uint64(c.DictLen) + 1)
		}
		if (c.StrKind == StrPlain && c.DictLen != 0) || c.DictOffs.Len != offs || (offs == 0 && c.DictData.Len != 0) {
			return fmt.Errorf("dictionary of %d entries has %d offset and %d data bytes", c.DictLen, c.DictOffs.Len, c.DictData.Len)
		}
	case schema.TypeInt64, schema.TypeTimestamp, schema.TypeFloat64, schema.TypeBool:
		if c.StrKind != 0 || c.DictLen != 0 || c.DictOffs.Len != 0 || c.DictData.Len != 0 {
			return fmt.Errorf("dictionary on a %s column", c.Type)
		}
	default:
		return fmt.Errorf("unknown type %q", c.Type)
	}
	want := Column{Type: c.Type, Chunks: c.Chunks}
	mergeColumnStats(&want)
	for i := range c.Chunks {
		want.Nulls += uint64(c.Chunks[i].Nulls)
	}
	if c.Nulls != want.Nulls || c.HasStats != want.HasStats || c.Min != want.Min || c.Max != want.Max {
		return fmt.Errorf("statistics disagree with the column's blocks")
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
	if err := checkChunkData(v); err != nil {
		return v, fmt.Errorf("column %q block %d: %w", s.Footer.Columns[col].Name, blk, err)
	}
	flag.Store(true)
	return v, nil
}

// checkChunkData holds a chunk's bytes to its footer entry before any
// reader indexes by them: bitmaps end with the last row and count the
// nulls, string offsets frame the data, runs ascend to the last row, FOR
// and run values stay within the statistics, which open has tied to the
// column and its dictionary, and a block dictionary ascends across exactly
// the statistics' span with every code inside it.
func checkChunkData(v ChunkView) error {
	if v.Valid != nil {
		if !bitsEndAt(Words(v.Valid), v.Rows) || popCount(Words(v.Valid)) != uint64(v.Rows-v.Nulls) {
			return fmt.Errorf("%w: validity does not mark %d of %d rows null", ErrCorrupt, v.Nulls, v.Rows)
		}
	}
	switch v.Enc {
	case EncBitmap:
		if !bitsEndAt(Words(v.Data), v.Rows) {
			return fmt.Errorf("%w: bitmap bits past row %d", ErrCorrupt, v.Rows)
		}
	case EncFOR, EncRLE:
		span := v.Max - v.Min
		if widestOffset(v.Width) > span && maxOffset(v.Data, v.Width) > span {
			return fmt.Errorf("%w: offsets past the statistics' span %d", ErrCorrupt, span)
		}
		if v.Enc == EncRLE && !runsEndAt(View[uint16](v.Aux), v.Rows) {
			return fmt.Errorf("%w: run ends do not ascend to row %d", ErrCorrupt, v.Rows-1)
		}
	case EncIntDict:
		if !intDictValid(v, v.Max-v.Min) {
			return fmt.Errorf("%w: dictionary does not ascend from 0 to %d or a code is past it", ErrCorrupt, v.Max-v.Min)
		}
	case EncPlain:
		if v.Aux != nil {
			return validateOffsets(View[uint32](v.Aux), len(v.Data))
		}
	}
	return nil
}

// runsEndAt reports whether run ends strictly ascend and the last is the
// block's last row, so every row lies in exactly one run.
func runsEndAt(ends []uint16, rows uint32) bool {
	prev := -1
	for _, e := range ends {
		if int(e) <= prev {
			return false
		}
		prev = int(e)
	}
	return prev == int(rows)-1
}

func bitsEndAt(words []uint64, rows uint32) bool {
	tail := rows % 64
	return tail == 0 || words[len(words)-1]>>tail == 0
}

func popCount(words []uint64) uint64 {
	var n int
	for _, w := range words {
		n += bits.OnesCount64(w)
	}
	return uint64(n)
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

func widestOffset(width uint8) uint64 {
	if width == 8 {
		return math.MaxUint64
	}
	return 1<<(8*width) - 1
}

func maxOffset(data []byte, width uint8) uint64 {
	switch width {
	case 1:
		return maxOf(View[uint8](data))
	case 2:
		return maxOf(View[uint16](data))
	case 4:
		return maxOf(View[uint32](data))
	}
	return maxOf(View[uint64](data))
}

// maxOf keeps four running maxima so the comparisons do not wait on each
// other: about four times faster than one.
func maxOf[T Unsigned](d []T) uint64 {
	var m0, m1, m2, m3 T
	i := 0
	for ; i+4 <= len(d); i += 4 {
		q := d[i : i+4 : i+4]
		m0, m1, m2, m3 = max(m0, q[0]), max(m1, q[1]), max(m2, q[2]), max(m3, q[3])
	}
	for _, x := range d[i:] {
		m0 = max(m0, x)
	}
	return uint64(max(m0, m1, m2, m3))
}
