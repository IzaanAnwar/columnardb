// Package format implements the segment file: an immutable, self-describing
// file holding a batch of rows in columnar layout.
//
// Layout:
//
//	header   "CLMNSEG" 0x01                        8 bytes
//	regions  column data, each 8-byte aligned       ...
//	footer   binary footer (see encodeFooter)       F bytes
//	trailer  F uint32 | crc32c(footer) uint32 | "CLMNEND" 0x01
//
// Rows are split into blocks of BlockRows (a multiple of 64). Every
// (column, block) pair is a chunk with its own encoding and min/max
// statistics, so filters skip blocks before touching their data, and
// selection bitmaps of different columns line up word for word.
//
// Every region carries a CRC-32C checksum. The footer's checksum is checked
// at open; region checksums are checked the first time a region is read
// (and by Verify), so silent corruption surfaces as an error, never as a
// wrong answer.
package format

import (
	"errors"
	"hash/crc32"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/schema"
)

var (
	headerMagic  = [8]byte{'C', 'L', 'M', 'N', 'S', 'E', 'G', 1}
	trailerMagic = [8]byte{'C', 'L', 'M', 'N', 'E', 'N', 'D', 1}
	castagnoli   = crc32.MakeTable(crc32.Castagnoli)
)

const (
	headerSize  = 8
	trailerSize = 16
	// FormatVersion is the footer version the writer writes. Readers also
	// accept version 1, whose chunks pack a decimal exponent into the width
	// byte and carry no encoding parameters.
	FormatVersion = 2
)

var (
	// ErrCorrupt marks data that fails a structural or checksum check.
	ErrCorrupt = errors.New("corrupt segment")
	// ErrUnsupportedFormat marks a well-formed file in a format this release
	// does not know, such as a footer version or an encoding a newer release
	// wrote.
	ErrUnsupportedFormat = errors.New("unsupported datastore format")
)

// Chunk encodings.
const (
	// EncConst: every non-null value equals Base (bools: Base is 0 or 1;
	// dictionary strings: Base is the code). No data region.
	EncConst uint8 = 0
	// EncFOR: frame of reference. Value = Base + unsigned little-endian
	// integer of Width bytes (1, 2, 4 or 8).
	EncFOR uint8 = 1
	// EncPlain: float64 values, or plain strings (Aux holds N+1 uint32
	// offsets into Data).
	EncPlain uint8 = 2
	// EncBitmap: bools as an LSB-first bitmap of uint64 words.
	EncBitmap uint8 = 3
	// EncDecimal: float64 values that are all decimals with at most Exp
	// fractional digits. Value = float64(Base + offset) / 10^Exp, with
	// offsets stored as in EncFOR.
	EncDecimal uint8 = 4
	// EncRLE: runs of equal integers (or dictionary codes). Data holds each
	// run's value as an EncFOR offset of Width bytes; Aux holds each run's
	// last row as a uint16, ascending, the final one the block's last row.
	// Last rows rather than run lengths keep any row's run a binary search
	// away, and fit a block of 65536 rows in 16 bits.
	EncRLE uint8 = 5
	// EncIntDict: integers (or dictionary codes) as codes into the block's
	// sorted distinct values. Aux holds the values as EncFOR offsets of
	// Width bytes, strictly ascending from 0 to Max-Min; Data holds each
	// row's code at CodeWidth bytes, the narrowest that indexes them. Code
	// order is value order, so a range of values is a range of codes.
	EncIntDict uint8 = 6
)

// String column kinds.
const (
	StrNone  uint8 = 0 // not a string column
	StrDict  uint8 = 1 // sorted dictionary + codes (code order == string order)
	StrPlain uint8 = 2 // values stored inline per block
)

// Region locates bytes in the file.
type Region struct {
	Off uint64
	Len uint64
	CRC uint32
}

// Chunk describes one column's values within one block.
type Chunk struct {
	Enc      uint8
	Width    uint8
	Exp      uint8 // decimal exponent of EncDecimal chunks
	Base     int64
	Rows     uint32
	Nulls    uint32
	HasStats bool   // false when every value is null
	Min, Max uint64 // int64 bits, float64 bits, 0/1 or dictionary codes
	Data     Region
	Valid    Region // empty when Nulls == 0
	Aux      Region
}

// Column describes one column of the segment.
type Column struct {
	Name     string
	Type     schema.ColumnType
	Nulls    uint64
	HasStats bool
	Min, Max uint64
	// MinStr/MaxStr bound string columns for segment pruning; they are kept
	// only when both fit in maxStatStringLen bytes.
	HasStrStats    bool
	MinStr, MaxStr string
	StrKind        uint8
	DictLen        uint32
	DictOffs       Region // DictLen+1 uint32 offsets
	DictData       Region
	Chunks         []Chunk
}

// Footer is the segment's metadata.
type Footer struct {
	Version   uint32
	Rows      uint64
	BlockRows uint32
	SortedBy  []string
	Columns   []Column
}

// NumBlocks returns the number of blocks.
func (f *Footer) NumBlocks() int {
	if f.Rows == 0 {
		return 0
	}
	return int((f.Rows + uint64(f.BlockRows) - 1) / uint64(f.BlockRows))
}

// BlockLen returns the number of rows in block b.
func (f *Footer) BlockLen(b int) int {
	start := uint64(b) * uint64(f.BlockRows)
	n := f.Rows - start
	if n > uint64(f.BlockRows) {
		n = uint64(f.BlockRows)
	}
	return int(n)
}

func (c *Chunk) MinInt() int64     { return int64(c.Min) }
func (c *Chunk) MaxInt() int64     { return int64(c.Max) }
func (c *Chunk) MinFloat() float64 { return math.Float64frombits(c.Min) }
func (c *Chunk) MaxFloat() float64 { return math.Float64frombits(c.Max) }
