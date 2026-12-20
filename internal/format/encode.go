package format

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"runtime"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// DefaultBlockRows is sized so one block of the widest values (8 bytes)
// is 512 KiB and its selection bitmap is 8 KiB: both stay in L2 cache.
const DefaultBlockRows = 64 * 1024

// MaxBlockRows bounds a block, and with it every per-block allocation a
// reader makes, whatever a footer claims.
const MaxBlockRows = 1 << 20

const regionAlign = 8

// ColumnSpec names and types one column to encode.
type ColumnSpec struct {
	Name string
	Type schema.ColumnType
}

// WriteOptions controls encoding.
type WriteOptions struct {
	BlockRows int
	SortedBy  []string
}

type regionWriter struct {
	w       io.Writer
	off     uint64
	scratch []byte
	ints    []int64
	err     error
}

func (rw *regionWriter) raw(b []byte) {
	if rw.err != nil {
		return
	}
	_, rw.err = rw.w.Write(b)
	rw.off += uint64(len(b))
}

func (rw *regionWriter) fail(err error) {
	if rw.err == nil {
		rw.err = err
	}
}

func (rw *regionWriter) region(b []byte) Region {
	if len(b) == 0 || rw.err != nil {
		return Region{}
	}
	r := Region{Off: rw.off, Len: uint64(len(b)), CRC: crc32.Checksum(b, castagnoli)}
	rw.raw(b)
	if pad := int(rw.off % regionAlign); pad != 0 {
		var zeros [regionAlign]byte
		rw.raw(zeros[:regionAlign-pad])
	}
	return r
}

// parallelRows is the segment size from which columns are encoded
// concurrently; below it, starting goroutines costs more than it saves.
const parallelRows = 8192

// Write encodes vecs as one segment into w and returns its footer and size.
// Every vector must hold the same number of values.
func Write(w io.Writer, cols []ColumnSpec, vecs []*vector.Vector, opts WriteOptions) (*Footer, int64, error) {
	workers := 1
	if len(vecs) > 0 && vecs[0].N >= parallelRows {
		workers = runtime.GOMAXPROCS(0)
	}
	return write(w, cols, vecs, opts, workers)
}

func write(w io.Writer, cols []ColumnSpec, vecs []*vector.Vector, opts WriteOptions, workers int) (*Footer, int64, error) {
	if len(cols) != len(vecs) {
		return nil, 0, fmt.Errorf("format: %d columns but %d vectors", len(cols), len(vecs))
	}
	if opts.BlockRows == 0 {
		opts.BlockRows = DefaultBlockRows
	}
	if opts.BlockRows <= 0 || opts.BlockRows%64 != 0 || opts.BlockRows > MaxBlockRows {
		return nil, 0, fmt.Errorf("format: block size %d is not a multiple of 64 from 64 to %d", opts.BlockRows, MaxBlockRows)
	}
	rows := 0
	if len(vecs) > 0 {
		rows = vecs[0].N
	}
	for i, v := range vecs {
		if v.N != rows {
			return nil, 0, fmt.Errorf("format: column %q has %d values, want %d", cols[i].Name, v.N, rows)
		}
		if v.Type != cols[i].Type {
			return nil, 0, fmt.Errorf("format: column %q is %s but its vector is %s", cols[i].Name, cols[i].Type, v.Type)
		}
	}

	bw := bufio.NewWriterSize(w, 1<<20)
	rw := &regionWriter{w: bw}
	rw.raw(headerMagic[:])
	f := &Footer{Version: FormatVersion, Rows: uint64(rows), BlockRows: uint32(opts.BlockRows), SortedBy: opts.SortedBy}
	if workers > 1 && len(cols) > 1 {
		f.Columns = encodeColumnsParallel(rw, cols, vecs, f, workers)
	} else {
		f.Columns = make([]Column, len(cols))
		for i := range cols {
			f.Columns[i] = encodeColumn(rw, cols[i], vecs[i], f, 1)
		}
	}

	footer := encodeFooter(f)
	rw.raw(footer)
	var trailer [trailerSize]byte
	binary.LittleEndian.PutUint32(trailer[0:], uint32(len(footer)))
	binary.LittleEndian.PutUint32(trailer[4:], crc32.Checksum(footer, castagnoli))
	copy(trailer[8:], trailerMagic[:])
	rw.raw(trailer[:])
	if rw.err == nil {
		rw.err = bw.Flush()
	}
	if rw.err != nil {
		return nil, 0, fmt.Errorf("format: write segment: %w", rw.err)
	}
	return f, int64(rw.off), nil
}

// Marshal encodes a segment in memory.
func Marshal(cols []ColumnSpec, vecs []*vector.Vector, opts WriteOptions) ([]byte, *Footer, error) {
	var buf bytes.Buffer
	f, _, err := Write(&buf, cols, vecs, opts)
	if err != nil {
		return nil, nil, err
	}
	return buf.Bytes(), f, nil
}

// InMemory encodes vecs into a segment that is read where it lies, with no
// checksums to verify since the bytes never left memory.
func InMemory(cols []ColumnSpec, vecs []*vector.Vector, blockRows int) (*Segment, error) {
	raw, _, err := Marshal(cols, vecs, WriteOptions{BlockRows: blockRows})
	if err != nil {
		return nil, err
	}
	return FromBytes(raw, OpenOptions{SkipChecksums: true})
}

// encodeColumnsParallel encodes each column into its own buffer, with
// offsets relative to that buffer, then appends the buffers in column order
// and moves every column's regions to where its buffer landed. Regions are
// padded to regionAlign and every buffer starts at an aligned offset, so
// the output is byte for byte what encoding one column after another
// writes. At most workers columns are encoded or waiting to be written at
// a time, which bounds the memory held in buffers.
func encodeColumnsParallel(rw *regionWriter, cols []ColumnSpec, vecs []*vector.Vector, f *Footer, workers int) []Column {
	type encoded struct {
		buf  bytes.Buffer
		err  error
		done chan struct{}
	}
	out := make([]Column, len(cols))
	enc := make([]encoded, len(cols))
	for i := range enc {
		enc[i].done = make(chan struct{})
	}
	slots := make(chan struct{}, workers)
	go func() {
		for i := range cols {
			slots <- struct{}{}
			go func() {
				defer close(enc[i].done)
				crw := &regionWriter{w: &enc[i].buf}
				out[i] = encodeColumn(crw, cols[i], vecs[i], f, workers)
				enc[i].err = crw.err
			}()
		}
	}()
	for i := range enc {
		<-enc[i].done
		if enc[i].err != nil {
			rw.fail(enc[i].err)
		}
		if rw.err == nil {
			out[i].relocate(rw.off)
			rw.raw(enc[i].buf.Bytes())
		}
		enc[i].buf = bytes.Buffer{}
		<-slots
	}
	return out
}

// relocate moves every non-empty region of c by off bytes.
func (c *Column) relocate(off uint64) {
	move := func(r *Region) {
		if r.Len > 0 {
			r.Off += off
		}
	}
	move(&c.DictOffs)
	move(&c.DictData)
	for i := range c.Chunks {
		k := &c.Chunks[i]
		move(&k.Data)
		move(&k.Valid)
		move(&k.Aux)
	}
}

// workers bounds the goroutines building a string column's dictionary.
func encodeColumn(rw *regionWriter, spec ColumnSpec, v *vector.Vector, f *Footer, workers int) Column {
	col := Column{Name: spec.Name, Type: spec.Type, Nulls: uint64(v.NullCount())}
	nb := f.NumBlocks()
	col.Chunks = make([]Chunk, nb)

	var codes []int64
	var plain bool
	if spec.Type == schema.TypeString {
		codes, plain = encodeStringColumn(rw, &col, v, workers)
	}

	for b := 0; b < nb; b++ {
		start := b * int(f.BlockRows)
		n := f.BlockLen(b)
		k := &col.Chunks[b]
		k.Rows = uint32(n)
		valid := blockValidity(v, start, n)
		if valid != nil {
			k.Nulls = uint32(n - valid.Count())
			k.Valid = rw.region(wordsToBytes(valid))
		}
		switch spec.Type {
		case schema.TypeInt64, schema.TypeTimestamp:
			encodeIntChunk(rw, k, v.Ints[start:start+n], valid)
		case schema.TypeFloat64:
			encodeFloatChunk(rw, k, v.Floats[start:start+n], valid)
		case schema.TypeBool:
			encodeBoolChunk(rw, k, v.Bools.Slice(start, n), valid, n)
		case schema.TypeString:
			if plain {
				encodePlainStringChunk(rw, k, v.Strs[start:start+n], valid)
			} else {
				encodeIntChunk(rw, k, codes[start:start+n], valid)
			}
		}
	}
	mergeColumnStats(&col)
	return col
}

func mergeColumnStats(col *Column) {
	if col.Type == schema.TypeString {
		return
	}
	for i := range col.Chunks {
		k := &col.Chunks[i]
		if !k.HasStats {
			continue
		}
		if !col.HasStats {
			col.HasStats, col.Min, col.Max = true, k.Min, k.Max
			continue
		}
		if statLess(col.Type, k.Min, col.Min) {
			col.Min = k.Min
		}
		if statLess(col.Type, col.Max, k.Max) {
			col.Max = k.Max
		}
	}
}
