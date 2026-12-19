package format

import (
	"encoding/binary"
	"slices"
	"strings"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// runsOf returns n values in runs of runLen rows, cycling through three
// values from 100, with every nullEvery-th row null (0: none).
func runsOf(n, runLen, nullEvery int) []any {
	vals := make([]any, n)
	for i := range vals {
		if nullEvery > 0 && i%nullEvery == 0 {
			continue
		}
		vals[i] = int64(100 + i/runLen%3)
	}
	return vals
}

func encodingOf(t *testing.T, raw []byte) uint8 {
	t.Helper()
	_, f := splitSegment(t, raw)
	return f.Columns[0].Chunks[0].Enc
}

func TestWrite_StoresRunsWhenTheyAverageFourRows(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		typ  schema.ColumnType
		vals []any
		want uint8
	}{
		{name: "runs of four", typ: schema.TypeInt64, vals: runsOf(64, 4, 0), want: EncRLE},
		{name: "runs of three", typ: schema.TypeInt64, vals: runsOf(63, 3, 0), want: EncFOR},
		{name: "nulls inside runs", typ: schema.TypeInt64, vals: runsOf(64, 8, 3), want: EncRLE},
		{name: "leading nulls", typ: schema.TypeTimestamp, vals: append([]any{nil, nil}, runsOf(62, 8, 0)...), want: EncRLE},
		{name: "one value and nulls", typ: schema.TypeInt64, vals: []any{nil, int64(5), nil, int64(5)}, want: EncConst},
		{name: "dictionary codes", typ: schema.TypeString, vals: func() []any {
			vals := make([]any, 64)
			for i := range vals {
				vals[i] = []string{"x", "y"}[i/16%2]
			}
			return vals
		}(), want: EncRLE},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			raw := values(t, tt.typ, tt.vals...)
			if got := encodingOf(t, raw); got != tt.want {
				t.Fatalf("encoding %d, want %d", got, tt.want)
			}
			seg, err := FromBytes(raw, OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			got, err := seg.DecodeColumn(0, tt.typ, nil)
			if err != nil {
				t.Fatal(err)
			}
			want := vector.New(tt.typ, len(tt.vals))
			for _, x := range tt.vals {
				if err := want.AppendAny(x); err != nil {
					t.Fatal(err)
				}
			}
			assertSameVectors(t, want, got)
		})
	}
}

// Run ends are 16 bits: a larger block is never stored as runs.
func TestWrite_NoRunsInBlocksPastSixteenBits(t *testing.T) {
	t.Parallel()
	const rows = maxRLERows + 64
	v := vector.New(schema.TypeInt64, rows)
	for i := range rows {
		v.AppendInt(int64(i / 1024))
	}
	raw, _, err := Marshal([]ColumnSpec{{Name: "c", Type: schema.TypeInt64}}, []*vector.Vector{v}, WriteOptions{BlockRows: rows})
	if err != nil {
		t.Fatal(err)
	}
	if got := encodingOf(t, raw); got != EncFOR {
		t.Fatalf("a block of %d rows has encoding %d, want FOR", rows, got)
	}
}

// IntReader reads runs through a cursor; it must agree with expansion at
// every row, run boundaries included, read in order, backwards or jumping.
func TestIntReader_RunsMatchExpansion(t *testing.T) {
	t.Parallel()
	seg, err := FromBytes(values(t, schema.TypeInt64, runsOf(64, 5, 7)...), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cv, err := seg.Chunk(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if cv.Enc != EncRLE {
		t.Fatalf("encoding %d, want runs", cv.Enc)
	}
	ex, release := Expanded(cv)
	defer release()
	runs, plain := IntReader(cv), IntReader(ex)
	valid := Words(cv.Valid)
	n := int(cv.Rows)
	order := make([]int, 0, 3*n)
	for i := range n {
		order = append(order, i)
	}
	for i := range n {
		order = append(order, n-1-i)
	}
	for i := range n {
		order = append(order, i*37%n)
	}
	for _, i := range order {
		if valid[i>>6]&(1<<(i&63)) != 0 && runs(i) != plain(i) {
			t.Fatalf("row %d: runs read %d, expansion %d", i, runs(i), plain(i))
		}
	}
}

// runSegment is one block of 64 rows in 8 runs of width 1, from 100.
func runSegment(t *testing.T) []byte {
	t.Helper()
	raw := values(t, schema.TypeInt64, runsOf(64, 8, 0)...)
	if encodingOf(t, raw) != EncRLE {
		t.Fatal("fixture is not stored as runs")
	}
	return raw
}

// withRunEnds rewrites the run ends of runSegment's chunk.
func withRunEnds(t *testing.T, edit func(ends []uint16)) []byte {
	t.Helper()
	raw := runSegment(t)
	return withFooter(t, raw, func(f *Footer) {
		rewrite(raw, &f.Columns[0].Chunks[0].Aux, func(b []byte) {
			ends := make([]uint16, len(b)/2)
			for i := range ends {
				ends[i] = binary.LittleEndian.Uint16(b[2*i:])
			}
			edit(ends)
			for i, e := range ends {
				binary.LittleEndian.PutUint16(b[2*i:], e)
			}
		})
	})
}

// withRegions moves or resizes the regions of runSegment's chunk, with
// checksums to match, so only the layout checks can reject them.
func withRegions(t *testing.T, edit func(data, ends *Region)) []byte {
	t.Helper()
	raw := runSegment(t)
	return withFooter(t, raw, func(f *Footer) {
		k := &f.Columns[0].Chunks[0]
		edit(&k.Data, &k.Aux)
		for _, r := range []*Region{&k.Data, &k.Aux} {
			rewrite(raw, r, func([]byte) {})
		}
	})
}

func TestChunk_RunsCoverTheBlockOnce(t *testing.T) {
	t.Parallel()
	floats := values(t, schema.TypeFloat64, 0.5, 1.5)
	bools := values(t, schema.TypeBool, true, false)
	ints := values(t, schema.TypeInt64, 100, 101)
	runHostile(t, []hostileCase{
		{name: "ends out of order", raw: withRunEnds(t, func(e []uint16) { e[2], e[3] = e[3], e[2] })},
		{name: "an end repeated", raw: withRunEnds(t, func(e []uint16) { e[3] = e[2] })},
		{name: "last end short of the last row", raw: withRunEnds(t, func(e []uint16) { e[len(e)-1]-- })},
		{name: "last end past the last row", raw: withRunEnds(t, func(e []uint16) { e[len(e)-1]++ })},
		{name: "run value past the statistics", raw: func() []byte {
			raw := runSegment(t)
			return withFooter(t, raw, func(f *Footer) {
				rewrite(raw, &f.Columns[0].Chunks[0].Data, func(b []byte) { b[3] = 3 })
			})
		}()},
		{name: "odd run end bytes", raw: withRegions(t, func(data, ends *Region) { ends.Len-- })},
		{name: "one run", raw: withRegions(t, func(data, ends *Region) { ends.Len, data.Len = 2, 1 })},
		{name: "values for fewer runs", raw: withRegions(t, func(data, ends *Region) { data.Len-- })},
		{name: "more runs than rows", raw: withRegions(t, func(data, ends *Region) {
			*ends, *data = Region{Off: headerSize, Len: 2 * 65}, Region{Off: headerSize, Len: 65}
		})},
		{name: "runs of floats", raw: withChunkRecord(t, floats, chunkRecord(EncRLE, 8))},
		{name: "runs of bools", raw: withChunkRecord(t, bools, chunkRecord(EncRLE, 1))},
		{name: "runs without a width", raw: withChunkRecord(t, ints, chunkRecord(EncRLE))},
		{name: "FOR with run ends", raw: withFooter(t, ints, func(f *Footer) {
			k := &f.Columns[0].Chunks[0]
			k.Aux = k.Data
		})},
		{name: "a block past sixteen bits as runs", raw: withFooter(t, runSegment(t), func(f *Footer) {
			f.Rows, f.BlockRows = maxRLERows+64, maxRLERows+64
			f.Columns[0].Chunks[0].Rows = maxRLERows + 64
		})},
	})
}

// FuzzRunChunk feeds arbitrary run ends and values, under a valid footer,
// to every reader of runs: they may reject them, never panic or misread
// past the block.
func FuzzRunChunk(f *testing.F) {
	f.Add(runEndBytes(7, 15, 63), []byte{0, 1, 2}, uint8(1))
	f.Add(runEndBytes(63, 0), []byte{0, 1}, uint8(1))
	f.Add(runEndBytes(10, 10, 63), []byte{0, 1, 0}, uint8(1))
	f.Add(runEndBytes(31, 63), []byte{0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0}, uint8(8))
	v := vector.New(schema.TypeInt64, 64)
	for _, x := range runsOf(64, 8, 0) {
		v.AppendInt(x.(int64))
	}
	base, _, err := Marshal([]ColumnSpec{{Name: "c", Type: schema.TypeInt64}}, []*vector.Vector{v}, WriteOptions{BlockRows: 64})
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, ends, vals []byte, width uint8) {
		body, footer := splitSegment(t, base)
		body = slices.Clone(body)
		k := &footer.Columns[0].Chunks[0]
		place := func(b []byte) Region {
			for len(body)%regionAlign != 0 {
				body = append(body, 0)
			}
			r := Region{Off: uint64(len(body)), Len: uint64(len(b))}
			body = append(body, b...)
			return r
		}
		span := uint64(1)
		switch width {
		case 1, 2, 4:
			span = 1<<(8*width) - 1
		case 8:
			span = 1 << 40
		}
		k.Width = width
		k.Max = k.Min + span
		footer.Columns[0].Max = k.Max
		k.Data, k.Aux = place(vals), place(ends)
		raw := withFooterBytes(body, encodeFooter(footer))
		err := readAll(raw, OpenOptions{SkipChecksums: true})
		if err != nil && strings.HasPrefix(err.Error(), "panic") {
			t.Fatal(err)
		}
		if err != nil {
			return
		}
		seg, _ := FromBytes(raw, OpenOptions{SkipChecksums: true})
		cv, err := seg.Chunk(0, 0)
		if err != nil {
			t.Fatalf("decoded, then the chunk failed: %v", err)
		}
		ex, release := Expanded(cv)
		defer release()
		runs, plain := IntReader(cv), IntReader(ex)
		for i := range int(cv.Rows) {
			if runs(i) != plain(i) {
				t.Fatalf("row %d: runs read %d, expansion %d", i, runs(i), plain(i))
			}
		}
	})
}

func runEndBytes(ends ...uint16) []byte {
	b := make([]byte, 2*len(ends))
	for i, e := range ends {
		binary.LittleEndian.PutUint16(b[2*i:], e)
	}
	return b
}
