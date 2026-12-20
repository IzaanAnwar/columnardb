package format

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// fewWide returns n 8-byte values drawn from k far-apart ones, in no runs,
// with every nullEvery-th row null (0: none).
func fewWide(n, k, nullEvery int) []any {
	vals := make([]any, n)
	for i := range vals {
		if nullEvery > 0 && i%nullEvery == 0 {
			continue
		}
		vals[i] = int64(i*7%k) * (math.MaxInt64 / int64(k))
	}
	return vals
}

// blocksOf encodes vals as one column in blocks of blockRows.
func blocksOf(t testing.TB, typ schema.ColumnType, blockRows int, vals []any) []byte {
	t.Helper()
	v := vector.New(typ, len(vals))
	for _, x := range vals {
		if err := v.AppendAny(x); err != nil {
			t.Fatal(err)
		}
	}
	raw, _, err := Marshal([]ColumnSpec{{Name: "c", Type: typ}}, []*vector.Vector{v}, WriteOptions{BlockRows: blockRows})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestWrite_StoresABlockDictionaryWhenSmallest(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		typ  schema.ColumnType
		vals []any
		want uint8
	}{
		{name: "few wide values", typ: schema.TypeInt64, vals: fewWide(1024, 40, 0), want: EncIntDict},
		{name: "nulls among them", typ: schema.TypeTimestamp, vals: fewWide(1024, 40, 3), want: EncIntDict},
		{name: "leading nulls", typ: schema.TypeInt64, vals: append([]any{nil, nil}, fewWide(1022, 40, 0)...), want: EncIntDict},
		{name: "one-byte values stay FOR", typ: schema.TypeInt64, vals: runsOf(1024, 1, 0), want: EncFOR},
		{name: "every value distinct", typ: schema.TypeInt64, vals: func() []any {
			vals := make([]any, 1024)
			for i := range vals {
				vals[i] = int64(i) * 1_000_003
			}
			return vals
		}(), want: EncFOR},
		{name: "runs smaller than the dictionary", typ: schema.TypeInt64, vals: func() []any {
			vals := make([]any, 1024)
			for i := range vals {
				vals[i] = int64(i/64%4) * (math.MaxInt64 / 4)
			}
			return vals
		}(), want: EncRLE},
		{name: "dictionary codes", typ: schema.TypeString, vals: func() []any {
			// 60 strings a block, spread over the 300 of the segment: the
			// codes span two bytes, their block dictionary needs one.
			vals := make([]any, 5*1024)
			for i := range vals {
				vals[i] = fmt.Sprintf("v%04d", i%60*5+i/1024)
			}
			return vals
		}(), want: EncIntDict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			raw := blocksOf(t, tt.typ, 1024, tt.vals)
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

// IntReader looks codes up directly; it must agree with expansion.
func TestIntReader_IntDictMatchesExpansion(t *testing.T) {
	t.Parallel()
	seg, err := FromBytes(blocksOf(t, schema.TypeInt64, 1024, fewWide(1024, 300, 7)), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cv, err := seg.Chunk(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if cv.Enc != EncIntDict || cv.CodeWidth() != 2 {
		t.Fatalf("encoding %d with %d-byte codes, want a dictionary with 2-byte codes", cv.Enc, cv.CodeWidth())
	}
	ex, release := Expanded(cv)
	defer release()
	if ex.Enc != EncFOR {
		t.Fatalf("expanded to encoding %d, want FOR", ex.Enc)
	}
	codes, plain := IntReader(cv), IntReader(ex)
	valid := Words(cv.Valid)
	for i := range int(cv.Rows) {
		if valid[i>>6]&(1<<(i&63)) != 0 && codes(i) != plain(i) {
			t.Fatalf("row %d: codes read %d, expansion %d", i, codes(i), plain(i))
		}
	}
}

// intDictSegment is one block of 64 rows drawn from 8 values 8 bytes wide.
func intDictSegment(t testing.TB) []byte {
	t.Helper()
	raw := blocksOf(t, schema.TypeInt64, 64, fewWide(64, 8, 0))
	if _, f := splitSegment(t, raw); f.Columns[0].Chunks[0].Enc != EncIntDict {
		t.Fatal("fixture is not stored as a block dictionary")
	}
	return raw
}

// withDictValues rewrites the dictionary of intDictSegment's chunk.
func withDictValues(t *testing.T, edit func(dict []uint64)) []byte {
	t.Helper()
	raw := intDictSegment(t)
	return withFooter(t, raw, func(f *Footer) {
		rewrite(raw, &f.Columns[0].Chunks[0].Aux, func(b []byte) {
			dict := make([]uint64, len(b)/8)
			for i := range dict {
				dict[i] = binary.LittleEndian.Uint64(b[8*i:])
			}
			edit(dict)
			for i, x := range dict {
				binary.LittleEndian.PutUint64(b[8*i:], x)
			}
		})
	})
}

// withDictRegions moves or resizes the regions of intDictSegment's chunk,
// with checksums to match, so only the layout checks can reject them.
func withDictRegions(t *testing.T, edit func(codes, dict *Region)) []byte {
	t.Helper()
	raw := intDictSegment(t)
	return withFooter(t, raw, func(f *Footer) {
		k := &f.Columns[0].Chunks[0]
		edit(&k.Data, &k.Aux)
		for _, r := range []*Region{&k.Data, &k.Aux} {
			rewrite(raw, r, func([]byte) {})
		}
	})
}

func TestChunk_IntDictAscendsAcrossTheStatistics(t *testing.T) {
	t.Parallel()
	floats := values(t, schema.TypeFloat64, 0.5, 1.5)
	bools := values(t, schema.TypeBool, true, false)
	ints := values(t, schema.TypeInt64, 100, 101)
	runHostile(t, []hostileCase{
		{name: "values out of order", raw: withDictValues(t, func(d []uint64) { d[2], d[3] = d[3], d[2] })},
		{name: "a value repeated", raw: withDictValues(t, func(d []uint64) { d[3] = d[2] })},
		{name: "first value past the minimum", raw: withDictValues(t, func(d []uint64) { d[0] = 1 })},
		{name: "last value short of the maximum", raw: withDictValues(t, func(d []uint64) { d[len(d)-1]-- })},
		{name: "last value past the maximum", raw: withDictValues(t, func(d []uint64) { d[len(d)-1]++ })},
		{name: "a code past the dictionary", raw: func() []byte {
			raw := intDictSegment(t)
			return withFooter(t, raw, func(f *Footer) {
				rewrite(raw, &f.Columns[0].Chunks[0].Data, func(b []byte) { b[5] = 8 })
			})
		}()},
		{name: "dictionary bytes not a multiple of the width", raw: withDictRegions(t, func(codes, dict *Region) { dict.Len-- })},
		{name: "one value", raw: withDictRegions(t, func(codes, dict *Region) { dict.Len = 8 })},
		{name: "more values than rows", raw: func() []byte {
			body, f := splitSegment(t, intDictSegment(t))
			f.Columns[0].Chunks[0].Aux = Region{Off: uint64(len(body)), Len: 8 * 65}
			return withFooterBytes(slices.Concat(body, make([]byte, 8*65)), encodeFooter(f))
		}()},
		{name: "codes for fewer rows", raw: withDictRegions(t, func(codes, dict *Region) { codes.Len-- })},
		{name: "codes wider than the dictionary needs", raw: withDictRegions(t, func(codes, dict *Region) { codes.Len *= 2 })},
		{name: "dictionary of floats", raw: withChunkRecord(t, floats, chunkRecord(EncIntDict, 8))},
		{name: "dictionary of bools", raw: withChunkRecord(t, bools, chunkRecord(EncIntDict, 1))},
		{name: "dictionary without a width", raw: withChunkRecord(t, ints, chunkRecord(EncIntDict))},
		{name: "dictionary of width zero", raw: withFooter(t, intDictSegment(t), func(f *Footer) {
			f.Columns[0].Chunks[0].Width = 0
		})},
	})
}

// FuzzIntDictChunk feeds arbitrary dictionaries and codes, under a valid
// footer, to every reader of block dictionaries: they may reject them,
// never panic or misread past the block.
func FuzzIntDictChunk(f *testing.F) {
	f.Add(dictBytes(1, 0, 5, 255), slices.Repeat([]byte{0, 1, 2, 1}, 16), uint8(1))
	f.Add(dictBytes(8, 0, 1<<40), make([]byte, 64), uint8(8))
	f.Add(dictBytes(2, 0, 3, 65535), slices.Repeat([]byte{0, 2}, 32), uint8(2))
	f.Add(dictBytes(4, 0, 9, 3), slices.Repeat([]byte{1, 0, 2, 3}, 16), uint8(4))
	base := intDictSegment(f)
	f.Fuzz(func(t *testing.T, dict, codes []byte, width uint8) {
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
		k.Data, k.Aux = place(codes), place(dict)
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
		looked, plain := IntReader(cv), IntReader(ex)
		for i := range int(cv.Rows) {
			if got := looked(i); got != plain(i) || uint64(got-cv.Base) > span {
				t.Fatalf("row %d: codes read %d, expansion %d, span %d", i, got, plain(i), span)
			}
		}
	})
}

// dictBytes writes values as little-endian integers of width bytes.
func dictBytes(width int, vals ...uint64) []byte {
	b := make([]byte, width*len(vals))
	for i, x := range vals {
		putOffset(b, width, i, x)
	}
	return b
}
