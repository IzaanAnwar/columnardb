package format

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// withFooter rewrites a segment's footer and its checksum, as someone
// crafting a file would: every check left must come from the reader.
func withFooter(t *testing.T, raw []byte, edit func(f *Footer)) []byte {
	t.Helper()
	tr := raw[len(raw)-trailerSize:]
	start := len(raw) - trailerSize - int(binary.LittleEndian.Uint32(tr))
	f, err := decodeFooter(raw[start : len(raw)-trailerSize])
	if err != nil {
		t.Fatal(err)
	}
	edit(f)
	return withFooterBytes(raw[:start], encodeFooter(f))
}

// withFooterBytes appends footer, with a valid trailer, to the header and
// regions in body.
func withFooterBytes(body, footer []byte) []byte {
	out := append(slices.Clone(body), footer...)
	var trailer [trailerSize]byte
	binary.LittleEndian.PutUint32(trailer[0:], uint32(len(footer)))
	binary.LittleEndian.PutUint32(trailer[4:], crc32.Checksum(footer, castagnoli))
	copy(trailer[8:], trailerMagic[:])
	return append(out, trailer[:]...)
}

// rewrite edits a region's bytes in raw and refreshes its checksum.
func rewrite(raw []byte, r *Region, edit func(b []byte)) {
	b := raw[r.Off : r.Off+r.Len]
	edit(b)
	r.CRC = crc32.Checksum(b, castagnoli)
}

func oneColumn(t *testing.T, typ schema.ColumnType, fill func(v *vector.Vector)) []byte {
	t.Helper()
	v := vector.New(typ, 0)
	fill(v)
	raw, _, err := Marshal([]ColumnSpec{{Name: "c", Type: typ}}, []*vector.Vector{v}, WriteOptions{BlockRows: 64})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// values writes vals, nil meaning null, as a one-column segment.
func values(t *testing.T, typ schema.ColumnType, vals ...any) []byte {
	t.Helper()
	return oneColumn(t, typ, func(v *vector.Vector) {
		for _, x := range vals {
			if err := v.AppendAny(x); err != nil {
				t.Fatal(err)
			}
		}
	})
}

// readAll opens raw and decodes every column, turning a panic into an
// error so a test can tell rejecting a file from crashing on it.
func readAll(raw []byte, opts OpenOptions) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	seg, err := FromBytes(raw, opts)
	if err != nil {
		return err
	}
	if len(seg.Footer.Columns) == 0 {
		_, err = seg.DecodeColumn(-1, schema.TypeInt64, nil)
		return err
	}
	for i, c := range seg.Footer.Columns {
		if _, err := seg.DecodeColumn(i, c.Type, nil); err != nil {
			return err
		}
	}
	return nil
}

func assertCorrupt(t *testing.T, raw []byte) {
	t.Helper()
	if err := readAll(raw, OpenOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

type hostileCase struct {
	name string
	raw  []byte
}

func runHostile(t *testing.T, tests []hostileCase) {
	t.Helper()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assertCorrupt(t, tt.raw)
		})
	}
}

func TestOpen_RejectsCraftedFooters(t *testing.T) {
	t.Parallel()
	// +Inf keeps the floats plain: no decimal holds it.
	floats := oneColumn(t, schema.TypeFloat64, func(v *vector.Vector) {
		for i := range 63 {
			v.AppendFloat(float64(i) + 0.5)
		}
		v.AppendFloat(math.Inf(1))
	})
	if seg, err := FromBytes(floats, OpenOptions{}); err != nil || seg.Footer.Columns[0].Chunks[0].Enc != EncPlain {
		t.Fatalf("float fixture is not plain floats (err %v)", err)
	}
	strs := oneColumn(t, schema.TypeString, func(v *vector.Vector) {
		for i := range 64 {
			v.AppendString([]string{"a", "b", "c"}[i%3])
		}
	})
	ints := oneColumn(t, schema.TypeInt64, func(v *vector.Vector) {
		for range 64 {
			v.AppendInt(0)
		}
	})
	tests := []hostileCase{
		{name: "float data read as plain strings", raw: withFooter(t, floats, func(f *Footer) {
			f.Columns[0].Type, f.Columns[0].StrKind = schema.TypeString, StrPlain
		})},
		{name: "dictionary codes past the dictionary", raw: withFooter(t, strs, func(f *Footer) {
			k := &f.Columns[0].Chunks[0]
			k.Base, k.Min, k.Max = k.Base+5, k.Min+5, k.Max+5
		})},
		{name: "a constant block of four billion rows", raw: withFooter(t, ints, func(f *Footer) {
			f.Rows, f.BlockRows = 1<<32-64, 1<<32-64
			f.Columns[0].Chunks[0].Rows = 1<<32 - 64
		})},
	}
	runHostile(t, tests)
}

func TestOpen_DictionaryStatsNameEntries(t *testing.T) {
	t.Parallel()
	one := values(t, schema.TypeString, "a", "a")
	three := values(t, schema.TypeString, "a", "b", "c")
	runHostile(t, []hostileCase{
		{name: "constant past the dictionary without stats", raw: withFooter(t, one, func(f *Footer) {
			k := &f.Columns[0].Chunks[0]
			k.HasStats, k.Base, k.Min, k.Max = false, 1, 0, 0
		})},
		{name: "constant's extrema past the dictionary", raw: withFooter(t, one, func(f *Footer) {
			k := &f.Columns[0].Chunks[0]
			k.Min, k.Max = 64, 64
		})},
		{name: "codes' maximum past the dictionary", raw: withFooter(t, three, func(f *Footer) {
			f.Columns[0].Chunks[0].Max = 64
		})},
	})
}

func TestChunk_ValidityMatchesNulls(t *testing.T) {
	t.Parallel()
	ints := values(t, schema.TypeInt64, 7, nil, 9, nil)
	bools := values(t, schema.TypeBool, true, false, true, false)
	runHostile(t, []hostileCase{
		{name: "validity bit past the last row", raw: func() []byte {
			raw := slices.Clone(ints)
			return withFooter(t, raw, func(f *Footer) {
				rewrite(raw, &f.Columns[0].Chunks[0].Valid, func(b []byte) { b[7] |= 0x80 })
			})
		}()},
		{name: "null count below the validity's", raw: withFooter(t, ints, func(f *Footer) {
			f.Columns[0].Chunks[0].Nulls = 1
			f.Columns[0].Nulls = 1
		})},
		{name: "bool bit past the last row", raw: func() []byte {
			raw := slices.Clone(bools)
			return withFooter(t, raw, func(f *Footer) {
				rewrite(raw, &f.Columns[0].Chunks[0].Data, func(b []byte) { b[7] |= 0x80 })
			})
		}()},
	})
}

func TestOpen_RowsNeedColumnsAndChunks(t *testing.T) {
	t.Parallel()
	ints := values(t, schema.TypeInt64, 1, 2)
	runHostile(t, []hostileCase{
		{name: "rows without columns", raw: withFooter(t, ints, func(f *Footer) {
			f.Rows, f.Columns = 1<<48, nil
		})},
		{name: "rows whose block count overflows", raw: withFooter(t, ints, func(f *Footer) {
			f.Rows, f.Columns[0].Chunks = math.MaxUint64, nil
		})},
	})
}

// A footer may cost a few times its own size in parsed records, never tens.
func TestOpen_FooterCountsBoundAllocation(t *testing.T) {
	zeros := make([]byte, 4<<20)
	tests := []struct {
		name            string
		sorted, columns uint64
	}{
		{name: "columns", columns: 1 << 20},
		{name: "sort keys", sorted: 4 << 20},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &enc{}
			e.uv(FormatVersion)
			e.uv(0)
			e.uv(64)
			e.uv(tt.sorted)
			if tt.sorted == 0 {
				e.uv(tt.columns)
			}
			raw := withFooterBytes(headerMagic[:], append(e.b, zeros...))
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			_, err := FromBytes(raw, OpenOptions{})
			runtime.ReadMemStats(&after)
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("got %v, want ErrCorrupt", err)
			}
			if got := after.TotalAlloc - before.TotalAlloc; got > 8*uint64(len(raw)) {
				t.Fatalf("allocated %d MiB for a %d MiB file", got>>20, len(raw)>>20)
			}
		})
	}
}

func TestChunk_IntValuesWithinStats(t *testing.T) {
	t.Parallel()
	two := values(t, schema.TypeInt64, 100, 101)
	three := values(t, schema.TypeInt64, 100, 101, 102)
	runHostile(t, []hostileCase{
		{name: "column stats below the data", raw: withFooter(t, two, func(f *Footer) {
			f.Columns[0].Min, f.Columns[0].Max = 0, 0
		})},
		{name: "maximum below the data", raw: withFooter(t, three, func(f *Footer) {
			f.Columns[0].Max, f.Columns[0].Chunks[0].Max = 101, 101
		})},
		{name: "base below the minimum", raw: withFooter(t, two, func(f *Footer) {
			f.Columns[0].Chunks[0].Base = 99
		})},
	})
}

func TestDecodeColumn_RejectsAnotherType(t *testing.T) {
	t.Parallel()
	seg, err := FromBytes(values(t, schema.TypeInt64, 1, 2), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	err = func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic: %v", r)
			}
		}()
		_, err = seg.DecodeColumn(0, schema.TypeFloat64, nil)
		return err
	}()
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("decoding an int column as floats: got %v, want ErrCorrupt", err)
	}
}

func TestDict_ExactLayout(t *testing.T) {
	t.Parallel()
	big := values(t, schema.TypeString, strings.Repeat("x", 1<<16), nil)
	nulls := values(t, schema.TypeString, nil, nil)
	three := values(t, schema.TypeString, "a", "b", "c")
	runHostile(t, []hostileCase{
		{name: "a byte past the last entry", raw: withFooter(t, big, func(f *Footer) {
			r := &f.Columns[0].DictData
			r.Len++
			r.CRC = crc32.Checksum(big[r.Off:r.Off+r.Len], castagnoli)
		})},
		{name: "offsets for no entries", raw: withFooter(t, nulls, func(f *Footer) {
			v := f.Columns[0].Chunks[0].Valid
			f.Columns[0].DictOffs = Region{Off: v.Off, Len: 3, CRC: crc32.Checksum(nulls[v.Off:v.Off+3], castagnoli)}
		})},
		{name: "offsets starting past zero", raw: func() []byte {
			raw := slices.Clone(three)
			return withFooter(t, raw, func(f *Footer) {
				rewrite(raw, &f.Columns[0].DictOffs, func(b []byte) { b[0] = 1 })
			})
		}()},
	})
}

func TestVerify_ChecksDataOpenedWithoutChecksums(t *testing.T) {
	t.Parallel()
	raw := oneColumn(t, schema.TypeInt64, func(v *vector.Vector) {
		for i := range 64 {
			v.AppendInt(int64(i * i))
		}
	})
	seg, err := FromBytes(raw, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	r := seg.Footer.Columns[0].Chunks[0].Data
	raw[r.Off] ^= 0xff
	seg, err = FromBytes(raw, OpenOptions{SkipChecksums: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := seg.Verify(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Verify = %v, want ErrCorrupt for a flipped data byte", err)
	}
}

func TestFooter_MinimumRecordSizes(t *testing.T) {
	t.Parallel()
	empty := len(encodeFooter(&Footer{}))
	col := len(encodeFooter(&Footer{Columns: []Column{{}}}))
	chunk := len(encodeFooter(&Footer{Columns: []Column{{Chunks: []Chunk{{}}}}}))
	if col-empty != minColumnBytes || chunk-col != minChunkBytes {
		t.Fatalf("a column record takes at least %d bytes and a chunk %d, want %d and %d", col-empty, chunk-col, minColumnBytes, minChunkBytes)
	}
}

func TestOpen_AcceptsWriterEdges(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		typ  schema.ColumnType
		vals []any
	}{
		{name: "full int range", typ: schema.TypeInt64, vals: []any{int64(math.MinInt64), nil, int64(math.MaxInt64)}},
		{name: "span filling its width", typ: schema.TypeInt64, vals: []any{int64(-7), int64(248), nil}},
		{name: "one null", typ: schema.TypeTimestamp, vals: []any{nil}},
		{name: "signed zeros", typ: schema.TypeFloat64, vals: []any{math.Copysign(0, -1), 0.0, nil}},
		{name: "infinities", typ: schema.TypeFloat64, vals: []any{math.Inf(-1), math.Inf(1)}},
		{name: "empty strings", typ: schema.TypeString, vals: []any{"", nil, ""}},
		{name: "empty and other strings", typ: schema.TypeString, vals: []any{"", "b", nil, "a"}},
		{name: "bools with nulls", typ: schema.TypeBool, vals: []any{true, nil, false}},
		{name: "true and nulls", typ: schema.TypeBool, vals: []any{true, nil}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := readAll(values(t, tt.typ, tt.vals...), OpenOptions{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
