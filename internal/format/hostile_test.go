package format

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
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
	footer := encodeFooter(f)
	out := append(append([]byte{}, raw[:start]...), footer...)
	var trailer [trailerSize]byte
	binary.LittleEndian.PutUint32(trailer[0:], uint32(len(footer)))
	binary.LittleEndian.PutUint32(trailer[4:], crc32.Checksum(footer, castagnoli))
	copy(trailer[8:], trailerMagic[:])
	return append(out, trailer[:]...)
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

// readAll opens raw and decodes its column, turning a panic into an error
// so a test can tell rejecting a file from crashing on it.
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
	c := seg.Footer.Columns[0]
	_, err = seg.DecodeColumn(0, c.Type, nil)
	return err
}

func TestOpen_RejectsCraftedFooters(t *testing.T) {
	t.Parallel()
	floats := oneColumn(t, schema.TypeFloat64, func(v *vector.Vector) {
		for i := range 64 {
			v.Floats = append(v.Floats, float64(i)+0.5)
		}
		v.N = 64
	})
	strs := oneColumn(t, schema.TypeString, func(v *vector.Vector) {
		for i := range 64 {
			v.Strs = append(v.Strs, []string{"a", "b", "c"}[i%3])
		}
		v.N = 64
	})
	ints := oneColumn(t, schema.TypeInt64, func(v *vector.Vector) {
		v.Ints = make([]int64, 64)
		v.N = 64
	})
	tests := []struct {
		name string
		raw  []byte
	}{
		{name: "float data read as plain strings", raw: withFooter(t, floats, func(f *Footer) {
			f.Columns[0].Type, f.Columns[0].StrKind = schema.TypeString, StrPlain
		})},
		{name: "dictionary codes past the dictionary", raw: withFooter(t, strs, func(f *Footer) {
			f.Columns[0].Chunks[0].Base += 5
		})},
		{name: "a constant block of four billion rows", raw: withFooter(t, ints, func(f *Footer) {
			f.Rows, f.BlockRows = 1<<32-64, 1<<32-64
			f.Columns[0].Chunks[0].Rows = 1<<32 - 64
		})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			seg, err := FromBytes(tt.raw, OpenOptions{})
			if err == nil {
				// Only a reader that can decode the claimed rows cheaply may
				// get this far; it must then refuse the data, not crash.
				if seg.Footer.Rows > 1<<20 {
					t.Fatalf("opened a segment claiming %d rows", seg.Footer.Rows)
				}
				err = readAll(tt.raw, OpenOptions{})
			}
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("got %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestVerify_ChecksDataOpenedWithoutChecksums(t *testing.T) {
	t.Parallel()
	raw := oneColumn(t, schema.TypeInt64, func(v *vector.Vector) {
		for i := range 64 {
			v.Ints = append(v.Ints, int64(i*i))
		}
		v.N = 64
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
