package format

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// everyEncoding writes a segment holding every encoding a footer records:
// FOR at each width, constants, decimals, plain floats, bitmaps, runs of
// integers and of dictionary codes, and dictionary and plain strings, with
// nulls.
func everyEncoding(t testing.TB) []byte {
	t.Helper()
	const rows = 4608
	cols := []ColumnSpec{
		{Name: "w1", Type: schema.TypeInt64},
		{Name: "w2", Type: schema.TypeInt64},
		{Name: "w4", Type: schema.TypeTimestamp},
		{Name: "w8", Type: schema.TypeInt64},
		{Name: "konst", Type: schema.TypeInt64},
		{Name: "price", Type: schema.TypeFloat64},
		{Name: "ratio", Type: schema.TypeFloat64},
		{Name: "flag", Type: schema.TypeBool},
		{Name: "always", Type: schema.TypeBool},
		{Name: "city", Type: schema.TypeString},
		{Name: "uid", Type: schema.TypeString},
		{Name: "runs1", Type: schema.TypeInt64},
		{Name: "runs8", Type: schema.TypeTimestamp},
		{Name: "runcity", Type: schema.TypeString},
		{Name: "hash", Type: schema.TypeInt64},
		{Name: "spread", Type: schema.TypeString},
	}
	vecs := make([]*vector.Vector, len(cols))
	for c, spec := range cols {
		vecs[c] = vector.New(spec.Type, rows)
	}
	for i := range rows {
		if i%11 == 0 {
			for _, v := range vecs {
				v.AppendNull()
			}
			continue
		}
		vecs[0].AppendInt(int64(i % 7))
		vecs[1].AppendInt(int64(i))
		vecs[2].AppendInt(1_700_000_000_000 + int64(i)*1000)
		vecs[3].AppendInt(int64(i) * (math.MaxInt64 / rows))
		vecs[4].AppendInt(42)
		vecs[5].AppendFloat(float64(i%1000+100) / 100)
		vecs[6].AppendFloat(math.Sqrt(float64(i)))
		vecs[7].AppendBool(i%3 == 0)
		vecs[8].AppendBool(true)
		vecs[9].AppendString([]string{"lima", "oslo", "kyiv"}[i%3])
		vecs[10].AppendString(fmt.Sprintf("u%05d", i))
		vecs[11].AppendInt(int64(i / 16 % 7))
		vecs[12].AppendInt(int64(i/32) * (math.MaxInt64 / rows))
		vecs[13].AppendString([]string{"lima", "oslo", "kyiv"}[i/64%3])
		vecs[14].AppendInt(int64(i*7%40) * (math.MaxInt64 / 40))
		vecs[15].AppendString(fmt.Sprintf("v%04d", i%60*5+i/1024))
	}
	raw, _, err := Marshal(cols, vecs, WriteOptions{BlockRows: 1024})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// splitSegment returns a segment's header and regions, and its footer.
func splitSegment(t testing.TB, raw []byte) ([]byte, *Footer) {
	t.Helper()
	tr := raw[len(raw)-trailerSize:]
	start := len(raw) - trailerSize - int(binary.LittleEndian.Uint32(tr))
	f, err := decodeFooter(raw[start : len(raw)-trailerSize])
	if err != nil {
		t.Fatal(err)
	}
	return raw[:start], f
}

func TestFooter_RoundTripsEveryEncoding(t *testing.T) {
	t.Parallel()
	_, f := splitSegment(t, everyEncoding(t))
	seen := map[string]bool{}
	for _, c := range f.Columns {
		for _, k := range c.Chunks {
			seen[fmt.Sprintf("enc %d width %d exp %d", k.Enc, k.Width, k.Exp)] = true
			if c.StrKind == StrDict && k.Enc == EncRLE {
				seen["dictionary code runs"] = true
			}
			if c.StrKind == StrDict && k.Enc == EncIntDict {
				seen["dictionary codes in a block dictionary"] = true
			}
		}
		seen[fmt.Sprintf("string kind %d", c.StrKind)] = true
	}
	for _, want := range []string{
		"enc 0 width 0 exp 0", "enc 1 width 1 exp 0", "enc 1 width 2 exp 0", "enc 1 width 4 exp 0", "enc 1 width 8 exp 0",
		"enc 2 width 0 exp 0", "enc 3 width 0 exp 0", "enc 4 width 2 exp 2", "enc 5 width 1 exp 0", "enc 5 width 8 exp 0",
		"enc 6 width 8 exp 0", "dictionary code runs", "dictionary codes in a block dictionary", "string kind 1", "string kind 2",
	} {
		if !seen[want] {
			t.Fatalf("fixture lacks %s; it has %v", want, seen)
		}
	}
	for _, v := range []uint32{1, FormatVersion} {
		got, err := decodeFooter(encodeFooterVersion(f, v))
		if err != nil {
			t.Fatalf("version %d: %v", v, err)
		}
		want := *f
		want.Version = v
		if !reflect.DeepEqual(got, &want) {
			t.Fatalf("version %d footer changed in a round trip", v)
		}
	}
}

// A segment whose footer is rewritten as version 1 must read exactly as it
// did: only the footer layout differs between the versions.
func TestOpen_V1FooterReadsTheSameValues(t *testing.T) {
	t.Parallel()
	raw := everyEncoding(t)
	body, f := splitSegment(t, raw)
	v2, err := FromBytes(raw, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := FromBytes(withFooterBytes(body, encodeFooterVersion(f, 1)), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if v1.Footer.Version != 1 || v2.Footer.Version != FormatVersion {
		t.Fatalf("footer versions %d and %d", v1.Footer.Version, v2.Footer.Version)
	}
	for i, c := range f.Columns {
		want, err := v2.DecodeColumn(i, c.Type, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := v1.DecodeColumn(i, c.Type, nil)
		if err != nil {
			t.Fatal(err)
		}
		assertSameVectors(t, want, got)
	}
}

// goldenSegments are the version 1 segments of the datastore an older
// release wrote.
func goldenSegments(t testing.TB) [][]byte {
	t.Helper()
	paths, err := filepath.Glob("../../testdata/golden-v1/segments/*.seg")
	if err != nil || len(paths) == 0 {
		t.Fatalf("no golden segments: %v", err)
	}
	var segs [][]byte
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		segs = append(segs, raw)
	}
	return segs
}

func TestOpen_GoldenV1Segments(t *testing.T) {
	t.Parallel()
	for i, raw := range goldenSegments(t) {
		seg, err := FromBytes(raw, OpenOptions{})
		if err != nil {
			t.Fatalf("golden segment %d: %v", i, err)
		}
		if seg.Footer.Version != 1 {
			t.Fatalf("golden segment %d has footer version %d", i, seg.Footer.Version)
		}
		if err := readAll(raw, OpenOptions{}); err != nil {
			t.Fatalf("golden segment %d: %v", i, err)
		}
	}
}

// FuzzFooter feeds mutated footers, with valid checksums, to the reader
// over the regions of real segments: it may reject them, never panic.
// Region checksums are skipped so mutated footers reach the data checks.
func FuzzFooter(f *testing.F) {
	bodies := [][]byte{}
	seed := func(raw []byte) {
		body, footer := splitSegment(f, raw)
		bodies = append(bodies, body)
		f.Add(uint8(len(bodies)-1), encodeFooter(footer))
		f.Add(uint8(len(bodies)-1), encodeFooterVersion(footer, 1))
	}
	seed(everyEncoding(f))
	for _, raw := range goldenSegments(f) {
		seed(raw)
	}
	f.Fuzz(func(t *testing.T, which uint8, footer []byte) {
		raw := withFooterBytes(bodies[int(which)%len(bodies)], footer)
		if err := readAll(raw, OpenOptions{SkipChecksums: true}); err != nil && strings.HasPrefix(err.Error(), "panic") {
			t.Fatal(err)
		}
	})
}
