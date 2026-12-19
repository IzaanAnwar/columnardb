package format

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

var allTypes = []ColumnSpec{
	{Name: "i", Type: schema.TypeInt64},
	{Name: "f", Type: schema.TypeFloat64},
	{Name: "b", Type: schema.TypeBool},
	{Name: "s", Type: schema.TypeString},
	{Name: "t", Type: schema.TypeTimestamp},
}

type genConfig struct {
	rows     int
	nullRate float64
	intRange int64
	distinct int
	constant bool
}

func generate(rng *rand.Rand, cfg genConfig) []*vector.Vector {
	vecs := make([]*vector.Vector, len(allTypes))
	for c, spec := range allTypes {
		v := vector.New(spec.Type, cfg.rows)
		for i := 0; i < cfg.rows; i++ {
			if rng.Float64() < cfg.nullRate {
				v.AppendNull()
				continue
			}
			k := rng.Int64N(cfg.intRange)
			if cfg.constant {
				k = 7
			}
			switch spec.Type {
			case schema.TypeInt64, schema.TypeTimestamp:
				v.AppendInt(k - cfg.intRange/2)
			case schema.TypeFloat64:
				v.AppendFloat(float64(k) / 3)
			case schema.TypeBool:
				v.AppendBool(k%2 == 0)
			case schema.TypeString:
				v.AppendString(fmt.Sprintf("v%05d", k%int64(cfg.distinct)))
			}
		}
		vecs[c] = v
	}
	return vecs
}

func assertSameVectors(t *testing.T, want, got *vector.Vector) {
	t.Helper()
	if want.N != got.N {
		t.Fatalf("got %d values, want %d", got.N, want.N)
	}
	for i := 0; i < want.N; i++ {
		w, g := want.Value(i), got.Value(i)
		if fmt.Sprint(w) != fmt.Sprint(g) {
			t.Fatalf("row %d: got %v, want %v", i, g, w)
		}
	}
}

func TestWrite_RoundTrip(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cfg  genConfig
	}{
		{name: "empty", cfg: genConfig{rows: 0, intRange: 10, distinct: 3}},
		{name: "one row", cfg: genConfig{rows: 1, intRange: 10, distinct: 3}},
		{name: "partial block with nulls", cfg: genConfig{rows: 1000, nullRate: 0.2, intRange: 100, distinct: 5}},
		{name: "all null", cfg: genConfig{rows: 300, nullRate: 1, intRange: 100, distinct: 5}},
		{name: "constant", cfg: genConfig{rows: 5000, intRange: 100, distinct: 1, constant: true}},
		{name: "wide ints, unique strings", cfg: genConfig{rows: 20000, nullRate: 0.05, intRange: math.MaxInt64, distinct: 1 << 30}},
		{name: "two byte width", cfg: genConfig{rows: 9000, intRange: 60000, distinct: 300}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(1, uint64(tt.cfg.rows)))
			vecs := generate(rng, tt.cfg)
			raw, _, err := Marshal(allTypes, vecs, WriteOptions{BlockRows: 4096})
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			seg, err := FromBytes(raw, OpenOptions{})
			if err != nil {
				t.Fatalf("FromBytes: %v", err)
			}
			if err := seg.Verify(); err != nil {
				t.Fatalf("Verify: %v", err)
			}
			for c, spec := range allTypes {
				got, err := seg.DecodeColumn(c, spec.Type, nil)
				if err != nil {
					t.Fatalf("DecodeColumn(%s): %v", spec.Name, err)
				}
				assertSameVectors(t, vecs[c], got)
			}
		})
	}
}

func TestWrite_ChoosesEncodings(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(2, 2))
	vecs := generate(rng, genConfig{rows: 10000, intRange: 200, distinct: 10})
	_, f, err := Marshal(allTypes, vecs, WriteOptions{BlockRows: 4096})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	ints := f.Columns[0].Chunks[0]
	if ints.Enc != EncFOR || ints.Width != 1 {
		t.Errorf("int chunk: enc %d width %d, want FOR width 1", ints.Enc, ints.Width)
	}
	if f.Columns[3].StrKind != StrDict || f.Columns[3].DictLen != 10 {
		t.Errorf("string column: kind %d dict %d, want dictionary of 10", f.Columns[3].StrKind, f.Columns[3].DictLen)
	}
	if !f.Columns[3].HasStrStats || f.Columns[3].MinStr != "v00000" || f.Columns[3].MaxStr != "v00009" {
		t.Errorf("string stats: %q..%q", f.Columns[3].MinStr, f.Columns[3].MaxStr)
	}
}

func TestWrite_RejectsBadInput(t *testing.T) {
	t.Parallel()
	short := vector.New(schema.TypeInt64, 1)
	long := vector.New(schema.TypeInt64, 2)
	short.AppendInt(1)
	long.AppendInt(1)
	long.AppendInt(2)
	tests := []struct {
		name string
		cols []ColumnSpec
		vecs []*vector.Vector
		opts WriteOptions
	}{
		{name: "length mismatch", cols: []ColumnSpec{{"a", schema.TypeInt64}, {"b", schema.TypeInt64}}, vecs: []*vector.Vector{short, long}},
		{name: "type mismatch", cols: []ColumnSpec{{"a", schema.TypeString}}, vecs: []*vector.Vector{short}},
		{name: "bad block size", cols: []ColumnSpec{{"a", schema.TypeInt64}}, vecs: []*vector.Vector{short}, opts: WriteOptions{BlockRows: 100}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, _, err := Marshal(tt.cols, tt.vecs, tt.opts); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}
