package format

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

var floatSpec = []ColumnSpec{{Name: "f", Type: schema.TypeFloat64}}

// null marks a null in float test inputs.
var null = math.NaN()

func floatVector(vals []float64) *vector.Vector {
	v := vector.New(schema.TypeFloat64, len(vals))
	for _, x := range vals {
		if math.IsNaN(x) {
			v.AppendNull()
		} else {
			v.AppendFloat(x)
		}
	}
	return v
}

// roundTripFloats encodes vals as one block and checks every value comes
// back bit-identical. It returns the block's chunk.
func roundTripFloats(t *testing.T, vals []float64) Chunk {
	t.Helper()
	raw, _, err := Marshal(floatSpec, []*vector.Vector{floatVector(vals)}, WriteOptions{BlockRows: 64 * ((len(vals) + 63) / 64)})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	seg, err := FromBytes(raw, OpenOptions{})
	if err != nil {
		t.Fatalf("FromBytes: %v", err)
	}
	got, err := seg.DecodeColumn(0, schema.TypeFloat64, nil)
	if err != nil {
		t.Fatalf("DecodeColumn: %v", err)
	}
	for i, x := range vals {
		if math.IsNaN(x) {
			if !got.IsNull(i) {
				t.Fatalf("row %d: got %v, want null", i, got.Floats[i])
			}
			continue
		}
		if got.IsNull(i) || math.Float64bits(got.Floats[i]) != math.Float64bits(x) {
			t.Fatalf("row %d: got %v (%#x), want %v (%#x)", i, got.Floats[i], math.Float64bits(got.Floats[i]), x, math.Float64bits(x))
		}
	}
	return seg.Footer.Columns[0].Chunks[0]
}

func TestEncodeFloat_ChoosesDecimal(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		vals      []float64
		wantEnc   uint8
		wantExp   uint8
		wantWidth uint8
	}{
		{name: "prices", vals: []float64{123.45, 0.99, 10, 7.5, 99.99}, wantEnc: EncDecimal, wantExp: 2, wantWidth: 2},
		{name: "integers", vals: []float64{3, 1, 200}, wantEnc: EncDecimal, wantExp: 0, wantWidth: 1},
		{name: "negatives", vals: []float64{-1.5, -0.25, 3.75}, wantEnc: EncDecimal, wantExp: 2, wantWidth: 2},
		{name: "nulls are skipped", vals: []float64{null, 1.1, null, 2.2}, wantEnc: EncDecimal, wantExp: 1, wantWidth: 1},
		{name: "large magnitude, small spread", vals: []float64{123456789.125, 123456789.5}, wantEnc: EncDecimal, wantExp: 3, wantWidth: 2},
		{name: "exponent rises late", vals: []float64{1, 2, 3, 0.001}, wantEnc: EncDecimal, wantExp: 3, wantWidth: 2},
		{name: "tiny decimals", vals: []float64{1e-15, 2e-15, 7e-15}, wantEnc: EncDecimal, wantExp: 15, wantWidth: 1},
		{name: "positive zero", vals: []float64{0, 1.5}, wantEnc: EncDecimal, wantExp: 1, wantWidth: 1},
		{name: "0.1+0.2 (one ulp above 0.3) is not decimal", vals: []float64{math.Nextafter(0.3, 1), 1}, wantEnc: EncPlain},
		{name: "thirds", vals: []float64{1.0 / 3, 2.0 / 3}, wantEnc: EncPlain},
		{name: "1e300", vals: []float64{1e300, 1}, wantEnc: EncPlain},
		{name: "subnormal", vals: []float64{5e-324, 1}, wantEnc: EncPlain},
		{name: "negative zero", vals: []float64{math.Copysign(0, -1), 1}, wantEnc: EncPlain},
		{name: "both zeros", vals: []float64{math.Copysign(0, -1), 0}, wantEnc: EncPlain},
		{name: "infinity", vals: []float64{math.Inf(1), 1}, wantEnc: EncPlain},
		{name: "negative infinity", vals: []float64{math.Inf(-1), 1}, wantEnc: EncPlain},
		{name: "beyond 2^53", vals: []float64{1 << 54, 1}, wantEnc: EncPlain},
		{name: "spread needs 8 bytes", vals: []float64{-1e15, 1e15}, wantEnc: EncPlain},
		{name: "16 digits", vals: []float64{1.234567890123456, 1}, wantEnc: EncPlain},
		{name: "constant", vals: []float64{2.5, 2.5}, wantEnc: EncConst},
		{name: "all null", vals: []float64{null, null}, wantEnc: EncConst},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			k := roundTripFloats(t, tt.vals)
			if k.Enc != tt.wantEnc {
				t.Fatalf("encoding %d, want %d", k.Enc, tt.wantEnc)
			}
			if tt.wantEnc == EncDecimal && (k.Exp != tt.wantExp || k.Width != tt.wantWidth) {
				t.Fatalf("exp %d width %d, want exp %d width %d", k.Exp, k.Width, tt.wantExp, tt.wantWidth)
			}
		})
	}
}

// randomDecimals returns n values with up to exp fractional digits around
// center, with some nulls.
func randomDecimals(rng *rand.Rand, n int, exp int, center, spread float64) []float64 {
	p := pow10[exp]
	vals := make([]float64, n)
	for i := range vals {
		if rng.IntN(10) == 0 {
			vals[i] = null
			continue
		}
		units := math.Round((center + (rng.Float64()*2-1)*spread) * p)
		vals[i] = units / p
	}
	return vals
}

func TestEncodeFloat_RandomDecimalsRoundTrip(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		exp            int
		center, spread float64
	}{
		{name: "cents", exp: 2, center: 50, spread: 50},
		{name: "negative cents", exp: 2, center: -1000, spread: 999},
		{name: "integers", exp: 0, center: 0, spread: 1e9},
		{name: "six digits", exp: 6, center: 3, spread: 1000},
		{name: "large magnitude", exp: 1, center: 1e14, spread: 1e8},
		{name: "fifteen digits", exp: 15, center: 0, spread: 1e-6},
		{name: "mixed signs", exp: 4, center: 0, spread: 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(uint64(tt.exp), 8))
			for range 20 {
				k := roundTripFloats(t, randomDecimals(rng, 1000, tt.exp, tt.center, tt.spread))
				if k.Enc != EncDecimal || int(k.Exp) > tt.exp {
					t.Fatalf("encoding %d exp %d, want decimal with exp <= %d", k.Enc, k.Exp, tt.exp)
				}
			}
		})
	}
}

func TestEncodeFloat_RandomFloatsRoundTrip(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(5, 5))
	for range 50 {
		vals := make([]float64, 500)
		for i := range vals {
			vals[i] = math.Float64frombits(rng.Uint64())
			if math.IsNaN(vals[i]) {
				vals[i] = rng.NormFloat64()
			}
		}
		roundTripFloats(t, vals)
	}
}

func TestDecimalRange_MatchesDecodedComparison(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		exp            int
		center, spread float64
	}{
		{name: "cents", exp: 2, center: 50, spread: 50},
		{name: "negative", exp: 3, center: -20, spread: 10},
		{name: "large magnitude", exp: 1, center: 1e14, spread: 1e6},
		{name: "tiny", exp: 15, center: 0, spread: 1e-12},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(uint64(tt.exp), 9))
			vals := randomDecimals(rng, 2000, tt.exp, tt.center, tt.spread)
			raw, _, err := Marshal(floatSpec, []*vector.Vector{floatVector(vals)}, WriteOptions{BlockRows: 2048})
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			seg, err := FromBytes(raw, OpenOptions{})
			if err != nil {
				t.Fatalf("FromBytes: %v", err)
			}
			cv, err := seg.Chunk(0, 0)
			if err != nil {
				t.Fatalf("Chunk: %v", err)
			}
			if cv.Enc != EncDecimal {
				t.Fatalf("encoding %d, want decimal", cv.Enc)
			}
			get := IntReader(cv)
			for range 500 {
				lo, hi := rangeBound(rng, vals, tt.center, tt.spread), rangeBound(rng, vals, tt.center, tt.spread)
				dlo, span, ok := DecimalRange(cv.Chunk, lo, hi)
				for i, x := range vals {
					if math.IsNaN(x) {
						continue
					}
					d := uint64(get(i) - cv.Base)
					got := ok && d-dlo <= span
					if want := lo <= x && x <= hi; got != want {
						t.Fatalf("[%v, %v] on %v: got %v, want %v", lo, hi, x, got, want)
					}
				}
			}
		})
	}
}

// rangeBound picks a filter bound that is often a stored value or its
// float neighbour, where rounding of bound*10^e matters most.
func rangeBound(rng *rand.Rand, vals []float64, center, spread float64) float64 {
	x := vals[rng.IntN(len(vals))]
	if math.IsNaN(x) {
		x = center
	}
	switch rng.IntN(6) {
	case 0:
		return math.Nextafter(x, math.Inf(1))
	case 1:
		return math.Nextafter(x, math.Inf(-1))
	case 2:
		return center + (rng.Float64()*2-1)*spread*1.2
	case 3:
		return math.Inf(rng.IntN(2)*2 - 1)
	}
	return x
}

func TestCheckChunkShape_DecimalBaseMustMatchStats(t *testing.T) {
	t.Parallel()
	k := Chunk{Enc: EncDecimal, Width: 1, Exp: 2, Base: 125, Rows: 2, Data: Region{Len: 2},
		HasStats: true, Min: math.Float64bits(1.25), Max: math.Float64bits(1.26)}
	if err := checkChunkShape(&Column{Type: schema.TypeFloat64}, &k); err != nil {
		t.Fatalf("intact chunk rejected: %v", err)
	}
	k.Base = 126
	if err := checkChunkShape(&Column{Type: schema.TypeFloat64}, &k); err == nil {
		t.Fatal("a base that shifts every value by one step was accepted")
	}
	// Near 2^53 two adjacent integers decode to the same float, so only the
	// writer's own choice of base may pass.
	big := Chunk{Enc: EncDecimal, Width: 1, Exp: 1, Base: 9007199254739992, Rows: 2, Data: Region{Len: 2},
		HasStats: true, Min: math.Float64bits(900719925473999.2), Max: math.Float64bits(900719925473999.4)}
	if err := checkChunkShape(&Column{Type: schema.TypeFloat64}, &big); err != nil {
		t.Fatalf("intact chunk near 2^53 rejected: %v", err)
	}
	big.Base++
	if err := checkChunkShape(&Column{Type: schema.TypeFloat64}, &big); err == nil {
		t.Fatal("a base one above the writer's, decoding to the same minimum, was accepted")
	}
}

func TestEncodeFloat_DecimalWhenRoundingPicksTheWrongNeighbour(t *testing.T) {
	t.Parallel()
	vals := []float64{4.000000000000004, 4.000000000000005}
	if k := roundTripFloats(t, vals); k.Enc != EncDecimal || k.Exp != 15 {
		t.Fatalf("enc %d exp %d, want decimal at exponent 15", k.Enc, k.Exp)
	}
}

func TestCheckChunkShape_Decimal(t *testing.T) {
	t.Parallel()
	good := Chunk{Enc: EncDecimal, Width: 2, Exp: 2, Base: 100, Rows: 4, Data: Region{Len: 8},
		HasStats: true, Min: math.Float64bits(1), Max: math.Float64bits(2)}
	tests := []struct {
		name    string
		typ     schema.ColumnType
		edit    func(k *Chunk)
		wantErr bool
	}{
		{name: "valid", typ: schema.TypeFloat64, edit: func(*Chunk) {}},
		{name: "width 8", typ: schema.TypeFloat64, edit: func(k *Chunk) { k.Width, k.Data.Len = 8, 32 }, wantErr: true},
		{name: "base beyond 2^53", typ: schema.TypeFloat64, edit: func(k *Chunk) { k.Base = maxDecimal + 1 }, wantErr: true},
		{name: "short data", typ: schema.TypeFloat64, edit: func(k *Chunk) { k.Data.Len = 6 }, wantErr: true},
		{name: "decimal on an int column", typ: schema.TypeInt64, edit: func(*Chunk) {}, wantErr: true},
		{name: "FOR on a float column", typ: schema.TypeFloat64, edit: func(k *Chunk) { k.Enc = EncFOR }, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			k := good
			tt.edit(&k)
			if err := checkChunkShape(&Column{Type: tt.typ}, &k); (err != nil) != tt.wantErr {
				t.Fatalf("got error %v, want error %v", err, tt.wantErr)
			}
		})
	}
}

func TestGatherFloats_MatchesFloatReader(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		vals      []float64
		wantEnc   uint8
		wantWidth uint8
	}{
		{name: "decimal width 1", vals: []float64{3, 1, 200, null, 7}, wantEnc: EncDecimal, wantWidth: 1},
		{name: "decimal width 2", vals: []float64{123.45, 0.99, null, -7.5, 99.99}, wantEnc: EncDecimal, wantWidth: 2},
		{name: "decimal width 4", vals: []float64{-1e6, 0.5, 2e6, null, 12.25}, wantEnc: EncDecimal, wantWidth: 4},
		{name: "constant", vals: []float64{2.5, 2.5, 2.5}, wantEnc: EncConst},
		{name: "plain", vals: []float64{1.0 / 3, math.Inf(-1), math.Copysign(0, -1), null}, wantEnc: EncPlain},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			raw, _, err := Marshal(floatSpec, []*vector.Vector{floatVector(tt.vals)}, WriteOptions{BlockRows: 64})
			if err != nil {
				t.Fatal(err)
			}
			seg, err := FromBytes(raw, OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			cv, err := seg.Chunk(0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if cv.Enc != tt.wantEnc || (cv.Enc == EncDecimal && cv.Width != tt.wantWidth) {
				t.Fatalf("encoding %d width %d, want %d width %d", cv.Enc, cv.Width, tt.wantEnc, tt.wantWidth)
			}
			var rows []int32
			for r := len(tt.vals) - 1; r >= 0; r -= 2 {
				rows = append(rows, int32(r))
			}
			got := make([]float64, len(rows))
			GatherFloats(cv, rows, got)
			read := FloatReader(cv)
			for i, r := range rows {
				if want := read(int(r)); math.Float64bits(got[i]) != math.Float64bits(want) {
					t.Errorf("row %d: got %v, want %v", r, got[i], want)
				}
			}
		})
	}
}
