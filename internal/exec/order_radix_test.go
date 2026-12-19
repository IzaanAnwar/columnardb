package exec

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// TestRadixRows_MatchesComparator sorts columns of every fixed-width type,
// with nulls and the edge values of each, in every direction, by radix and
// by rowComparator, and wants the same permutation.
func TestRadixRows_MatchesComparator(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(7, 8))
	ints := []int64{math.MinInt64, math.MinInt64 + 1, -1 << 40, -256, -1, 0, 1, 255, 256, 1 << 40, math.MaxInt64}
	floats := []float64{math.Inf(-1), -math.MaxFloat64, -1.5, -math.SmallestNonzeroFloat64, math.Copysign(0, -1), 0, math.SmallestNonzeroFloat64, 2.25, math.MaxFloat64, math.Inf(1), math.NaN(), -math.NaN()}
	column := func(typ schema.ColumnType, n int, nulls bool) *vector.Vector {
		v := vector.New(typ, n)
		for range n {
			if nulls && rng.IntN(5) == 0 {
				v.AppendNull()
				continue
			}
			switch typ {
			case schema.TypeFloat64:
				v.AppendFloat(floats[rng.IntN(len(floats))])
			case schema.TypeBool:
				v.AppendBool(rng.IntN(2) == 0)
			default:
				v.AppendInt(ints[rng.IntN(len(ints))])
			}
		}
		return v
	}
	types := []schema.ColumnType{schema.TypeInt64, schema.TypeTimestamp, schema.TypeFloat64, schema.TypeBool}
	dirs := []direction{{}, {desc: true}, {nullsFirst: true}, {desc: true, nullsFirst: true}}
	for range 150 {
		n := 1 + rng.IntN(5*radixChunkRows)
		cols := make([]columnOrder, 1+rng.IntN(3))
		for i := range cols {
			cols[i] = columnOrder{column(types[rng.IntN(len(types))], n, rng.IntN(2) == 0), dirs[rng.IntN(len(dirs))]}
		}
		want := sequence(n, func(i int) int { return i })
		slices.SortFunc(want, rowComparator(cols))
		for _, par := range []int{1, 3} {
			if got := radixRows(cols, n, par); !slices.Equal(got, want) {
				t.Fatalf("%d rows of %v, parallelism %d: radix order differs from the comparator's", n, describe(cols), par)
			}
		}
	}
}

// TestRadixRows_IgnoresValuesUnderNulls leaves values in the slots of null
// rows, as a vector masked to nulls may, and wants the comparator's order,
// which ties every null row whatever its slot holds.
func TestRadixRows_IgnoresValuesUnderNulls(t *testing.T) {
	t.Parallel()
	const n = 3 * radixMinRows
	for _, typ := range []schema.ColumnType{schema.TypeInt64, schema.TypeFloat64, schema.TypeBool} {
		v := vector.New(typ, n)
		for i := range n {
			switch {
			case i%3 == 0:
				v.AppendNull()
			case typ == schema.TypeFloat64:
				v.AppendFloat(float64(i % 7))
			case typ == schema.TypeBool:
				v.AppendBool(i%2 == 0)
			default:
				v.AppendInt(int64(i % 7))
			}
		}
		for i := 0; i < n; i += 3 {
			switch typ {
			case schema.TypeFloat64:
				v.Floats[i] = float64(n - i)
			case schema.TypeBool:
				v.Bools.SetTo(i, i%2 == 0)
			default:
				v.Ints[i] = int64(n - i)
			}
		}
		for _, dir := range []direction{{}, {desc: true}, {nullsFirst: true}} {
			cols := []columnOrder{{v, dir}}
			want := sequence(n, func(i int) int { return i })
			slices.SortFunc(want, rowComparator(cols))
			if got := radixRows(cols, n, 2); !slices.Equal(got, want) {
				t.Fatalf("%s: radix order differs from the comparator's", describe(cols))
			}
		}
	}
}

func TestRadixRows_StringsDecline(t *testing.T) {
	t.Parallel()
	v := vector.New(schema.TypeString, 2)
	v.AppendString("b")
	v.AppendString("a")
	if got := radixRows([]columnOrder{{vec: v}}, 2, 1); got != nil {
		t.Fatalf("radixRows over strings = %v, want nil", got)
	}
}

func describe(cols []columnOrder) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = fmt.Sprint(c.vec.Type)
		if c.vec.Valid != nil {
			out[i] += " with nulls"
		}
		if c.dir.desc {
			out[i] += " desc"
		}
		if c.dir.nullsFirst {
			out[i] += " nulls first"
		}
	}
	return out
}
