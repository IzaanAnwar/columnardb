package exec

import (
	"cmp"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// TestRowComparator checks the typed comparisons against vector.Compare
// for every type and direction, with NaN above every number and nulls
// where the direction puts them.
func TestRowComparator(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	types := []schema.ColumnType{schema.TypeInt64, schema.TypeTimestamp, schema.TypeFloat64, schema.TypeBool, schema.TypeString}
	const n = 200
	for _, typ := range types {
		for _, nulls := range []bool{false, true} {
			v := vector.New(typ, n)
			for range n {
				if nulls && rng.IntN(4) == 0 {
					v.AppendNull()
					continue
				}
				x := rng.IntN(7) - 3
				switch typ {
				case schema.TypeFloat64:
					if x == 3 {
						v.AppendFloat(math.NaN())
						continue
					}
					v.AppendFloat(float64(x) / 2)
				case schema.TypeBool:
					v.AppendBool(x > 0)
				case schema.TypeString:
					v.AppendString(string(rune('a' + x + 3)))
				default:
					v.AppendInt(int64(x))
				}
			}
			for _, dir := range []direction{{}, {desc: true}, {nullsFirst: true}, {desc: true, nullsFirst: true}} {
				got := rowComparator([]columnOrder{{v, dir}})
				for a := range n {
					for b := range n {
						if g, want := got(a, b), wantOrder(v, dir, a, b); g != want {
							t.Fatalf("%v nulls=%v %+v: compare(%v, %v) = %d, want %d", typ, nulls, dir, v.Value(a), v.Value(b), g, want)
						}
					}
				}
			}
		}
	}
}

func wantOrder(v *vector.Vector, dir direction, a, b int) int {
	na, nb := v.IsNull(a), v.IsNull(b)
	if na || nb {
		switch {
		case na && nb:
			return cmp.Compare(a, b)
		case na == dir.nullsFirst:
			return -1
		}
		return 1
	}
	c := vector.Compare(v, a, b)
	if v.Type == schema.TypeFloat64 {
		if x, y := math.IsNaN(v.Floats[a]), math.IsNaN(v.Floats[b]); x || y {
			c = cmp.Compare(btoi(x), btoi(y))
		}
	}
	if dir.desc {
		c = -c
	}
	if c == 0 {
		c = cmp.Compare(a, b)
	}
	return c
}
