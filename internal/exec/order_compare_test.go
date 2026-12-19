package exec

import (
	"cmp"
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// TestRowComparator checks the typed comparisons against vector.Compare,
// nulls first ascending and last descending, for every type.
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
					v.AppendFloat(float64(x) / 2)
				case schema.TypeBool:
					v.AppendBool(x > 0)
				case schema.TypeString:
					v.AppendString(string(rune('a' + x + 3)))
				default:
					v.AppendInt(int64(x))
				}
			}
			for _, desc := range []bool{false, true} {
				got := rowComparator([]columnOrder{{v, desc}})
				for a := range n {
					for b := range n {
						want := vector.Compare(v, a, b)
						if desc {
							want = -want
						}
						if want == 0 {
							want = cmp.Compare(a, b)
						}
						if g := got(a, b); g != want {
							t.Fatalf("%v nulls=%v desc=%v: compare(%v, %v) = %d, want %d", typ, nulls, desc, v.Value(a), v.Value(b), g, want)
						}
					}
				}
			}
		}
	}
}
