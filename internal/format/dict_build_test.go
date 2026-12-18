package format

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// Building a dictionary over ranges of rows in parallel gives the same
// sorted dictionary and codes as building it in one pass.
func TestDictionary_PartsMatchOnePass(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		rows     int
		distinct int
		nullEach int
	}{
		{"few values", 5 * dictPartRows, 7, 0},
		{"many values with nulls", 3*dictPartRows + 17, 50000, 5},
		{"all null", 2 * dictPartRows, 1, 1},
		{"fewer rows than a part", dictPartRows / 2, 300, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(1, uint64(tt.rows)))
			v := vector.New(schema.TypeString, tt.rows)
			for i := range tt.rows {
				if tt.nullEach > 0 && i%tt.nullEach == 0 {
					v.AppendNull()
					continue
				}
				v.AppendString(fmt.Sprintf("v%d", rng.IntN(tt.distinct)))
			}
			wantDict, wantCodes, wantNonNull := dictionary(v, 1)
			for _, workers := range []int{2, 3, 10} {
				dict, codes, nonNull := dictionary(v, workers)
				if !slices.Equal(dict, wantDict) || !slices.Equal(codes, wantCodes) || nonNull != wantNonNull {
					t.Fatalf("%d workers: dictionary, codes or count differ from one pass", workers)
				}
			}
			if !slices.IsSorted(wantDict) {
				t.Fatal("dictionary is not sorted")
			}
			for i, c := range wantCodes {
				if v.IsNull(i) {
					if c != 0 {
						t.Fatalf("null row %d has code %d", i, c)
					}
					continue
				}
				if wantDict[c] != v.Strs[i] {
					t.Fatalf("row %d: code %d is %q, want %q", i, c, wantDict[c], v.Strs[i])
				}
			}
		})
	}
}
