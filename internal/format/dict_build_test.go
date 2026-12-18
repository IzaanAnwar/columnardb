package format

import (
	"fmt"
	"io"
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
			want, ok := dictionary(v, 1, v.N)
			if !ok {
				t.Fatal("dictionary stopped below its limit")
			}
			for _, workers := range []int{2, 3, 10} {
				got, _ := dictionary(v, workers, v.N)
				if !slices.Equal(got.dict, want.dict) || !slices.Equal(got.codes, want.codes) || got.lo != want.lo || got.hi != want.hi {
					t.Fatalf("%d workers: dictionary, codes or bounds differ from one pass", workers)
				}
			}
			wantDict, wantCodes := want.dict, want.codes
			if len(wantDict) > 0 && (want.lo != wantDict[0] || want.hi != wantDict[len(wantDict)-1]) {
				t.Fatalf("bounds %q..%q, want %q..%q", want.lo, want.hi, wantDict[0], wantDict[len(wantDict)-1])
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

// A column gets a dictionary up to its distinct-value limit and is stored
// plain past it, with the same bounds either way.
func TestEncodeStringColumn_PlainPastTheLimit(t *testing.T) {
	t.Parallel()
	const rows = 4 * dictPartRows
	tests := []struct {
		name      string
		distinct  int
		nullEach  int
		wantPlain bool
	}{
		{"at the limit", rows / maxDictRatio, 0, false},
		{"one past the limit", rows/maxDictRatio + 1, 0, true},
		{"all distinct", rows, 0, true},
		{"limit counts only non-null rows", rows/maxDictRatio - 10, 4, true},
		{"few values", alwaysDictBelow, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			v := vector.New(schema.TypeString, rows)
			lo, hi := "", ""
			for i := range rows {
				if tt.nullEach > 0 && i%tt.nullEach == 0 {
					v.AppendNull()
					continue
				}
				s := fmt.Sprintf("s%07d", (i*7919)%tt.distinct)
				if lo == "" || s < lo {
					lo = s
				}
				hi = max(hi, s)
				v.AppendString(s)
			}
			for _, workers := range []int{1, 10} {
				col := &Column{}
				_, plain := encodeStringColumn(&regionWriter{w: io.Discard}, col, v, workers)
				if plain != tt.wantPlain || (col.StrKind == StrPlain) != tt.wantPlain {
					t.Fatalf("%d workers: plain %v, kind %v; want plain %v", workers, plain, col.StrKind, tt.wantPlain)
				}
				if col.MinStr != lo || col.MaxStr != hi {
					t.Fatalf("%d workers: bounds %q..%q, want %q..%q", workers, col.MinStr, col.MaxStr, lo, hi)
				}
			}
		})
	}
}
