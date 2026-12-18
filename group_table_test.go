package columnardb

import (
	"math"
	"testing"
)

func TestU64Table_DenseStableIDs(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		keys []uint64
	}{
		{"empty", nil},
		{"extremes", []uint64{0, math.MaxUint64, 1, 0, math.MaxUint64}},
		{"sequential past growth", sequence(5000, func(i int) uint64 { return uint64(i) })},
		{"same low bits", sequence(3000, func(i int) uint64 { return uint64(i) << 40 })},
		{"repeats", sequence(4000, func(i int) uint64 { return uint64(i % 37) })},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var tab u64Table
			want := map[uint64]uint32{}
			for _, k := range tt.keys {
				id, added := tab.getOrAdd(k, uint32(len(want)))
				prev, seen := want[k]
				switch {
				case added == seen:
					t.Fatalf("key %d: added = %v after %d keys", k, added, len(want))
				case seen && id != prev:
					t.Fatalf("key %d: id %d, earlier %d", k, id, prev)
				case !seen && id != uint32(len(want)):
					t.Fatalf("key %d: new id %d, want %d", k, id, len(want))
				}
				want[k] = id
			}
		})
	}
}

func TestWideTable_DenseStableIDs(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		width int
		keys  [][]uint64
	}{
		{"differ in last word", 3, [][]uint64{{1, 2, 3}, {1, 2, 4}, {1, 2, 3}, {0, 0, 0}}},
		{"swapped words", 2, [][]uint64{{1, 2}, {2, 1}, {1, 2}, {2, 1}}},
		{"past growth", 2, sequence(3000, func(i int) []uint64 { return []uint64{uint64(i % 50), uint64(i / 50)} })},
		{"repeats", 2, sequence(3000, func(i int) []uint64 { return []uint64{uint64(i % 7), 1} })},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tab := newWideTable(tt.width)
			var arena []uint64
			want := map[[4]uint64]uint32{}
			for _, k := range tt.keys {
				var mk [4]uint64
				copy(mk[:], k)
				id, added := tab.getOrAdd(hashWords(k), k, arena, uint32(len(want)))
				prev, seen := want[mk]
				switch {
				case added == seen:
					t.Fatalf("key %v: added = %v", k, added)
				case seen && id != prev:
					t.Fatalf("key %v: id %d, earlier %d", k, id, prev)
				}
				if added {
					arena = append(arena, k...)
				}
				want[mk] = id
			}
		})
	}
}

func sequence[T any](n int, f func(int) T) []T {
	out := make([]T, n)
	for i := range out {
		out[i] = f(i)
	}
	return out
}
