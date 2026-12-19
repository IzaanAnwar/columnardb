package exec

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

// TestInlineTable_DenseStableIDs adds keys of three words, nulls among
// them, past several growths, twice over the same kept arrays: the second
// table must start empty whatever the first left in them.
func TestInlineTable_DenseStableIDs(t *testing.T) {
	t.Parallel()
	var kept [2][]inlineSlot[[3]uint64]
	for round := range 2 {
		tab := newInlineTable(&kept)
		want := map[[4]uint64]uint32{}
		groups := 0
		for i := range 5000 {
			// Word 0 null and word 0 zero share their words and differ
			// in the mask alone.
			row := [][]uint64{{uint64(i % 61 / 2)}, {uint64(i % 7)}, {uint64(round)}}
			masks := []uint64{uint64(i % 61 % 2)}
			hashes := make([]uint64, 1)
			hashKeys(row, hashes)
			gids := make([]uint32, 1)
			groups = tab.find(row, masks, hashes, gids, groups)
			k := [4]uint64{row[0][0], row[1][0], row[2][0], masks[0]}
			if prev, seen := want[k]; seen && gids[0] != prev {
				t.Fatalf("round %d key %v: id %d, earlier %d", round, k, gids[0], prev)
			} else if !seen && gids[0] != uint32(len(want)) {
				t.Fatalf("round %d key %v: new id %d, want %d", round, k, gids[0], len(want))
			}
			want[k] = gids[0]
		}
		if groups != len(want) {
			t.Fatalf("round %d: %d groups, want %d", round, groups, len(want))
		}
		key := make([]uint64, 4)
		entries := tab.list(nil)
		if len(entries) != groups {
			t.Fatalf("round %d: %d slots in use, want %d", round, len(entries), groups)
		}
		for _, e := range entries {
			tab.key(e.k, key)
			if want[[4]uint64(key)] != e.g {
				t.Fatalf("round %d: slot %d holds key %v as group %d", round, e.k, key, e.g)
			}
		}
		tab.keep()
	}
}

// TestInlineTable_GrowsAtThreeQuarters fills a fresh table one key at a
// time: it keeps its first slots until they are three quarters full.
func TestInlineTable_GrowsAtThreeQuarters(t *testing.T) {
	t.Parallel()
	var kept [2][]inlineSlot[[2]uint64]
	tab := newInlineTable(&kept)
	groups := 0
	for i := range minTableSlots*3/4 + 1 {
		row := [][]uint64{{uint64(i)}, {7}}
		hashes := make([]uint64, 1)
		hashKeys(row, hashes)
		groups = tab.find(row, []uint64{0}, hashes, make([]uint32, 1), groups)
		want := minTableSlots
		if groups > minTableSlots*3/4 {
			want = 2 * minTableSlots
		}
		if len(tab.slots) != want {
			t.Fatalf("%d groups in %d slots, want %d", groups, len(tab.slots), want)
		}
	}
}
