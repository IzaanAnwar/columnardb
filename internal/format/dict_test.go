package format

import (
	"slices"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

func buildDict(t *testing.T, words ...string) *Dict {
	t.Helper()
	v := vector.New(schema.TypeString, len(words))
	for _, w := range words {
		v.AppendString(w)
	}
	raw, _, err := Marshal([]ColumnSpec{{Name: "s", Type: schema.TypeString}}, []*vector.Vector{v}, WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	seg, err := FromBytes(raw, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := seg.Dict(0)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestDict_Lookups(t *testing.T) {
	t.Parallel()
	d := buildDict(t, "pear", "apple", "apricot", "banana", "apple", "")
	if d.Len() != 5 {
		t.Fatalf("Len = %d, want 5", d.Len())
	}
	tests := []struct {
		name     string
		got      int
		expected int
	}{
		{name: "find present", got: d.Find("banana"), expected: 3},
		{name: "find empty string", got: d.Find(""), expected: 0},
		{name: "find absent", got: d.Find("cherry"), expected: -1},
		{name: "lower bound between", got: d.LowerBound("b"), expected: 3},
		{name: "upper bound equal", got: d.UpperBound("apple"), expected: 2},
	}
	for _, tt := range tests {
		if tt.got != tt.expected {
			t.Errorf("%s: got %d, want %d", tt.name, tt.got, tt.expected)
		}
	}
	lo, hi := d.PrefixRange("ap")
	if lo != 1 || hi != 3 {
		t.Errorf("PrefixRange(ap) = [%d,%d), want [1,3)", lo, hi)
	}
}

func TestDict_ContainsCodes(t *testing.T) {
	t.Parallel()
	d := buildDict(t, "xab", "abab", "ba", "cab", "zzz")
	tests := []struct {
		name     string
		sub      string
		expected []int
	}{
		{name: "repeated in one entry", sub: "ab", expected: []int{0, 2, 3}},
		{name: "never across entries", sub: "bba", expected: nil},
		{name: "empty matches all", sub: "", expected: []int{0, 1, 2, 3, 4}},
		{name: "absent", sub: "q", expected: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []int
			d.ContainsCodes([]byte(tt.sub), func(c int) { got = append(got, c) })
			if !slices.Equal(got, tt.expected) {
				t.Errorf("got %v, want %v", got, tt.expected)
			}
		})
	}
}
