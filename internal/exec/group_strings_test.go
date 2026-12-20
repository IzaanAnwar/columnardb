package exec

import (
	"cmp"
	"fmt"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/format"
)

func TestStrInterner(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		strs []string
	}{
		{"empty string", []string{"", "a", "", "a"}},
		{"prefixes", []string{"ab", "a", "abc", "a", "ab"}},
		{"past growth", sequence(5000, func(i int) string { return fmt.Sprintf("s%d", i%3000) })},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var a, b strInterner
			ids := map[string]uint32{}
			for _, s := range tt.strs {
				id := a.intern([]byte(s))
				if prev, ok := ids[s]; ok && prev != id {
					t.Fatalf("%q: id %d, earlier %d", s, id, prev)
				}
				ids[s] = id
				if got := string(a.bytes(id)); got != s {
					t.Fatalf("bytes(%d) = %q, want %q", id, got, s)
				}
			}
			if len(a.hashes) != len(ids) {
				t.Fatalf("%d ids for %d distinct strings", len(a.hashes), len(ids))
			}
			for s, id := range ids {
				if a.hash(id) != b.hash(b.intern([]byte(s))) {
					t.Fatalf("%q hashes differently in two interners", s)
				}
			}
		})
	}
}

// TestStrInterner_RefsAndCopies interns the same strings from two
// dictionaries that code them differently and as copies: each string gets
// one id, and ids compare and match as their strings do, whichever way
// they were interned.
func TestStrInterner_RefsAndCopies(t *testing.T) {
	t.Parallel()
	dict := func(strs ...string) *format.Dict {
		rows := make([]map[string]any, len(strs))
		for i, s := range strs {
			rows[i] = map[string]any{"name": s}
		}
		part, err := memPart(groupTestSchema, 1024, rows)
		if err != nil {
			t.Fatal(err)
		}
		d, err := part.Seg.Dict(part.Seg.ColumnIndex("name"))
		if err != nil || d.Len() != len(strs) {
			t.Fatalf("dictionary of %d entries, err %v", d.Len(), err)
		}
		return d
	}
	d1, d2 := dict("", "a", "b", "bb", "c"), dict("a", "bb", "c", "d")
	var a, b strInterner
	ids := map[string]uint32{}
	intern := func(s *strInterner, id uint32, want string) {
		if got := string(s.bytes(id)); got != want {
			t.Fatalf("bytes(%d) = %q, want %q", id, got, want)
		}
		if s == &a {
			if prev, ok := ids[want]; ok && prev != id {
				t.Fatalf("%q: id %d, earlier %d", want, id, prev)
			}
			ids[want] = id
		}
	}
	x1, x2 := a.addDict(d1), a.addDict(d2)
	if again := a.addDict(d2); again != x2 || len(a.dicts) != 2 {
		t.Fatalf("adding dictionary %d again gave %d, with %d dictionaries", x2, again, len(a.dicts))
	}
	for code := range d1.Len() {
		intern(&a, a.internCode(x1, code), d1.String(code))
	}
	for code := range d2.Len() {
		intern(&a, a.internCode(x2, code), d2.String(code))
	}
	intern(&a, a.intern([]byte("e")), "e")
	intern(&a, a.intern([]byte("bb")), "bb")
	if len(a.hashes) != 7 {
		t.Fatalf("%d ids for 7 distinct strings", len(a.hashes))
	}
	y2 := b.addDict(d2)
	var bids []uint32
	for code := range d2.Len() {
		bids = append(bids, b.internCode(y2, code))
	}
	bids = append(bids, b.intern([]byte("b")), b.intern([]byte("")))
	for s, x := range ids {
		for _, y := range bids {
			other := string(b.bytes(y))
			if got, want := compareStrings(&a, x, &b, y), cmp.Compare(s, other); got != want {
				t.Errorf("compare %q with %q = %d, want %d", s, other, got, want)
			}
			if got := equalStrings(&a, x, &b, y); got != (s == other) {
				t.Errorf("equal %q and %q = %v", s, other, got)
			}
		}
	}
}
