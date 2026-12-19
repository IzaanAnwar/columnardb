package columnardb

import (
	"fmt"
	"testing"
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
			if len(a.ends) != len(ids) {
				t.Fatalf("%d ids for %d distinct strings", len(a.ends), len(ids))
			}
			for s, id := range ids {
				if a.hash(id) != b.hash(b.intern([]byte(s))) {
					t.Fatalf("%q hashes differently in two interners", s)
				}
			}
		})
	}
}
