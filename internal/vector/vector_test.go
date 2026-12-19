package vector

import (
	"slices"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// A cleared vector keeps its arrays, holds no trace of its old values, and
// takes new ones exactly as a fresh vector does.
func TestVector_ClearThenRefill(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		typ  schema.ColumnType
		fill func(v *Vector, i int)
	}{
		{"int", schema.TypeInt64, func(v *Vector, i int) { v.AppendInt(int64(i)) }},
		{"float", schema.TypeFloat64, func(v *Vector, i int) { v.AppendFloat(float64(i) / 2) }},
		{"bool", schema.TypeBool, func(v *Vector, i int) { v.AppendBool(i%3 == 0) }},
		{"string", schema.TypeString, func(v *Vector, i int) { v.AppendString(string(rune('a' + i%26))) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			v := New(tt.typ, 0)
			v.Reserve(1000)
			for i := range 1000 {
				if i%7 == 0 {
					v.AppendNull()
					continue
				}
				tt.fill(v, i)
			}
			before := capacity(v)
			v.Clear()
			if v.N != 0 || v.Valid != nil || capacity(v) != before {
				t.Fatalf("after Clear: N %d, Valid %v, capacity %d (was %d)", v.N, v.Valid != nil, capacity(v), before)
			}
			if slices.ContainsFunc(v.Strs[:cap(v.Strs)], func(s string) bool { return s != "" }) {
				t.Fatal("Clear kept old strings reachable")
			}
			fresh := New(tt.typ, 0)
			for i := range 100 {
				tt.fill(v, i)
				tt.fill(fresh, i)
			}
			for i := range 100 {
				if v.Value(i) != fresh.Value(i) || v.IsNull(i) {
					t.Fatalf("value %d: got %v, want %v", i, v.Value(i), fresh.Value(i))
				}
			}
		})
	}
}

func capacity(v *Vector) int {
	return cap(v.Ints) + cap(v.Floats) + cap(v.Bools) + cap(v.Strs)
}
