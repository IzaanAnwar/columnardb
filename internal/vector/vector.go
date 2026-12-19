// Package vector holds typed, in-memory column vectors: the unit the write
// buffer, the write-ahead log, the segment encoder and query results share.
package vector

import (
	"cmp"
	"fmt"
	"math"
	"time"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// Vector is one column of N values of a single type. Exactly one of Ints,
// Floats, Bools or Strs is used, chosen by Type. Valid is nil when no value
// is null; otherwise bit i is set when value i is not null. Null slots hold
// the zero value.
type Vector struct {
	Type   schema.ColumnType
	N      int
	Ints   []int64 // int64 and timestamp (epoch milliseconds)
	Floats []float64
	Bools  bitset.Bits
	Strs   []string
	Valid  bitset.Bits
}

func New(t schema.ColumnType, capHint int) *Vector {
	v := &Vector{Type: t}
	switch t {
	case schema.TypeInt64, schema.TypeTimestamp:
		v.Ints = make([]int64, 0, capHint)
	case schema.TypeFloat64:
		v.Floats = make([]float64, 0, capHint)
	case schema.TypeBool:
		v.Bools = make(bitset.Bits, 0, bitset.Words(capHint))
	case schema.TypeString:
		v.Strs = make([]string, 0, capHint)
	}
	return v
}

func Nulls(t schema.ColumnType, n int) *Vector {
	v := New(t, n)
	for i := 0; i < n; i++ {
		v.AppendNull()
	}
	return v
}

func (v *Vector) IsNull(i int) bool { return v.Valid != nil && !v.Valid.Get(i) }

func (v *Vector) NullCount() int {
	if v.Valid == nil {
		return 0
	}
	return v.N - v.Valid.Count()
}

func (v *Vector) growBits() {
	if v.Type == schema.TypeBool && bitset.Words(v.N+1) > len(v.Bools) {
		v.Bools = append(v.Bools, 0)
	}
	if v.Valid != nil && bitset.Words(v.N+1) > len(v.Valid) {
		v.Valid = append(v.Valid, 0)
	}
}

func (v *Vector) AppendNull() {
	if v.Valid == nil {
		v.Valid = bitset.Ones(v.N)
		if cap(v.Valid) < bitset.Words(v.N+1) {
			nv := make(bitset.Bits, len(v.Valid), bitset.Words(v.N+1)*2)
			copy(nv, v.Valid)
			v.Valid = nv
		}
	}
	v.growBits()
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		v.Ints = append(v.Ints, 0)
	case schema.TypeFloat64:
		v.Floats = append(v.Floats, 0)
	case schema.TypeString:
		v.Strs = append(v.Strs, "")
	}
	v.N++
}

func (v *Vector) markValid() {
	v.growBits()
	if v.Valid != nil {
		v.Valid.Set(v.N)
	}
}

func (v *Vector) AppendInt(x int64) {
	v.markValid()
	v.Ints = append(v.Ints, x)
	v.N++
}

func (v *Vector) AppendFloat(x float64) {
	v.markValid()
	v.Floats = append(v.Floats, x)
	v.N++
}

func (v *Vector) AppendBool(x bool) {
	v.markValid()
	if x {
		v.Bools.Set(v.N)
	}
	v.N++
}

func (v *Vector) AppendString(x string) {
	v.markValid()
	v.Strs = append(v.Strs, x)
	v.N++
}

func (v *Vector) AppendFrom(src *Vector, i int) {
	if src.IsNull(i) {
		v.AppendNull()
		return
	}
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		v.AppendInt(src.Ints[i])
	case schema.TypeFloat64:
		v.AppendFloat(src.Floats[i])
	case schema.TypeBool:
		v.AppendBool(src.Bools.Get(i))
	case schema.TypeString:
		v.AppendString(src.Strs[i])
	}
}

func (v *Vector) AppendVector(src *Vector) {
	if src.N == 0 {
		return
	}
	if src.Valid != nil && v.Valid == nil {
		v.Valid = bitset.Ones(v.N)
	}
	if v.Valid != nil {
		valid := src.Valid
		if valid == nil {
			valid = bitset.Ones(src.N)
		}
		v.Valid = bitset.Append(v.Valid, v.N, valid, src.N)
	}
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		v.Ints = append(v.Ints, src.Ints[:src.N]...)
	case schema.TypeFloat64:
		v.Floats = append(v.Floats, src.Floats[:src.N]...)
	case schema.TypeBool:
		v.Bools = bitset.Append(v.Bools, v.N, src.Bools, src.N)
	case schema.TypeString:
		v.Strs = append(v.Strs, src.Strs[:src.N]...)
	}
	v.N += src.N
}

// Reserve makes room for exactly n values in all, so appends up to that
// many copy nothing.
func (v *Vector) Reserve(n int) {
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		v.Ints = reserve(v.Ints, n)
	case schema.TypeFloat64:
		v.Floats = reserve(v.Floats, n)
	case schema.TypeBool:
		v.Bools = reserve(v.Bools, bitset.Words(n))
	case schema.TypeString:
		v.Strs = reserve(v.Strs, n)
	}
}

// reserve returns s with a capacity of at least n. Unlike slices.Grow it
// allocates exactly n, not append's rounded-up growth, so a caller sizing
// a buffer to a limit gets that limit.
func reserve[T any](s []T, n int) []T {
	if cap(s) >= n {
		return s
	}
	out := make([]T, len(s), n)
	copy(out, s)
	return out
}

// Clear empties v but keeps its arrays for the values appended next. The
// strings it held are dropped, so it does not keep them alive.
func (v *Vector) Clear() {
	clear(v.Strs)
	v.N, v.Valid = 0, nil
	v.Ints, v.Floats, v.Bools, v.Strs = v.Ints[:0], v.Floats[:0], v.Bools[:0], v.Strs[:0]
}

// Value returns value i boxed: int64, float64, bool, string, time.Time
// (timestamps, in UTC) or nil.
func (v *Vector) Value(i int) any {
	if v.IsNull(i) {
		return nil
	}
	switch v.Type {
	case schema.TypeInt64:
		return v.Ints[i]
	case schema.TypeTimestamp:
		return time.UnixMilli(v.Ints[i]).UTC()
	case schema.TypeFloat64:
		return v.Floats[i]
	case schema.TypeBool:
		return v.Bools.Get(i)
	case schema.TypeString:
		return v.Strs[i]
	}
	return nil
}

// Permute returns a new vector whose value i is v's value perm[i].
func (v *Vector) Permute(perm []int) *Vector {
	out := New(v.Type, len(perm))
	if v.Valid == nil {
		switch v.Type {
		case schema.TypeInt64, schema.TypeTimestamp:
			out.Ints = out.Ints[:len(perm)]
			for i, p := range perm {
				out.Ints[i] = v.Ints[p]
			}
			out.N = len(perm)
			return out
		case schema.TypeFloat64:
			out.Floats = out.Floats[:len(perm)]
			for i, p := range perm {
				out.Floats[i] = v.Floats[p]
			}
			out.N = len(perm)
			return out
		case schema.TypeString:
			out.Strs = out.Strs[:len(perm)]
			for i, p := range perm {
				out.Strs[i] = v.Strs[p]
			}
			out.N = len(perm)
			return out
		}
	}
	for _, p := range perm {
		out.AppendFrom(v, p)
	}
	return out
}

// AppendAny appends a boxed Go value, converting where the conversion is
// lossless. It is the adapter behind the row-oriented insert API.
func (v *Vector) AppendAny(x any) error {
	if x == nil {
		v.AppendNull()
		return nil
	}
	switch v.Type {
	case schema.TypeInt64:
		n, ok := toInt64(x)
		if !ok {
			return fmt.Errorf("expected an integer, got %T", x)
		}
		v.AppendInt(n)
	case schema.TypeTimestamp:
		switch t := x.(type) {
		case time.Time:
			v.AppendInt(t.UnixMilli())
		case *time.Time:
			if t == nil {
				v.AppendNull()
				return nil
			}
			v.AppendInt(t.UnixMilli())
		default:
			n, ok := toInt64(x)
			if !ok {
				return fmt.Errorf("expected time.Time or epoch milliseconds, got %T", x)
			}
			v.AppendInt(n)
		}
	case schema.TypeFloat64:
		var f float64
		switch t := x.(type) {
		case float64:
			f = t
		case float32:
			f = float64(t)
		case *float64:
			if t == nil {
				v.AppendNull()
				return nil
			}
			f = *t
		default:
			n, ok := toInt64(x)
			if !ok {
				return fmt.Errorf("expected a float, got %T", x)
			}
			f = float64(n)
		}
		if math.IsNaN(f) {
			return fmt.Errorf("NaN is not allowed")
		}
		v.AppendFloat(f)
	case schema.TypeBool:
		switch t := x.(type) {
		case bool:
			v.AppendBool(t)
		case *bool:
			if t == nil {
				v.AppendNull()
				return nil
			}
			v.AppendBool(*t)
		default:
			return fmt.Errorf("expected bool, got %T", x)
		}
	case schema.TypeString:
		switch t := x.(type) {
		case string:
			v.AppendString(t)
		case []byte:
			v.AppendString(string(t))
		case *string:
			if t == nil {
				v.AppendNull()
				return nil
			}
			v.AppendString(*t)
		default:
			return fmt.Errorf("expected string, got %T", x)
		}
	}
	return nil
}

func toInt64(x any) (int64, bool) {
	switch t := x.(type) {
	case int64:
		return t, true
	case int:
		return int64(t), true
	case int32:
		return int64(t), true
	case int16:
		return int64(t), true
	case int8:
		return int64(t), true
	case uint8:
		return int64(t), true
	case uint16:
		return int64(t), true
	case uint32:
		return int64(t), true
	case uint64:
		if t > math.MaxInt64 {
			return 0, false
		}
		return int64(t), true
	case uint:
		if uint64(t) > math.MaxInt64 {
			return 0, false
		}
		return int64(t), true
	case *int64:
		if t == nil {
			return 0, false
		}
		return *t, true
	case float64:
		if t != math.Trunc(t) || t < math.MinInt64 || t >= math.MaxInt64 {
			return 0, false
		}
		return int64(t), true
	}
	return 0, false
}

// Slice returns rows [from, from+n) as a vector that shares v's value
// slices and owns copies of its bitmaps.
func (v *Vector) Slice(from, n int) *Vector {
	out := &Vector{Type: v.Type, N: n}
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		out.Ints = v.Ints[from : from+n : from+n]
	case schema.TypeFloat64:
		out.Floats = v.Floats[from : from+n : from+n]
	case schema.TypeBool:
		out.Bools = v.Bools.Slice(from, n)
	case schema.TypeString:
		out.Strs = v.Strs[from : from+n : from+n]
	}
	if v.Valid != nil {
		out.Valid = v.Valid.Slice(from, n)
	}
	return out
}

// Compare orders rows a and b of v, nulls first.
func Compare(v *Vector, a, b int) int {
	na, nb := v.IsNull(a), v.IsNull(b)
	switch {
	case na && nb:
		return 0
	case na:
		return -1
	case nb:
		return 1
	}
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		return cmp.Compare(v.Ints[a], v.Ints[b])
	case schema.TypeFloat64:
		return cmp.Compare(v.Floats[a], v.Floats[b])
	case schema.TypeBool:
		x, y := v.Bools.Get(a), v.Bools.Get(b)
		switch {
		case x == y:
			return 0
		case !x:
			return -1
		}
		return 1
	}
	return cmp.Compare(v.Strs[a], v.Strs[b])
}
