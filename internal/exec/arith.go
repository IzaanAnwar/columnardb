package exec

import (
	"errors"
	"fmt"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// Arithmetic follows SQL as DuckDB does: integer +, - and * are errors on
// overflow; / is float division, where x/0 is an infinity and 0/0 NaN;
// integer % 0 is an error and float % 0 NaN; an integer meeting a float
// becomes a float; null in gives null out.

func arithType(op plan.ArithOp, l, r schema.ColumnType) (schema.ColumnType, error) {
	for _, t := range []schema.ColumnType{l, r} {
		if t != schema.TypeInt64 && t != schema.TypeFloat64 {
			return "", fmt.Errorf("cannot apply %s to a %s value", op, t)
		}
	}
	if op == plan.ArithDiv || l == schema.TypeFloat64 || r == schema.TypeFloat64 {
		return schema.TypeFloat64, nil
	}
	return schema.TypeInt64, nil
}

func evalArith(op plan.ArithOp, l, r *vector.Vector, name string) (*vector.Vector, error) {
	t, err := arithType(op, l.Type, r.Type)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	n := l.N
	out := &vector.Vector{Type: t, N: n, Valid: bothValid(l.Valid, r.Valid, n)}
	if t == schema.TypeFloat64 {
		out.Floats = floatArith(op, asFloats(l), asFloats(r))
	} else if out.Ints, err = intArith(op, l.Ints[:n], r.Ints[:n], out.Valid); err != nil {
		if err == errDivByZero {
			return nil, fmt.Errorf("%w in %s", err, name)
		}
		return nil, fmt.Errorf("%s %w", name, err)
	}
	zeroNulls(out)
	return out, nil
}

func evalNeg(x *vector.Vector, name string) (*vector.Vector, error) {
	n := x.N
	out := &vector.Vector{Type: x.Type, N: n, Valid: x.Valid}
	switch x.Type {
	case schema.TypeFloat64:
		out.Floats = make([]float64, n)
		for i, v := range x.Floats[:n] {
			out.Floats[i] = -v
		}
	case schema.TypeInt64:
		out.Ints = make([]int64, n)
		for i, v := range x.Ints[:n] {
			if v == math.MinInt64 && !x.IsNull(i) {
				return nil, fmt.Errorf("%s overflows int64", name)
			}
			out.Ints[i] = -v
		}
	default:
		return nil, fmt.Errorf("%s: cannot negate a %s value", name, x.Type)
	}
	return out, nil
}

func floatArith(op plan.ArithOp, a, b []float64) []float64 {
	out := make([]float64, len(a))
	switch op {
	case plan.ArithAdd:
		for i := range out {
			out[i] = a[i] + b[i]
		}
	case plan.ArithSub:
		for i := range out {
			out[i] = a[i] - b[i]
		}
	case plan.ArithMul:
		for i := range out {
			out[i] = a[i] * b[i]
		}
	case plan.ArithDiv:
		for i := range out {
			out[i] = a[i] / b[i]
		}
	case plan.ArithMod:
		for i := range out {
			out[i] = math.Mod(a[i], b[i])
		}
	}
	return out
}

var errDivByZero = errors.New("division by zero")

// intArith computes a op b. A null slot holds zero, which can still
// overflow (0 - MinInt64) or divide, so errors count only where valid.
func intArith(op plan.ArithOp, a, b []int64, valid bitset.Bits) ([]int64, error) {
	out := make([]int64, len(a))
	var overflow int64
	switch op {
	case plan.ArithAdd:
		for i := range out {
			r := a[i] + b[i]
			overflow |= (a[i] ^ r) & (b[i] ^ r)
			out[i] = r
		}
	case plan.ArithSub:
		for i := range out {
			r := a[i] - b[i]
			overflow |= (a[i] ^ b[i]) & (a[i] ^ r)
			out[i] = r
		}
	case plan.ArithMul:
		for i := range out {
			out[i] = a[i] * b[i]
			if mulOverflows(a[i], b[i]) {
				overflow = -1
			}
		}
	case plan.ArithMod:
		for i := range out {
			if b[i] != 0 {
				out[i] = a[i] % b[i]
			} else if valid == nil || valid.Get(i) {
				return nil, errDivByZero
			}
		}
	}
	if overflow < 0 {
		for i := range out {
			if (valid == nil || valid.Get(i)) && intOverflows(op, a[i], b[i]) {
				return nil, fmt.Errorf("overflows int64")
			}
		}
	}
	return out, nil
}

func intOverflows(op plan.ArithOp, x, y int64) bool {
	switch op {
	case plan.ArithAdd:
		r := x + y
		return (x^r)&(y^r) < 0
	case plan.ArithSub:
		r := x - y
		return (x^y)&(x^r) < 0
	}
	return mulOverflows(x, y)
}

func mulOverflows(x, y int64) bool {
	if x == 0 || y == 0 {
		return false
	}
	return (x*y)/y != x || x == math.MinInt64 && y == -1 || y == math.MinInt64 && x == -1
}

func asFloats(v *vector.Vector) []float64 {
	if v.Type == schema.TypeFloat64 {
		return v.Floats[:v.N]
	}
	out := make([]float64, v.N)
	for i, x := range v.Ints[:v.N] {
		out[i] = float64(x)
	}
	return out
}

// bothValid returns the rows where neither a nor b is null, or nil when
// none is.
func bothValid(a, b bitset.Bits, n int) bitset.Bits {
	switch {
	case a == nil && b == nil:
		return nil
	case a == nil:
		return b.Clone()
	case b == nil:
		return a.Clone()
	}
	out := a.Clone()
	out.And(b)
	out.MaskTail(n)
	return out
}

func zeroNulls(v *vector.Vector) {
	if v.Valid == nil {
		return
	}
	for i := 0; i < v.N; i++ {
		if v.Valid.Get(i) {
			continue
		}
		switch v.Type {
		case schema.TypeFloat64:
			v.Floats[i] = 0
		case schema.TypeInt64:
			v.Ints[i] = 0
		}
	}
}
