package columnardb

import (
	"fmt"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// Agg is an aggregate to compute: build one with CountAll, Count, Sum,
// Avg, Min or Max.
type Agg struct {
	a plan.Agg
}

// CountAll counts rows.
func CountAll() Agg { return Agg{plan.Agg{Fn: plan.AggCountAll}} }

// Count counts non-null values of column.
func Count(column string) Agg { return Agg{plan.Agg{Fn: plan.AggCount, Column: column}} }

// Sum adds up a numeric column; for a bool column it counts true values.
// Integer sums that overflow int64 are an error.
func Sum(column string) Agg { return Agg{plan.Agg{Fn: plan.AggSum, Column: column}} }

// Avg averages a numeric column.
func Avg(column string) Agg { return Agg{plan.Agg{Fn: plan.AggAvg, Column: column}} }

// Min returns the smallest value of column.
func Min(column string) Agg { return Agg{plan.Agg{Fn: plan.AggMin, Column: column}} }

// Max returns the largest value of column.
func Max(column string) Agg { return Agg{plan.Agg{Fn: plan.AggMax, Column: column}} }

// As names the aggregate's output column.
func (a Agg) As(alias string) Agg {
	a.a.Alias = alias
	return a
}

// Name returns the output column name.
func (a Agg) Name() string { return a.a.Name() }

type boundAgg struct {
	plan.Agg
	col schema.Column
	out schema.ColumnType
}

func bindAggs(s *schema.Schema, aggs []plan.Agg) ([]boundAgg, error) {
	out := make([]boundAgg, len(aggs))
	for i, a := range aggs {
		b := boundAgg{Agg: a, out: schema.TypeInt64}
		if a.Fn != plan.AggCountAll {
			c, ok := s.Lookup(a.Column)
			if !ok {
				return nil, fmt.Errorf("%w: %s", plan.ErrUnknownColumn, a.Name())
			}
			b.col = c
			if err := b.setOutputType(); err != nil {
				return nil, err
			}
		}
		out[i] = b
	}
	return out, nil
}

func (b *boundAgg) setOutputType() error {
	t := b.col.Type
	switch b.Fn {
	case plan.AggCount:
		b.out = schema.TypeInt64
	case plan.AggSum:
		switch t {
		case schema.TypeString, schema.TypeTimestamp:
			return fmt.Errorf("cannot sum %s column %q", t, b.col.Name)
		case schema.TypeFloat64:
			b.out = schema.TypeFloat64
		default:
			b.out = schema.TypeInt64
		}
	case plan.AggAvg:
		if t == schema.TypeString {
			return fmt.Errorf("cannot average string column %q", b.col.Name)
		}
		b.out = schema.TypeFloat64
	case plan.AggMin, plan.AggMax:
		b.out = t
	}
	return nil
}

// accumulator is one aggregate's running state, for all rows or one group.
type accumulator struct {
	count     int64
	isum      kernel.Int128
	fsum      kernel.Float2
	hasMinMax bool
	imin      int64
	imax      int64
	fmin      float64
	fmax      float64
	smin      string
	smax      string
}

func (a *accumulator) addInt(x int64) {
	a.count++
	a.isum.Add(x)
	a.mergeIntRange(x, x)
}

func (a *accumulator) mergeIntRange(lo, hi int64) {
	if !a.hasMinMax {
		a.imin, a.imax, a.hasMinMax = lo, hi, true
		return
	}
	a.imin = min(a.imin, lo)
	a.imax = max(a.imax, hi)
}

func (a *accumulator) addFloat(x float64) {
	a.count++
	a.fsum.Add(x)
	a.mergeFloatRange(x, x)
}

func (a *accumulator) mergeFloatRange(lo, hi float64) {
	if !a.hasMinMax {
		a.fmin, a.fmax, a.hasMinMax = lo, hi, true
		return
	}
	a.fmin = math.Min(a.fmin, lo)
	a.fmax = math.Max(a.fmax, hi)
}

func (a *accumulator) mergeStringRange(lo, hi string) {
	if !a.hasMinMax {
		a.smin, a.smax, a.hasMinMax = lo, hi, true
		return
	}
	a.smin = min(a.smin, lo)
	a.smax = max(a.smax, hi)
}

func (a *accumulator) merge(t schema.ColumnType, o *accumulator) {
	a.count += o.count
	a.isum.Merge(o.isum)
	a.fsum.Merge(o.fsum)
	if !o.hasMinMax {
		return
	}
	switch t {
	case schema.TypeFloat64:
		a.mergeFloatRange(o.fmin, o.fmax)
	case schema.TypeString:
		a.mergeStringRange(o.smin, o.smax)
	default:
		a.mergeIntRange(o.imin, o.imax)
	}
}

// appendResult appends the aggregate's final value to v.
func (b *boundAgg) appendResult(v *vector.Vector, a *accumulator) error {
	switch b.Fn {
	case plan.AggCountAll, plan.AggCount:
		v.AppendInt(a.count)
	case plan.AggSum:
		if a.count == 0 {
			v.AppendNull()
		} else if b.out == schema.TypeFloat64 {
			v.AppendFloat(a.fsum.Value())
		} else {
			s, ok := a.isum.Int64()
			if !ok {
				return fmt.Errorf("%s overflows int64", b.Name())
			}
			v.AppendInt(s)
		}
	case plan.AggAvg:
		if a.count == 0 {
			v.AppendNull()
		} else if b.col.Type == schema.TypeFloat64 {
			v.AppendFloat(a.fsum.Mean(a.count))
		} else {
			v.AppendFloat(a.isum.Float64() / float64(a.count))
		}
	case plan.AggMin, plan.AggMax:
		b.appendMinMax(v, a)
	}
	return nil
}

func (b *boundAgg) appendMinMax(v *vector.Vector, a *accumulator) {
	if !a.hasMinMax {
		v.AppendNull()
		return
	}
	isMin := b.Fn == plan.AggMin
	switch b.col.Type {
	case schema.TypeFloat64:
		v.AppendFloat(pick(isMin, a.fmin, a.fmax))
	case schema.TypeString:
		v.AppendString(pick(isMin, a.smin, a.smax))
	case schema.TypeBool:
		v.AppendBool(pick(isMin, a.imin, a.imax) == 1)
	default:
		v.AppendInt(pick(isMin, a.imin, a.imax))
	}
}

func pick[T any](first bool, a, b T) T {
	if first {
		return a
	}
	return b
}
