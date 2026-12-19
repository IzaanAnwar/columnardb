package exec

import (
	"fmt"
	"math/bits"

	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// assemble returns res, which holds nKeys group columns, then p.run, then
// any extra columns, with the requested aggregates in place of p.run.
func (p *aggPlan) assemble(res *Table, nKeys int) (*Table, error) {
	out := &Table{}
	out.Columns = append(out.Columns, res.Columns[:nKeys]...)
	out.Vecs = append(out.Vecs, res.Vecs[:nKeys]...)
	run := res.Vecs[nKeys:]
	for i := range p.derive {
		d := &p.derive[i]
		v := run[d.of]
		if !d.direct {
			var err error
			if v, err = d.compute(run[d.of], run[d.count]); err != nil {
				return nil, err
			}
		}
		out.Columns = append(out.Columns, schema.Column{Name: d.name, Type: v.Type})
		out.Vecs = append(out.Vecs, v)
	}
	out.Columns = append(out.Columns, res.Columns[nKeys+len(p.run):]...)
	out.Vecs = append(out.Vecs, run[len(p.run):]...)
	return out, nil
}

// compute derives the aggregate per group from x's aggregate of, and,
// for SUM and AVG, from x's count n.
func (d *derivedAgg) compute(of, n *vector.Vector) (*vector.Vector, error) {
	if d.fn == plan.AggCount {
		return of, nil
	}
	typ := schema.TypeInt64
	if d.isFloat || d.fn == plan.AggAvg {
		typ = schema.TypeFloat64
	}
	out := vector.New(typ, of.N)
	for i := 0; i < of.N; i++ {
		if d.fn == plan.AggMin || d.fn == plan.AggMax {
			if err := d.appendMoved(out, of, i); err != nil {
				return nil, err
			}
			continue
		}
		cnt := n.Ints[i]
		if cnt == 0 {
			out.AppendNull()
			continue
		}
		if d.isFloat {
			t := d.moveSum(floatAt(of, i), float64(cnt))
			out.AppendFloat(pick(d.fn == plan.AggSum, t, t/float64(cnt)))
			continue
		}
		t := d.moveIntSum(of.Ints[i], uint64(cnt))
		if d.fn == plan.AggAvg {
			out.AppendFloat(t.Float64() / float64(cnt))
			continue
		}
		s, ok := t.Int64()
		if !ok {
			return nil, fmt.Errorf("%s %w", d.name, errOverflow)
		}
		out.AppendInt(s)
	}
	return out, nil
}

func (d *derivedAgg) appendMoved(out, of *vector.Vector, i int) error {
	switch {
	case of.IsNull(i):
		out.AppendNull()
	case d.isFloat:
		out.AppendFloat(d.moveFloat(floatAt(of, i)))
	default:
		m, ok := d.moveInt(of.Ints[i])
		if !ok {
			return fmt.Errorf("%s %w", d.name, errOverflow)
		}
		out.AppendInt(m)
	}
	return nil
}

func floatAt(v *vector.Vector, i int) float64 {
	if v.Type == schema.TypeFloat64 {
		return v.Floats[i]
	}
	return float64(v.Ints[i])
}

// moveSum moves the exact sum s of n values by c per value. A row by
// row float sum that comes to zero is +0, so this one is too.
func (d *derivedAgg) moveSum(s, n float64) float64 {
	cn := d.cf * n
	var t float64
	switch d.form {
	case xPlusC:
		t = s + cn
	case xMinusC:
		t = s - cn
	default:
		t = cn - s
	}
	if t == 0 {
		return 0
	}
	return t
}

func (d *derivedAgg) moveIntSum(s int64, n uint64) kernel.Int128 {
	var t, cn kernel.Int128
	cn.AddMul(d.ci, n)
	switch d.form {
	case xPlusC:
		t.Add(s)
		t.Merge(cn)
	case xMinusC:
		t.Add(s)
		t.Merge(negate128(cn))
	default:
		t.Merge(cn)
		var sv kernel.Int128
		sv.Add(s)
		t.Merge(negate128(sv))
	}
	return t
}

func negate128(x kernel.Int128) kernel.Int128 {
	lo, borrow := bits.Sub64(0, x.Lo, 0)
	return kernel.Int128{Lo: lo, Hi: -x.Hi - int64(borrow)}
}
