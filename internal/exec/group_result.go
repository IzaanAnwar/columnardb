package exec

import (
	"math"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// groupResult builds the result rows of the merged groups, each partition
// on its own goroutine when there are several.
func groupResult(keys []schema.Column, aggs []boundAgg, workers []*groupWorker, parts []*groupPartition) (*Table, error) {
	if len(parts) == 1 {
		return partitionResult(keys, aggs, workers, parts[0])
	}
	results := make([]*Table, len(parts))
	errs := make([]error, len(parts))
	forEach(len(parts), true, func(p int) {
		results[p], errs[p] = partitionResult(keys, aggs, workers, parts[p])
	})
	res := aggResult(keys, aggs)
	for p, r := range results {
		if errs[p] != nil {
			return nil, errs[p]
		}
		for i, v := range res.Vecs {
			v.AppendVector(r.Vecs[i])
		}
	}
	return res, nil
}

func partitionResult(keys []schema.Column, aggs []boundAgg, workers []*groupWorker, gp *groupPartition) (*Table, error) {
	res := aggResult(keys, aggs)
	buf := make([]uint64, workers[0].width)
	for id, ref := range gp.refs {
		w := workers[ref.w]
		key := w.groupKey(ref.k, buf)
		for c := range keys {
			w.appendKey(res.Vecs[c], key, c)
		}
		g := gp.state(id)
		for i := range aggs {
			acc := gp.states.accumulator(i, g)
			if err := aggs[i].appendResult(res.Vecs[len(keys)+i], &acc); err != nil {
				return nil, err
			}
		}
	}
	return res, nil
}

func (w *groupWorker) appendKey(v *vector.Vector, key []uint64, c int) {
	if w.isNullKey(key, c) {
		v.AppendNull()
		return
	}
	x := key[c]
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		v.AppendInt(int64(x))
	case schema.TypeFloat64:
		v.AppendFloat(math.Float64frombits(x))
	case schema.TypeBool:
		v.AppendBool(x == 1)
	case schema.TypeString:
		v.AppendString(string(w.strs.bytes(uint32(x))))
	}
}
