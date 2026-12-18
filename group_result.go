package columnardb

import (
	"math"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// groupResult builds the result rows of the merged groups.
func groupResult(keys []schema.Column, aggs []boundAgg, workers []*groupWorker, parts []*groupPartition) (*Result, error) {
	res := aggResult(keys, aggs)
	for _, gp := range parts {
		for id, ref := range gp.refs {
			w := workers[ref.w]
			key := w.key(ref.g)
			for c := range keys {
				w.appendKey(res.vecs[c], key, c)
			}
			for i := range aggs {
				acc := gp.aggs[i].accumulator(uint32(id))
				if err := aggs[i].appendResult(res.vecs[len(keys)+i], &acc); err != nil {
					return nil, err
				}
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
