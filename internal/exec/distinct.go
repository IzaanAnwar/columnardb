package exec

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// runDistinctAggregate computes aggregates among which some count
// distinct values, on the group-by engine rather than with a set per
// group: the distinct values of x in group k are the groups of a group-by
// on k and x whose x is not null. The other aggregates run as usual,
// grouped by k, which also yields the groups whose x are all null. Each
// distinct column then takes one pass of its own, whose groups are
// counted by the k they belong to.
func runDistinctAggregate(ctx context.Context, sc *scan, keys []groupKey, aggs []boundAgg) (*Table, error) {
	var plain []boundAgg
	for _, a := range aggs {
		if a.Fn != plan.AggCountDistinct {
			plain = append(plain, a)
		}
	}
	base, rowOf, err := indexedGroups(ctx, sc, keys, plain)
	if err != nil {
		return nil, err
	}
	rows := 1
	if len(keys) > 0 {
		rows = base.Len()
	}
	res := aggResult(columnsOf(keys), aggs)
	copy(res.Vecs, base.Vecs[:len(keys)])
	next := len(keys)
	counts := map[string][]int64{}
	for i, a := range aggs {
		if a.Fn != plan.AggCountDistinct {
			res.Vecs[len(keys)+i] = base.Vecs[next]
			next++
			continue
		}
		n, ok := counts[a.Column]
		if !ok {
			if n, err = countDistinct(ctx, sc, keys, a.col, rowOf, rows); err != nil {
				return nil, err
			}
			counts[a.Column] = n
		}
		v := res.Vecs[len(keys)+i]
		v.Reserve(len(n))
		for _, c := range n {
			v.AppendInt(c)
		}
	}
	return res, nil
}

// indexedGroups runs the plain aggregates and, under a group-by, maps each
// result row's key, as keyBytes encodes it, to the row.
func indexedGroups(ctx context.Context, sc *scan, keys []groupKey, plain []boundAgg) (*Table, map[string]int32, error) {
	if len(keys) == 0 {
		if len(plain) == 0 {
			return aggResult(nil, nil), nil, nil
		}
		res, err := runGlobalAggregate(ctx, sc, plain)
		return res, nil, err
	}
	g, err := groupRows(ctx, sc, keys, plain)
	if err != nil {
		return nil, nil, err
	}
	defer g.release()
	rowOf := map[string]int32{}
	var kb []byte
	g.eachGroup(func(w *groupWorker, key []uint64) {
		kb = w.keyBytes(kb[:0], key, len(keys))
		rowOf[string(kb)] = int32(len(rowOf))
	})
	res, err := groupResult(columnsOf(keys), plain, g.workers, g.parts, nil)
	return res, rowOf, err
}

// countDistinct returns the number of distinct non-null values of x in
// each row of the plain result, whose keys rowOf indexes.
func countDistinct(ctx context.Context, sc *scan, keys []groupKey, x schema.Column, rowOf map[string]int32, rows int) ([]int64, error) {
	g, err := groupRows(ctx, sc, append(slices.Clip(keys), groupKey{Column: x}), nil)
	if err != nil {
		return nil, err
	}
	defer g.release()
	counts := make([]int64, rows)
	var kb []byte
	missing := false
	g.eachGroup(func(w *groupWorker, key []uint64) {
		switch {
		case w.isNullKey(key, len(keys)):
		case rowOf == nil:
			counts[0]++
		default:
			kb = w.keyBytes(kb[:0], key, len(keys))
			if row, ok := rowOf[string(kb)]; ok {
				counts[row]++
			} else {
				missing = true
			}
		}
	})
	if missing {
		return nil, fmt.Errorf("count(distinct %s): a group the aggregate lacks has values", x.Name)
	}
	return counts, nil
}

// eachGroup calls fn with every merged group's key words, in the order of
// groupResult's rows, and the worker that holds the key.
func (g *grouped) eachGroup(fn func(w *groupWorker, key []uint64)) {
	buf := make([]uint64, g.workers[0].width)
	for _, gp := range g.parts {
		for _, ref := range gp.refs {
			w := g.workers[ref.w]
			fn(w, w.groupKey(ref.k, buf))
		}
	}
}

// keyBytes appends the first n columns of key in a form that is equal for
// equal keys of any worker or group-by: strings by their bytes rather
// than the worker's id.
func (w *groupWorker) keyBytes(dst []byte, key []uint64, n int) []byte {
	for c := range n {
		switch {
		case w.isNullKey(key, c):
			dst = append(dst, 0)
		case w.keys[c].col.Type == schema.TypeString:
			b := w.strs.bytes(uint32(key[c]))
			dst = binary.AppendUvarint(append(dst, 1), uint64(len(b)))
			dst = append(dst, b...)
		default:
			dst = binary.LittleEndian.AppendUint64(append(dst, 1), key[c])
		}
	}
	return dst
}
