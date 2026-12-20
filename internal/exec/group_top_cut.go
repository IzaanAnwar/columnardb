package exec

import (
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// A result cut to its first keep rows and ordered first by an aggregate,
// as ORDER BY COUNT(*) DESC LIMIT 10 OFFSET 1000 is, needs from each
// partition only the groups whose aggregate is no worse than the keep-th
// best of all the partitions' groups: any other comes after keep rows.
// Without the cut, each partition keeps its own first keep groups, which
// over many partitions and mostly tied counts means ordering, building
// and then sorting again mostly ties, by their keys.

// leadCut is a partition's groups that the cut keeps: rows, in order of
// their group, with lead their values of the first order column.
type leadCut struct {
	lead *vector.Vector
	rows []int
}

// leadCuts returns each partition's cut, or nil when the first order
// column is not an aggregate of integers without nulls, or the groups are
// too few for a cut.
func leadCuts(keys int, aggs []boundAgg, parts []*groupPartition, top *groupTop) ([]leadCut, error) {
	o := top.order[0]
	if o.col < keys {
		return nil, nil
	}
	agg := o.col - keys
	if t := aggs[agg].out; t != schema.TypeInt64 && t != schema.TypeTimestamp {
		return nil, nil
	}
	cuts := make([]leadCut, len(parts))
	best := make([][]int64, len(parts))
	errs := make([]error, len(parts))
	forEach(len(parts), len(parts) > 1, func(p int) {
		v, err := aggValues(&aggs[agg], agg, parts[p])
		if err != nil || v.Valid != nil {
			errs[p] = err
			return
		}
		cuts[p].lead = v
		for _, r := range firstRows(v.N, min(top.keep, v.N), sliceComparator(v.Ints, o.dir.desc), 1) {
			best[p] = append(best[p], v.Ints[r])
		}
	})
	if err := firstError(errs); err != nil {
		return nil, err
	}
	total := 0
	for p := range cuts {
		if cuts[p].lead == nil {
			return nil, nil
		}
		total += len(best[p])
	}
	if total < top.keep {
		return nil, nil
	}
	isBefore := func(x, y int64) bool {
		if o.dir.desc {
			return x > y
		}
		return x < y
	}
	limit := keepthBest(best, top.keep, isBefore)
	for p := range cuts {
		c := &cuts[p]
		c.rows = make([]int, 0, len(best[p]))
		for i, x := range c.lead.Ints {
			if !isBefore(limit, x) {
				c.rows = append(c.rows, i)
			}
		}
	}
	return cuts, nil
}

// keepthBest returns the keep-th value of lists, each ordered by isBefore
// and together holding at least keep values, merging them in that order.
func keepthBest(lists [][]int64, keep int, isBefore func(x, y int64) bool) int64 {
	heads := make([]int, len(lists))
	var x int64
	for range keep {
		next := -1
		for p, l := range lists {
			if heads[p] < len(l) && (next < 0 || isBefore(l[heads[p]], lists[next][heads[next]])) {
				next = p
			}
		}
		x = lists[next][heads[next]]
		heads[next]++
	}
	return x
}
