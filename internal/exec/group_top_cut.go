package exec

import (
	"slices"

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

// topCut is that cut: leads holds per partition every group's value of
// the first order column, and no group whose value comes after limit is
// among the first keep.
type topCut struct {
	leads []*vector.Vector
	limit int64
	desc  bool
}

// newTopCut returns the cut of parts, or nil when the first order column
// is not an aggregate of integers without nulls, or the groups are too
// few for a cut.
func newTopCut(keys int, aggs []boundAgg, parts []*groupPartition, top *groupTop) (*topCut, error) {
	o := top.order[0]
	if o.col < keys || top.keep == 0 {
		return nil, nil
	}
	agg := o.col - keys
	if t := aggs[agg].out; t != schema.TypeInt64 && t != schema.TypeTimestamp {
		return nil, nil
	}
	c := &topCut{leads: make([]*vector.Vector, len(parts)), desc: o.dir.desc}
	best := make([][]int64, len(parts))
	errs := make([]error, len(parts))
	forEach(len(parts), len(parts) > 1, func(p int) {
		v, err := aggValues(&aggs[agg], agg, parts[p])
		if err != nil || v.Valid != nil {
			errs[p] = err
			return
		}
		c.leads[p] = v
		best[p] = c.bestValues(v.Ints, top.keep)
	})
	if err := firstError(errs); err != nil {
		return nil, err
	}
	total := 0
	for p := range parts {
		if c.leads[p] == nil {
			return nil, nil
		}
		total += len(best[p])
	}
	if total < top.keep {
		return nil, nil
	}
	c.limit = c.keepthBest(best, top.keep)
	return c, nil
}

// isBefore reports whether x comes before y in the cut's order.
func (c *topCut) isBefore(x, y int64) bool {
	if c.desc {
		return x > y
	}
	return x < y
}

// keptRows returns, ascending, the rows of lead whose values are no worse
// than the limit, or nil when that is all of them.
func (c *topCut) keptRows(lead *vector.Vector) []int {
	kept := 0
	for _, x := range lead.Ints {
		if !c.isBefore(c.limit, x) {
			kept++
		}
	}
	if kept == len(lead.Ints) {
		return nil
	}
	rows := make([]int, 0, kept)
	for i, x := range lead.Ints {
		if !c.isBefore(c.limit, x) {
			rows = append(rows, i)
		}
	}
	return rows
}

// bestValues returns the first k of xs in the cut's order, best first. A
// heap holds the k best so far, worst at its root, which most values do
// not get past.
func (c *topCut) bestValues(xs []int64, k int) []int64 {
	h := make([]int64, 0, min(k, len(xs)))
	for _, x := range xs {
		switch {
		case len(h) < k:
			h = append(h, x)
			for i := len(h) - 1; i > 0 && c.isBefore(h[(i-1)/2], h[i]); i = (i - 1) / 2 {
				h[i], h[(i-1)/2] = h[(i-1)/2], h[i]
			}
		case c.isBefore(x, h[0]):
			h[0] = x
			c.siftDown(h)
		}
	}
	slices.SortFunc(h, func(x, y int64) int {
		switch {
		case c.isBefore(x, y):
			return -1
		case c.isBefore(y, x):
			return 1
		}
		return 0
	})
	return h
}

// siftDown restores heap h, whose root may come before its children.
func (c *topCut) siftDown(h []int64) {
	for i := 0; ; {
		worst := i
		for _, j := range [2]int{2*i + 1, 2*i + 2} {
			if j < len(h) && c.isBefore(h[worst], h[j]) {
				worst = j
			}
		}
		if worst == i {
			return
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

// keepthBest returns the keep-th value of lists, each ordered best first
// and together holding at least keep values, merging them in that order.
func (c *topCut) keepthBest(lists [][]int64, keep int) int64 {
	heads := make([]int, len(lists))
	var x int64
	for range keep {
		next := -1
		for p, l := range lists {
			if heads[p] < len(l) && (next < 0 || c.isBefore(l[heads[p]], lists[next][heads[next]])) {
				next = p
			}
		}
		x = lists[next][heads[next]]
		heads[next]++
	}
	return x
}
