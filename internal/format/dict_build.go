package format

import (
	"slices"
	"sync"

	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// dictPartRows is the fewest rows a range gets when a dictionary is built
// in parallel; smaller ranges cost more to merge than they save.
const dictPartRows = 64 * 1024

// strDict is a string column's sorted dictionary and each row's code into
// it, 0 for a null row; lo and hi are its least and greatest values.
type strDict struct {
	dict   []string
	codes  []int64
	lo, hi string
}

// dictionary builds v's dictionary unless v has more than limit distinct
// non-null strings, in which case ok is false and only lo and hi are set.
// v must hold a non-null value. With workers > 1, ranges of rows are coded
// against dictionaries of their own concurrently, and the codes are then
// mapped into the merged dictionary.
func dictionary(v *vector.Vector, workers, limit int) (d strDict, ok bool) {
	parts := max(1, min(workers, v.N/dictPartRows))
	d.codes = make([]int64, v.N)
	local := make([]localDict, parts)
	each(parts, func(p int) {
		lo, hi := partRange(p, parts, v.N)
		local[p] = localCodes(v, lo, hi, d.codes, limit)
	})
	d.lo, d.hi = bounds(local)
	index, ok := merge(local, limit)
	if !ok {
		return strDict{lo: d.lo, hi: d.hi}, false
	}
	d.dict = make([]string, 0, len(index))
	for s := range index {
		d.dict = append(d.dict, s)
	}
	slices.Sort(d.dict)
	for i, s := range d.dict {
		index[s] = int64(i)
	}
	each(parts, func(p int) {
		lo, hi := partRange(p, parts, v.N)
		remap(lo, hi, d.codes, local[p].seen, index)
	})
	return d, true
}

// localDict is the dictionary of one range of rows, in first-seen order.
// isOver reports that the range alone has more than the limit of distinct
// values; seen then stops at the limit, but lo and hi cover every row.
type localDict struct {
	seen      []string
	lo, hi    string
	isOver    bool
	hasBounds bool
}

// localCodes gives rows [lo, hi) codes into a dictionary of their own, in
// first-seen order and shifted by one, so 0 marks a null row. Past limit
// distinct values the column cannot get a dictionary, so it stops coding
// and only finds the range's bounds.
func localCodes(v *vector.Vector, lo, hi int, codes []int64, limit int) localDict {
	ids := make(map[string]int64, min(limit, 1024))
	var d localDict
	for i := lo; i < hi; i++ {
		if v.IsNull(i) {
			continue
		}
		s := v.Strs[i]
		id, ok := ids[s]
		if !ok {
			if len(d.seen) == limit {
				d.isOver = true
				d.widen(v, i, hi)
				return d
			}
			d.widen(v, i, i+1)
			d.seen = append(d.seen, s)
			id = int64(len(d.seen))
			ids[s] = id
		}
		codes[i] = id
	}
	return d
}

// widen extends d's bounds over the non-null values of rows [lo, hi).
func (d *localDict) widen(v *vector.Vector, lo, hi int) {
	for i := lo; i < hi; i++ {
		if v.IsNull(i) {
			continue
		}
		s := v.Strs[i]
		if !d.hasBounds {
			d.lo, d.hi, d.hasBounds = s, s, true
			continue
		}
		d.lo, d.hi = min(d.lo, s), max(d.hi, s)
	}
}

// bounds returns the least and greatest value over ranges that are not
// all null.
func bounds(local []localDict) (lo, hi string) {
	isSet := false
	for _, l := range local {
		switch {
		case !l.hasBounds:
		case !isSet:
			lo, hi, isSet = l.lo, l.hi, true
		default:
			lo, hi = min(lo, l.lo), max(hi, l.hi)
		}
	}
	return lo, hi
}

// merge collects the distinct strings of the local dictionaries, which
// repeat common values once per range, so only distinct ones are sorted
// later. It stops, reporting false, once there are more than limit.
func merge(local []localDict, limit int) (map[string]int64, bool) {
	index := make(map[string]int64, min(limit, len(local[0].seen)))
	for _, l := range local {
		if l.isOver {
			return nil, false
		}
		for _, s := range l.seen {
			index[s] = 0
			if len(index) > limit {
				return nil, false
			}
		}
	}
	return index, true
}

// remap turns rows [lo, hi)'s local codes into codes into the merged
// dictionary, which index maps each string to.
func remap(lo, hi int, codes []int64, local []string, index map[string]int64) {
	global := make([]int64, len(local)+1)
	for i, s := range local {
		global[i+1] = index[s]
	}
	for i := lo; i < hi; i++ {
		codes[i] = global[codes[i]]
	}
}

func partRange(p, parts, n int) (lo, hi int) {
	return p * n / parts, (p + 1) * n / parts
}

// each runs f(0) to f(n-1), concurrently when n > 1.
func each(n int, f func(int)) {
	if n == 1 {
		f(0)
		return
	}
	var wg sync.WaitGroup
	for p := range n {
		wg.Go(func() { f(p) })
	}
	wg.Wait()
}
