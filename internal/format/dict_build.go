package format

import (
	"slices"
	"sync"

	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// dictPartRows is the fewest rows a range gets when a dictionary is built
// in parallel; smaller ranges cost more to merge than they save.
const dictPartRows = 64 * 1024

// dictionary returns v's distinct non-null strings, sorted, and each row's
// code: its value's index in the dictionary, or 0 for a null row. With
// workers > 1, ranges of rows are coded against dictionaries of their own
// concurrently, and the codes are then mapped into the merged dictionary.
func dictionary(v *vector.Vector, workers int) (dict []string, codes []int64, nonNull int) {
	parts := max(1, min(workers, v.N/dictPartRows))
	codes = make([]int64, v.N)
	local := make([][]string, parts)
	counts := make([]int, parts)
	each(parts, func(p int) {
		lo, hi := partRange(p, parts, v.N)
		local[p], counts[p] = localCodes(v, lo, hi, codes)
	})
	dict, index := merge(local)
	each(parts, func(p int) {
		lo, hi := partRange(p, parts, v.N)
		remap(lo, hi, codes, local[p], index)
	})
	for _, n := range counts {
		nonNull += n
	}
	return dict, codes, nonNull
}

// merge returns the sorted union of the local dictionaries and each
// string's index in it. Only distinct strings are sorted: the local
// dictionaries repeat common values once per range.
func merge(local [][]string) ([]string, map[string]int64) {
	index := make(map[string]int64, len(local[0]))
	for _, l := range local {
		for _, s := range l {
			index[s] = 0
		}
	}
	dict := make([]string, 0, len(index))
	for s := range index {
		dict = append(dict, s)
	}
	slices.Sort(dict)
	for i, s := range dict {
		index[s] = int64(i)
	}
	return dict, index
}

// localCodes gives rows [lo, hi) codes into a dictionary of their own, in
// first-seen order and shifted by one, so 0 marks a null row. It returns
// that dictionary and the number of non-null rows.
func localCodes(v *vector.Vector, lo, hi int, codes []int64) ([]string, int) {
	ids := make(map[string]int64, 1024)
	var seen []string
	nonNull := 0
	for i := lo; i < hi; i++ {
		if v.IsNull(i) {
			continue
		}
		nonNull++
		s := v.Strs[i]
		id, ok := ids[s]
		if !ok {
			seen = append(seen, s)
			id = int64(len(seen))
			ids[s] = id
		}
		codes[i] = id
	}
	return seen, nonNull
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
