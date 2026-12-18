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
	for _, l := range local {
		dict = append(dict, l...)
	}
	slices.Sort(dict)
	dict = slices.Compact(dict)
	each(parts, func(p int) {
		lo, hi := partRange(p, parts, v.N)
		remap(v, lo, hi, codes, local[p], dict)
	})
	for _, n := range counts {
		nonNull += n
	}
	return dict, codes, nonNull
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

// remap turns rows [lo, hi)'s local codes into codes into dict.
func remap(v *vector.Vector, lo, hi int, codes []int64, local, dict []string) {
	global := make([]int64, len(local)+1)
	for i, s := range local {
		at, _ := slices.BinarySearch(dict, s)
		global[i+1] = int64(at)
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
