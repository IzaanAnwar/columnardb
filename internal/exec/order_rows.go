package exec

import "slices"

// orderRows returns the first k rows of cols' vectors, of n rows, in the
// order of rowComparator(cols). A sort of every row goes by radix where
// the columns allow it.
func orderRows(cols []columnOrder, n, k, parallelism int) []int {
	if 4*k >= n && n >= radixMinRows {
		if perm := radixRows(cols, n, parallelism); perm != nil {
			return perm[:k]
		}
	}
	return firstRows(n, k, rowComparator(cols), parallelism)
}

// firstRows returns the first k of the rows 0..n-1 in the order of
// compare, which must be a total order. A small k is selected with a heap
// in O(n log k) instead of sorting every row: ORDER BY ... LIMIT over many
// groups is the common case. A sort of every row runs on up to
// parallelism goroutines, which compare may then be called from.
func firstRows(n, k int, compare func(a, b int) int, parallelism int) []int {
	if 4*k >= n {
		return sortRows(n, compare, parallelism)[:k]
	}
	// heap is a max-heap: its root is the worst row kept so far.
	heap := make([]int, 0, k)
	for i := range n {
		switch {
		case len(heap) < k:
			heap = append(heap, i)
			siftUp(heap, len(heap)-1, compare)
		case k > 0 && compare(i, heap[0]) < 0:
			heap[0] = i
			siftDown(heap, compare)
		}
	}
	slices.SortFunc(heap, compare)
	return heap
}

func siftUp(h []int, i int, compare func(a, b int) int) {
	for i > 0 {
		parent := (i - 1) / 2
		if compare(h[i], h[parent]) <= 0 {
			return
		}
		h[i], h[parent] = h[parent], h[i]
		i = parent
	}
}

func siftDown(h []int, compare func(a, b int) int) {
	for i := 0; ; {
		worst := i
		for _, c := range [2]int{2*i + 1, 2*i + 2} {
			if c < len(h) && compare(h[c], h[worst]) > 0 {
				worst = c
			}
		}
		if worst == i {
			return
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

// minSortPart is the fewest rows a goroutine of a parallel sort takes:
// fewer cost more to start and merge than they save.
const minSortPart = 8192

// sortRows returns the rows 0..n-1 in the order of compare. It sorts
// parts of them on up to parallelism goroutines and merges the sorted
// parts pairwise, each round's merges in parallel.
func sortRows(n int, compare func(a, b int) int, parallelism int) []int {
	perm := make([]int, n)
	for i := range perm {
		perm[i] = i
	}
	parts := max(1, min(parallelism, n/minSortPart))
	if parts == 1 {
		slices.SortFunc(perm, compare)
		return perm
	}
	bound := func(p int) int { return n * min(p, parts) / parts }
	forEach(parts, true, func(p int) { slices.SortFunc(perm[bound(p):bound(p+1)], compare) })
	buf := make([]int, n)
	for run := 1; run < parts; run *= 2 {
		pairs := (parts + 2*run - 1) / (2 * run)
		forEach(pairs, true, func(i int) {
			lo, mid, hi := bound(2*i*run), bound((2*i+1)*run), bound((2*i+2)*run)
			mergeRuns(buf[lo:hi], perm[lo:mid], perm[mid:hi], compare)
		})
		perm, buf = buf, perm
	}
	return perm
}

// mergeRuns merges the sorted runs a and b into dst.
func mergeRuns(dst, a, b []int, compare func(a, b int) int) {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if compare(b[j], a[i]) < 0 {
			dst[i+j] = b[j]
			j++
		} else {
			dst[i+j] = a[i]
			i++
		}
	}
	n := copy(dst[i+j:], a[i:])
	copy(dst[i+j+n:], b[j:])
}
