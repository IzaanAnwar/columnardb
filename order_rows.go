package columnardb

import "slices"

// firstRows returns the first k of the rows 0..n-1 in the order of
// compare, which must be a total order. A small k is selected with a heap
// in O(n log k) instead of sorting every row: ORDER BY ... LIMIT over many
// groups is the common case.
func firstRows(n, k int, compare func(a, b int) int) []int {
	if 4*k >= n {
		perm := make([]int, n)
		for i := range perm {
			perm[i] = i
		}
		slices.SortFunc(perm, compare)
		return perm[:k]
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
