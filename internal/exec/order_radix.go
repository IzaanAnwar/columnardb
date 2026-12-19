package exec

import (
	"math"

	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// radixMinRows is the fewest rows radixRows sorts: below it a comparison
// sort costs less than one pass over the radix histograms.
const radixMinRows = 1024

// radixChunkRows is the fewest rows a goroutine takes in each step of a
// parallel radix sort: fewer cost more to hand out than they save.
const radixChunkRows = 2048

// radixEntry is a row on its way through the radix passes, with the
// order word of the column being sorted by.
type radixEntry struct {
	word uint64
	row  uint32
}

// radixRows returns the rows 0..n-1 of cols in the order of
// rowComparator(cols), or nil when a column has no order word: strings.
//
// Each column maps to unsigned words that order as the column does in
// its direction, plus a word for where its nulls go, and a least
// significant digit radix sort orders the rows by those words, last
// column first, one byte a pass. Each pass is stable, so ties keep row
// order, as rowComparator's tie-break by row number does. Bytes that
// every row shares are skipped, so a column of small values costs a pass
// or two. Each step of a pass runs over chunks of the rows on up to
// parallelism goroutines.
func radixRows(cols []columnOrder, n, parallelism int) []int {
	for _, c := range cols {
		if c.vec.Type == schema.TypeString {
			return nil
		}
	}
	s := newRadixSort(n, parallelism)
	for c := len(cols) - 1; c >= 0; c-- {
		col := cols[c]
		s.sortBy(func(es []radixEntry) { orderWords(col, es) })
		if col.vec.Valid != nil {
			s.sortBy(func(es []radixEntry) { nullWords(col, es) })
		}
	}
	perm := make([]int, n)
	s.forChunks(func(k int, es []radixEntry) {
		lo, _ := s.bounds(k)
		for i, e := range es {
			perm[lo+i] = int(e.row)
		}
	})
	return perm
}

// radixSort is the state of a sort: the entries in their current order,
// the array the next pass scatters them into, and per chunk of the
// entries its counts of the byte being sorted by and the bits its words
// set and share.
type radixSort struct {
	src, dst []radixEntry
	chunks   int
	workers  int
	counts   [][256]int
	or, and  []uint64
}

func newRadixSort(n, parallelism int) *radixSort {
	chunks := max(1, min(4*parallelism, n/radixChunkRows))
	s := &radixSort{
		src: make([]radixEntry, n), dst: make([]radixEntry, n),
		chunks: chunks, workers: min(parallelism, chunks),
		counts: make([][256]int, chunks),
		or:     make([]uint64, chunks), and: make([]uint64, chunks),
	}
	s.forChunks(func(k int, es []radixEntry) {
		lo, _ := s.bounds(k)
		for i := range es {
			es[i].row = uint32(lo + i)
		}
	})
	return s
}

// bounds returns the positions of chunk k.
func (s *radixSort) bounds(k int) (lo, hi int) {
	n := len(s.src)
	return n * k / s.chunks, n * (k + 1) / s.chunks
}

// forChunks calls fn with each chunk of the entries in their current
// order.
func (s *radixSort) forChunks(fn func(k int, es []radixEntry)) {
	forItems(s.chunks, s.workers, func(k int) {
		lo, hi := s.bounds(k)
		fn(k, s.src[lo:hi])
	})
}

// sortBy sets every entry's word with words and stably sorts the entries
// by it, skipping the bytes that all words share.
func (s *radixSort) sortBy(words func(es []radixEntry)) {
	s.forChunks(func(k int, es []radixEntry) {
		words(es)
		or, and := uint64(0), ^uint64(0)
		for _, e := range es {
			or |= e.word
			and &= e.word
		}
		s.or[k], s.and[k] = or, and
	})
	or, and := uint64(0), ^uint64(0)
	for k := range s.chunks {
		or |= s.or[k]
		and &= s.and[k]
	}
	for shift := uint(0); shift < 64; shift += 8 {
		if byte(or>>shift) != byte(and>>shift) {
			s.pass(shift)
		}
	}
}

// pass stably sorts the entries by the byte at shift of their words:
// each chunk counts its bytes, the counts become each chunk's first
// position per byte, and each chunk moves its entries there.
func (s *radixSort) pass(shift uint) {
	s.forChunks(func(k int, es []radixEntry) {
		cnt := &s.counts[k]
		*cnt = [256]int{}
		for _, e := range es {
			cnt[byte(e.word>>shift)]++
		}
	})
	at := 0
	for b := range 256 {
		for k := range s.chunks {
			c := s.counts[k][b]
			s.counts[k][b] = at
			at += c
		}
	}
	s.forChunks(func(k int, es []radixEntry) {
		next, dst := &s.counts[k], s.dst
		for _, e := range es {
			b := byte(e.word >> shift)
			dst[next[b]] = e
			next[b]++
		}
	})
	s.src, s.dst = s.dst, s.src
}

// orderWords sets each entry's word to its row's value in col as an
// unsigned word that orders as compareFloats or cmp.Compare do in col's
// direction. Null rows get the word 0 whatever their slot holds, so they
// tie, as rowComparator ties them.
func orderWords(col columnOrder, es []radixEntry) {
	v := col.vec
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		for i := range es {
			es[i].word = uint64(v.Ints[es[i].row]) ^ 1<<63
		}
	case schema.TypeFloat64:
		for i := range es {
			es[i].word = floatOrderWord(v.Floats[es[i].row])
		}
	case schema.TypeBool:
		for i := range es {
			es[i].word = uint64(btoi(v.Bools.Get(int(es[i].row))))
		}
	}
	if valid := v.Valid; valid != nil {
		for i := range es {
			if !valid.Get(int(es[i].row)) {
				es[i].word = 0
			}
		}
	}
	if col.dir.desc {
		for i := range es {
			es[i].word = ^es[i].word
		}
	}
}

// floatOrderWord maps x to a word that orders as compareFloats does: the
// zeros are one value and every NaN is one value above +Inf.
func floatOrderWord(x float64) uint64 {
	switch {
	case math.IsNaN(x):
		return math.MaxUint64
	case x == 0:
		x = 0
	}
	b := math.Float64bits(x)
	if b>>63 != 0 {
		return ^b
	}
	return b | 1<<63
}

// nullWords sets each entry's word to 0 for the rows col puts first and 1
// for the others, as direction.compareNulls orders them.
func nullWords(col columnOrder, es []radixEntry) {
	valid, nullsFirst := col.vec.Valid, col.dir.nullsFirst
	for i := range es {
		isNull := !valid.Get(int(es[i].row))
		es[i].word = uint64(btoi(isNull != nullsFirst))
	}
}
