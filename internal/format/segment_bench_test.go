package format

import (
	"math/rand/v2"
	"testing"
)

// BenchmarkFirstRead opens a segment and reads every chunk once: the work a
// process does the first time a query touches each block.
func BenchmarkFirstRead(b *testing.B) {
	const rows = 1 << 20
	vecs := generate(rand.New(rand.NewPCG(5, 5)), genConfig{rows: rows, nullRate: 0.05, intRange: 50000, distinct: 1000})
	raw, _, err := Marshal(allTypes, vecs, WriteOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		seg, err := FromBytes(raw, OpenOptions{})
		if err != nil {
			b.Fatal(err)
		}
		for c := range seg.Footer.Columns {
			for blk := range seg.Footer.NumBlocks() {
				if _, err := seg.Chunk(c, blk); err != nil {
					b.Fatal(err)
				}
			}
		}
	}
}
