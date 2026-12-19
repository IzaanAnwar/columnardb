package format

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/vector"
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

// BenchmarkOpen opens a segment of 100 columns in 16 blocks, about the
// shape of a ClickBench segment: the footer checksum, decode and checks a
// process pays before its first query.
func BenchmarkOpen(b *testing.B) {
	const rows, copies = 16 * 1024, 20
	vecs := generate(rand.New(rand.NewPCG(5, 5)), genConfig{rows: rows, nullRate: 0.05, intRange: 50000, distinct: 1000})
	var cols []ColumnSpec
	var all []*vector.Vector
	for i := range copies {
		for c, spec := range allTypes {
			cols = append(cols, ColumnSpec{Name: fmt.Sprintf("%s%d", spec.Name, i), Type: spec.Type})
			all = append(all, vecs[c])
		}
	}
	raw, _, err := Marshal(cols, all, WriteOptions{BlockRows: 1024})
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		if _, err := FromBytes(raw, OpenOptions{}); err != nil {
			b.Fatal(err)
		}
	}
}
