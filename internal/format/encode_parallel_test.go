package format

import (
	"bytes"
	"math/rand/v2"
	"testing"
)

// Encoding columns concurrently must not change a single byte of the file:
// a region the relocation misses would point into another column.
func TestWrite_ParallelMatchesSequential(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cfg  genConfig
	}{
		{name: "empty", cfg: genConfig{rows: 0, intRange: 10, distinct: 3}},
		{name: "partial block with nulls", cfg: genConfig{rows: 1000, nullRate: 0.2, intRange: 100, distinct: 5}},
		{name: "all null", cfg: genConfig{rows: 300, nullRate: 1, intRange: 100, distinct: 5}},
		{name: "constant", cfg: genConfig{rows: 5000, intRange: 10, distinct: 1, constant: true}},
		{name: "dictionary strings", cfg: genConfig{rows: 20000, nullRate: 0.05, intRange: 1 << 20, distinct: 50}},
		{name: "plain strings", cfg: genConfig{rows: 20000, nullRate: 0.05, intRange: 1 << 40, distinct: 1 << 30}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			vecs := generate(rand.New(rand.NewPCG(1, 2)), tt.cfg)
			opts := WriteOptions{BlockRows: 1024}
			var seq, par bytes.Buffer
			if _, _, err := write(&seq, allTypes, vecs, opts, false); err != nil {
				t.Fatal(err)
			}
			if _, _, err := write(&par, allTypes, vecs, opts, true); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(seq.Bytes(), par.Bytes()) {
				t.Fatalf("parallel encoding wrote %d bytes that differ from the sequential %d", par.Len(), seq.Len())
			}
		})
	}
}
