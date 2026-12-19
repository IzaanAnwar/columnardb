package format

import (
	"bytes"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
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
			if _, _, err := write(&seq, allTypes, vecs, opts, 1); err != nil {
				t.Fatal(err)
			}
			if _, _, err := write(&par, allTypes, vecs, opts, 3); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(seq.Bytes(), par.Bytes()) {
				t.Fatalf("parallel encoding wrote %d bytes that differ from the sequential %d", par.Len(), seq.Len())
			}
		})
	}
}

// With one worker, columns stream through the writer as they always did
// instead of being buffered whole. Not parallel: it sets GOMAXPROCS.
func TestWrite_OneWorkerStreams(t *testing.T) {
	const cols, rows = 32, 64 * 1024
	specs := make([]ColumnSpec, cols)
	vecs := make([]*vector.Vector, cols)
	rng := rand.New(rand.NewPCG(5, 6))
	for c := range specs {
		specs[c] = ColumnSpec{Name: fmt.Sprintf("f%d", c), Type: schema.TypeFloat64}
		vecs[c] = vector.New(schema.TypeFloat64, rows)
		for range rows {
			vecs[c].AppendFloat(rng.Float64())
		}
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, size, err := Write(io.Discard, specs, vecs, WriteOptions{})
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > uint64(size)/4 {
		t.Fatalf("writing a %d-byte segment allocated %d bytes", size, allocated)
	}
}
