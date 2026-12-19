package exec

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// runChunk returns one full block stored as runs of about runLen rows, of
// values spanning span.
func runChunk(tb testing.TB, runLen int, span uint64) format.ChunkView {
	tb.Helper()
	rng := rand.New(rand.NewPCG(3, uint64(runLen)))
	v := vector.New(schema.TypeInt64, format.DefaultBlockRows)
	for v.N < format.DefaultBlockRows {
		x := int64(rng.Uint64N(span))
		for range min(1+rng.IntN(2*runLen-1), format.DefaultBlockRows-v.N) {
			v.AppendInt(x)
		}
	}
	seg, err := format.InMemory([]format.ColumnSpec{{Name: "c", Type: schema.TypeInt64}}, []*vector.Vector{v}, format.DefaultBlockRows)
	if err != nil {
		tb.Fatal(err)
	}
	cv, err := seg.Chunk(0, 0)
	if err != nil {
		tb.Fatal(err)
	}
	if cv.Enc != format.EncRLE {
		tb.Fatalf("runs of %d rows were stored as encoding %d", runLen, cv.Enc)
	}
	return cv
}

// BenchmarkRuns times each run kernel (path=runs) against expanding the
// runs and running the plain kernel (path=expand), the path a reader
// without a run kernel takes, and against the plain kernel on the same
// values stored as FOR offsets (path=for). Compare with benchstat -col /path.
func BenchmarkRuns(b *testing.B) {
	const rows = format.DefaultBlockRows
	half := bitset.New(rows)
	for i := 0; i < rows; i += 2 {
		half.Set(i)
	}
	sparse := make([]int32, 0, rows/7)
	for i := 0; i < rows; i += 7 {
		sparse = append(sparse, int32(i))
	}
	all := ascendingRows()
	dst := make([]uint64, rows)
	for _, width := range []struct {
		name string
		span uint64
	}{{"2", 1 << 12}, {"8", 1 << 40}} {
		for _, runLen := range []int{4, 8, 16, 256} {
			cv := runChunk(b, runLen, width.span)
			forCV, release := format.Expanded(cv)
			out := bitset.New(rows)
			lo, span := width.span/4, width.span/2
			ops := []struct {
				name string
				run  func(cv format.ChunkView)
			}{
				{"range", func(cv format.ChunkView) { rangeOffsets(cv, lo, span, rows, out) }},
				{"sum", func(cv format.ChunkView) { sumOffsets(cv, rows, nil) }},
				{"sum-half", func(cv format.ChunkView) { sumOffsets(cv, rows, half) }},
				{"minmax-half", func(cv format.ChunkView) { minMaxOffsets(cv, rows, half) }},
				{"gather-all", func(cv format.ChunkView) { gatherOffsets(cv, all, dst) }},
				{"gather-sparse", func(cv format.ChunkView) { gatherOffsets(cv, sparse, dst) }},
			}
			if width.span < 1<<16 {
				codes := bitset.New(int(width.span))
				for i := 0; i < int(width.span); i += 3 {
					codes.Set(i)
				}
				ops = append(ops, struct {
					name string
					run  func(cv format.ChunkView)
				}{"in-set", func(cv format.ChunkView) { inCodes(cv, 0, codes, rows, out) }})
			}
			for _, op := range ops {
				prefix := fmt.Sprintf("op=%s/width=%s/run=%d", op.name, width.name, runLen)
				b.Run(prefix+"/path=runs", func(b *testing.B) {
					for b.Loop() {
						op.run(cv)
					}
				})
				b.Run(prefix+"/path=expand", func(b *testing.B) {
					for b.Loop() {
						ex, release := format.Expanded(cv)
						op.run(ex)
						release()
					}
				})
				b.Run(prefix+"/path=for", func(b *testing.B) {
					for b.Loop() {
						op.run(forCV)
					}
				})
			}
			release()
		}
	}
}
