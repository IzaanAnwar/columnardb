package exec

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// fullIntDictChunk returns one full block of values drawn from k values
// spanning span, stored as a block dictionary.
func fullIntDictChunk(b *testing.B, k int, span uint64) format.ChunkView {
	b.Helper()
	rng := rand.New(rand.NewPCG(7, uint64(k)))
	pool := make([]int64, k)
	for i := range pool {
		pool[i] = int64(rng.Uint64N(span))
	}
	v := vector.New(schema.TypeInt64, format.DefaultBlockRows)
	for range format.DefaultBlockRows {
		v.AppendInt(pool[rng.IntN(k)])
	}
	seg, err := format.InMemory([]format.ColumnSpec{{Name: "c", Type: schema.TypeInt64}}, []*vector.Vector{v}, format.DefaultBlockRows)
	if err != nil {
		b.Fatal(err)
	}
	cv, err := seg.Chunk(0, 0)
	if err != nil {
		b.Fatal(err)
	}
	if cv.Enc != format.EncIntDict {
		b.Fatalf("%d values spanning %d were stored as encoding %d", k, span, cv.Enc)
	}
	return cv
}

// BenchmarkIntDict times each reader on a block dictionary (path=dict)
// against the same reader on the same values stored as FOR offsets
// (path=for). Compare with benchstat -col /path.
func BenchmarkIntDict(b *testing.B) {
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
	out := bitset.New(rows)
	for _, shape := range []struct {
		name string
		k    int
		span uint64
	}{{"w2-200", 200, 1 << 12}, {"w4-3000", 3000, 1 << 30}, {"w8-20000", 20000, 1 << 62}} {
		dict := fullIntDictChunk(b, shape.k, shape.span)
		plain, release := format.Expanded(dict)
		read := format.IntReader(plain)
		lo := min(read(1), read(2))
		hi := lo + int64((dict.Max-dict.Min)/10)
		set := []int64{read(3), read(5), read(8), read(13), read(21)}
		slices.Sort(set)
		set = slices.Compact(set)
		for _, path := range []struct {
			name string
			cv   format.ChunkView
		}{{"dict", dict}, {"for", plain}} {
			cv := path.cv
			name := func(op string) string { return fmt.Sprintf("%s/shape=%s/path=%s", op, shape.name, path.name) }
			b.Run(name("range"), func(b *testing.B) {
				for b.Loop() {
					matchIntRange(cv, lo, hi, rows, out)
				}
			})
			b.Run(name("in-set"), func(b *testing.B) {
				for b.Loop() {
					matchIntSet(set, cv, rows, out)
				}
			})
			b.Run(name("sum"), func(b *testing.B) {
				for b.Loop() {
					sumOffsets(cv, rows, nil)
				}
			})
			b.Run(name("sum-half"), func(b *testing.B) {
				for b.Loop() {
					sumOffsets(cv, rows, half)
				}
			})
			b.Run(name("minmax-half"), func(b *testing.B) {
				for b.Loop() {
					minMaxOffsets(cv, rows, half)
				}
			})
			b.Run(name("gather-all"), func(b *testing.B) {
				for b.Loop() {
					gatherOffsets(cv, all, dst)
				}
			})
			b.Run(name("gather-7th"), func(b *testing.B) {
				for b.Loop() {
					gatherOffsets(cv, sparse, dst)
				}
			})
		}
		release()
	}
}
