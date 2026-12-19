package exec

import (
	"fmt"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

func TestPackedLimits_StayWithinBudget(t *testing.T) {
	t.Parallel()
	dictMixes := [][]int{nil, {128, 128}, {1, 1 << 16, 1 << 16, 1 << 16, 1 << 16}, {1 << 20}}
	for _, workers := range []int{1, 10, 64, 192, 1000, 1 << 25} {
		for _, perGroup := range []int{0, 8, 64, 200} {
			for _, dicts := range dictMixes {
				t.Run(fmt.Sprintf("%d workers %d bytes dicts %v", workers, perGroup, dicts), func(t *testing.T) {
					t.Parallel()
					l := newPackedLimits(workers)
					if g, ok := l.globalBits(); ok {
						if cost := workers * (4 << g); cost > PackedBudget {
							t.Errorf("global array costs %d", cost)
						}
						if l.direct(g, perGroup) {
							if cost := workers * (perGroup<<g + (1<<g)/8); cost > PackedBudget {
								t.Errorf("direct state and bitmap cost %d", cost)
							}
						}
					}
					share := newSegmentShare(l.perWorker, 1<<30, workers)
					codes := 0
					for _, n := range dicts {
						if share.takeCodes(n) {
							codes += 4 * n
						}
					}
					if share.bytes < 0 {
						t.Fatalf("share went negative: %d", share.bytes)
					}
					if b, ok := share.bits(); ok {
						codes += 4 << b
					}
					if cost := workers * codes; cost > PackedBudget {
						t.Errorf("segment and dictionary arrays cost %d", cost)
					}
				})
			}
		}
	}
}

// Eight counts at 20 bits fill the budget with state alone; the bitmap
// of present keys must count too.
func TestPackedLimits_DirectCountsTheBitmap(t *testing.T) {
	t.Parallel()
	if newPackedLimits(1).direct(20, 64) {
		t.Fatal("64 MiB of state plus a bitmap fits a 64 MiB budget")
	}
}

// memSource holds rows as one in-memory segment.
func memSource(t *testing.T, s *schema.Schema, blockRows int, rows []map[string]any) Source {
	t.Helper()
	part, err := memPart(s, blockRows, rows)
	if err != nil {
		t.Fatal(err)
	}
	return Source{Schema: s, Parts: []format.Part{part}}
}

func memPart(s *schema.Schema, blockRows int, rows []map[string]any) (format.Part, error) {
	specs := make([]format.ColumnSpec, len(s.Columns))
	vecs := make([]*vector.Vector, len(s.Columns))
	for i, c := range s.Columns {
		specs[i] = format.ColumnSpec{Name: c.Name, Type: c.Type}
		vecs[i] = vector.New(c.Type, len(rows))
		for _, r := range rows {
			if err := vecs[i].AppendAny(r[c.Name]); err != nil {
				return format.Part{}, err
			}
		}
	}
	seg, err := format.InMemory(specs, vecs, blockRows)
	return format.Part{Seg: seg}, err
}

func TestPlanGroupBy_ChargesOnlyWorkersThatRun(t *testing.T) {
	t.Parallel()
	const rows = 1 << 16
	recs := make([]map[string]any, rows)
	for i := range recs {
		recs[i] = map[string]any{"id": int64(i), "dense": int64(3 * i)}
	}
	src := memSource(t, groupTestSchema, rows, recs)
	root, err := bindFilter(src.Schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	sc, err := newScan(src, root, 128)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := src.Schema.Lookup("dense")
	p := planGroupBy(sc, []groupKey{{Column: key}}, 8)
	if p.workers != 1 || !p.direct {
		t.Fatalf("one block planned for %d workers, direct %v", p.workers, p.direct)
	}
}

// Two 128-entry dictionaries need 1 KiB of code arrays, so a 16-bit
// dense array fits a 192-worker share of about 341 KiB.
func TestGroupWorker_SegmentLayoutUsesTheWholeShare(t *testing.T) {
	t.Parallel()
	const workers, blockRows = 192, 64
	recs := make([]map[string]any, workers*blockRows)
	for i := range recs {
		recs[i] = map[string]any{"id": int64(i), "name": fmt.Sprintf("n%03d", i%128), "city": fmt.Sprintf("c%03d", i/3%128)}
	}
	src := memSource(t, groupTestSchema, blockRows, recs)
	root, err := bindFilter(src.Schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	sc, err := newScan(src, root, workers)
	if err != nil {
		t.Fatal(err)
	}
	name, _ := src.Schema.Lookup("name")
	city, _ := src.Schema.Lookup("city")
	keys := []groupKey{{Column: name}, {Column: city}}
	plan := planGroupBy(sc, keys, 8)
	w := newGroupWorker(keys, newGroupStates(nil), &plan)
	defer w.release()
	if err := w.enterSegment(sc.tasks[0].part.Seg); err != nil {
		t.Fatal(err)
	}
	if plan.workers != workers || w.packer == nil || w.packer.totalBits != 16 {
		t.Fatalf("%d workers, packer %v, want a 16-bit layout for %d workers", plan.workers, w.packer, workers)
	}
}
