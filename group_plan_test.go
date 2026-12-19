package columnardb

import (
	"fmt"
	"testing"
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
						if cost := workers * (4 << g); cost > packedBudget {
							t.Errorf("global array costs %d", cost)
						}
						if l.direct(g, perGroup) {
							if cost := workers * (perGroup<<g + (1<<g)/8); cost > packedBudget {
								t.Errorf("direct state and bitmap cost %d", cost)
							}
						}
					}
					share := segmentShare(l.perWorker)
					codes := 0
					for _, n := range dicts {
						if share.takeCodes(n) {
							codes += 4 * n
						}
					}
					if share < 0 {
						t.Fatalf("share went negative: %d", share)
					}
					if b, ok := share.bits(); ok {
						codes += 4 << b
					}
					if cost := workers * codes; cost > packedBudget {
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

func TestPlanGroupBy_ChargesOnlyWorkersThatRun(t *testing.T) {
	t.Parallel()
	const rows = 1 << 16
	db := newGroupEdgeDB(t, WithBlockRows(rows), WithParallelism(128))
	recs := make([]map[string]any, rows)
	for i := range recs {
		recs[i] = map[string]any{"id": int64(i), "dense": int64(3 * i)}
	}
	insertRows(t, db, recs...)
	snap, err := db.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.release()
	root, err := bindFilter(snap.schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	sc, err := newScan(snap.source(), root, 128)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := snap.schema.Lookup("dense")
	p := planGroupBy(sc, []Column{key}, 8)
	if p.workers != 1 || !p.direct {
		t.Fatalf("one block planned for %d workers, direct %v", p.workers, p.direct)
	}
}

// Two 128-entry dictionaries need 1 KiB of code arrays, so a 16-bit
// dense array fits a 192-worker share of about 341 KiB.
func TestGroupWorker_SegmentLayoutUsesTheWholeShare(t *testing.T) {
	t.Parallel()
	const workers, blockRows = 192, 64
	db := newGroupEdgeDB(t, WithBlockRows(blockRows), WithSegmentRows(workers*blockRows), WithParallelism(workers))
	recs := make([]map[string]any, workers*blockRows)
	for i := range recs {
		recs[i] = map[string]any{"id": int64(i), "name": fmt.Sprintf("n%03d", i%128), "city": fmt.Sprintf("c%03d", i/3%128)}
	}
	insertRows(t, db, recs...)
	snap, err := db.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.release()
	root, err := bindFilter(snap.schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	sc, err := newScan(snap.source(), root, workers)
	if err != nil {
		t.Fatal(err)
	}
	name, _ := snap.schema.Lookup("name")
	city, _ := snap.schema.Lookup("city")
	keys := []Column{name, city}
	plan := planGroupBy(sc, keys, 8)
	w := newGroupWorker(keys, newGroupStates(nil), &plan)
	defer w.release()
	if err := w.enterSegment(sc.tasks[0].part.seg); err != nil {
		t.Fatal(err)
	}
	if plan.workers != workers || w.packer == nil || w.packer.totalBits != 16 {
		t.Fatalf("%d workers, packer %v, want a 16-bit layout for %d workers", plan.workers, w.packer, workers)
	}
}
