package columnardb

import (
	"fmt"
	"testing"
)

func TestPackedLimits_StayWithinBudget(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{1, 10, 64, 128, 1000} {
		for _, perGroup := range []int{0, 8, 64, 200} {
			for _, dictKeys := range []int{0, 1, 5} {
				t.Run(fmt.Sprintf("%d workers %d bytes %d dicts", workers, perGroup, dictKeys), func(t *testing.T) {
					t.Parallel()
					l := newPackedLimits(workers)
					g := l.globalBits()
					if cost := workers * (4 << g); cost > packedBudget {
						t.Errorf("global array costs %d", cost)
					}
					if b := g; l.direct(b, perGroup) {
						if cost := workers * (perGroup<<b + (1<<b)/8); cost > packedBudget {
							t.Errorf("direct state and bitmap cost %d", cost)
						}
					}
					s := l.segmentBits()
					if cost := workers * (4<<s + 4*dictKeys*l.maxCodes(dictKeys)); cost > packedBudget {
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
	sc, err := newScan(snap, root, 128)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := snap.schema.Lookup("dense")
	p := planGroupBy(sc, []Column{key}, 8)
	if p.workers != 1 || !p.direct {
		t.Fatalf("one block planned for %d workers, direct %v", p.workers, p.direct)
	}
}
