package columnardb

import (
	"context"
	"math/rand/v2"
	"testing"
)

func TestDelete_MatchesOracleAndSurvivesCompaction(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(21, 4))
	db, o := loadOracleDB(t, rng, 4000)
	ctx := context.Background()
	for round := 0; round < 4; round++ {
		e := randomExpr(rng, 2)
		want := o.filter(e)
		n, err := db.Delete(ctx, e)
		if err != nil {
			t.Fatal(err)
		}
		if int(n) != len(want) {
			t.Fatalf("round %d: deleted %d, want %d", round, n, len(want))
		}
		gone := map[any]bool{}
		for _, r := range want {
			gone[r["id"]] = true
		}
		kept := o.rows[:0]
		for _, r := range o.rows {
			if !gone[r["id"]] {
				kept = append(kept, r)
			}
		}
		o.rows = kept
		for i := 0; i < 40; i++ {
			q := randomExpr(rng, 2)
			if got := countRows(t, db, q); int(got) != len(o.filter(q)) {
				t.Fatalf("round %d after delete: count %d, want %d", round, got, len(o.filter(q)))
			}
		}
		if _, err := db.Compact(ctx); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 40; i++ {
			q := randomExpr(rng, 2)
			if got := countRows(t, db, q); int(got) != len(o.filter(q)) {
				t.Fatalf("round %d after compact: count %d, want %d", round, got, len(o.filter(q)))
			}
		}
	}
	res, err := db.Query().Select("id").Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < res.Len(); i++ {
		if res.Value(i, 0) != o.rows[i]["id"] {
			t.Fatalf("row %d: insertion order lost after compaction", i)
		}
	}
}

func TestCompact_MergesSmallSegments(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), tinySchema, WithSegmentRows(1000))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := 0; i < 30; i++ {
		if err := db.InsertRow(int64(i), "x"); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	stats, err := db.Compact(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if stats.SegmentsBefore != 30 || stats.SegmentsAfter != 1 {
		t.Fatalf("compaction %d -> %d segments, want 30 -> 1", stats.SegmentsBefore, stats.SegmentsAfter)
	}
	if n := countRows(t, db); n != 30 {
		t.Fatalf("rows = %d, want 30", n)
	}
	stats, err = db.Compact(context.Background())
	if err != nil || stats.SegmentsAfter != 1 {
		t.Fatalf("second compaction: %+v %v", stats, err)
	}
}
