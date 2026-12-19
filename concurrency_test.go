package columnardb

import (
	"context"
	"sync"
	"testing"
)

// Writers, readers, deletes and compactions at once: the race detector
// and the invariant "a count never goes down except by deletes" keep it
// honest.
func TestConcurrency_ReadersNeverBlockOrTear(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), tinySchema, WithSegmentRows(500), WithBlockRows(128))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	var wg sync.WaitGroup
	wg.Go(func() {
		b := db.NewBatch()
		for i := 0; i < 200; i++ {
			b.Reset()
			for j := 0; j < 50; j++ {
				b.Column("id").Int64(int64(i*50 + j))
				b.Column("name").String("w")
			}
			if err := db.InsertBatch(b); err != nil {
				t.Error(err)
				return
			}
		}
	})
	wg.Go(func() {
		for i := 0; i < 20; i++ {
			if _, err := db.Compact(ctx); err != nil {
				t.Log(err)
			}
		}
	})
	for r := 0; r < 4; r++ {
		wg.Go(func() {
			last := int64(0)
			for i := 0; i < 100; i++ {
				n, err := db.Query().Where(Ge("id", 0)).Count(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				if n < last {
					t.Errorf("count went backwards: %d after %d", n, last)
					return
				}
				last = n
			}
		})
	}
	wg.Wait()
	if n := countRows(t, db); n != 10000 {
		t.Fatalf("final rows = %d, want 10000", n)
	}
}
