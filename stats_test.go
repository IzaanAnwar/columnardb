package columnardb

import (
	"context"
	"sync"
	"testing"
	"time"
)

// Stats must describe one generation: segment row counts (from the
// manifest) and column sizes (from footers) have to agree even while
// compactions replace segments.
func TestStats_ConsistentDuringCompaction(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), tinySchema, WithSegmentRows(64), WithBlockRows(64))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := db.InsertRow(int64(i), "x"); err != nil {
				t.Error(err)
				return
			}
			if err := db.Flush(); err != nil {
				t.Error(err)
				return
			}
			if i%5 == 0 {
				if _, err := db.Compact(context.Background()); err != nil {
					t.Log(err)
				}
			}
		}
	})
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		st, err := db.Stats()
		if err != nil {
			t.Fatal(err)
		}
		var segRows int64
		for _, s := range st.Segments {
			segRows += s.Rows
		}
		if raw := st.Columns[0].RawBytes; raw != 8*segRows {
			close(stop)
			wg.Wait()
			t.Fatalf("segments say %d rows, id column footers say %d", segRows, raw/8)
		}
	}
	close(stop)
	wg.Wait()
}
