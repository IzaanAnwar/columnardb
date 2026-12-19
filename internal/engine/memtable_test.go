package engine

import "testing"

// After a flush the buffer keeps its arrays for the next segment when they
// hold little more than one, and never two segments' worth, however batch
// sizes fall against the segment size.
func TestMemtable_KeepsAtMostASegmentAfterFlush(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		batch    int
		batches  int
		wantKept bool
	}{
		{"batches that do not divide a segment", 300, 5, false},
		{"small batches that do not divide a segment", 70, 16, true},
		{"batches that divide a segment", 250, 6, true},
		{"one batch larger than a segment", 1500, 1, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, err := Create(t.TempDir(), tinySchema, Options{SegmentRows: 1000, Durability: DurabilityFlush})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for k := range tt.batches {
				rows := make([][]any, tt.batch)
				for i := range rows {
					rows[i] = []any{int64(k*tt.batch + i), "x"}
				}
				if err := insertRows(db, rows...); err != nil {
					t.Fatal(err)
				}
			}
			db.mu.Lock()
			defer db.mu.Unlock()
			c := max(cap(db.mem.vecs[0].Ints), cap(db.mem.vecs[1].Strs))
			if c > db.opts.SegmentRows+db.opts.SegmentRows/8 {
				t.Fatalf("after %d rows the buffer keeps arrays for %d rows, more than a segment of %d", tt.batch*tt.batches, c, db.opts.SegmentRows)
			}
			if isKept := c >= db.opts.SegmentRows; isKept != tt.wantKept {
				t.Fatalf("after %d rows the buffer has arrays for %d rows; kept for the next segment: %v, want %v", tt.batch*tt.batches, c, isKept, tt.wantKept)
			}
		})
	}
}
