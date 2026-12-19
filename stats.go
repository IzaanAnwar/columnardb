package columnardb

import "context"

// Stats describes how a datastore is stored.
type Stats struct {
	Rows         int64
	DeletedRows  int64
	BufferedRows int64
	Bytes        int64
	Segments     []SegmentStats
	Columns      []ColumnStats
}

// SegmentStats describes one segment.
type SegmentStats struct {
	ID          uint64
	File        string
	Rows        int64
	DeletedRows int64
	Bytes       int64
	SortedBy    []string
}

// ColumnStats describes one column across every segment.
type ColumnStats struct {
	Name      string
	Type      ColumnType
	Nulls     int64
	Bytes     int64 // stored bytes: values, validity bitmaps and dictionaries
	RawBytes  int64 // what plain fixed-width values (or string bytes) would take
	Encodings map[string]int
}

// Ratio returns RawBytes / Bytes, the compression the encodings achieve.
func (c ColumnStats) Ratio() float64 {
	if c.Bytes == 0 {
		return 0
	}
	return float64(c.RawBytes) / float64(c.Bytes)
}

// Stats reports rows, sizes and encodings, from segment footers only.
func (db *DB) Stats() (Stats, error) {
	s, err := db.e.Stats()
	if err != nil {
		return Stats{}, err
	}
	st := Stats{Rows: s.Rows, DeletedRows: s.DeletedRows, BufferedRows: s.BufferedRows, Bytes: s.Bytes}
	for _, seg := range s.Segments {
		st.Segments = append(st.Segments, SegmentStats(seg))
	}
	for _, c := range s.Columns {
		st.Columns = append(st.Columns, ColumnStats(c))
	}
	return st, nil
}

// Verify reads every segment in full and checks every checksum, plus that
// the manifest and the segments agree.
func (db *DB) Verify(ctx context.Context) error { return db.e.Verify(ctx) }
