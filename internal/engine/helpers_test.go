package engine

import (
	"fmt"
	"slices"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

var tinySchema = &schema.Schema{Version: 1, Columns: []schema.Column{
	{Name: "id", Type: schema.TypeInt64},
	{Name: "name", Type: schema.TypeString, Nullable: true},
}}

// vectorsOf lays rows, each in schema order, out as s's column vectors.
func vectorsOf(s *schema.Schema, rows ...[]any) ([]*vector.Vector, error) {
	vecs := make([]*vector.Vector, len(s.Columns))
	for i, c := range s.Columns {
		vecs[i] = vector.New(c.Type, len(rows))
	}
	for _, row := range rows {
		if len(row) != len(vecs) {
			return nil, fmt.Errorf("row has %d values, schema has %d columns", len(row), len(vecs))
		}
		for i, v := range row {
			if err := vecs[i].AppendAny(v); err != nil {
				return nil, err
			}
		}
	}
	return vecs, nil
}

// insertRows inserts rows, each in schema order, as one batch.
func insertRows(db *DB, rows ...[]any) error {
	s := db.Schema()
	vecs, err := vectorsOf(s, rows...)
	if err != nil {
		return err
	}
	return db.Insert(s, vecs)
}

func insertRow(db *DB, values ...any) error { return insertRows(db, values) }

// countRows counts the live rows of db whose id every where selects.
func countRows(t *testing.T, db *DB, where ...func(id int64) bool) int64 {
	t.Helper()
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	defer snap.Release()
	var n int64
	for _, p := range snap.Parts {
		ids, err := p.Seg.DecodeColumn(p.Seg.ColumnIndex("id"), schema.TypeInt64, p.Deleted)
		if err != nil {
			t.Fatalf("read ids: %v", err)
		}
		for _, id := range ids.Ints[:ids.N] {
			if !slices.ContainsFunc(where, func(w func(int64) bool) bool { return !w(id) }) {
				n++
			}
		}
	}
	return n
}

// deleteWhere deletes the rows whose id where selects.
func deleteWhere(db *DB, where func(id int64) bool) (int64, error) {
	return db.Delete(func(_ *schema.Schema, parts []format.Part) ([]bitset.Bits, error) {
		hits := make([]bitset.Bits, len(parts))
		for i, p := range parts {
			ids, err := p.Seg.DecodeColumn(p.Seg.ColumnIndex("id"), schema.TypeInt64, nil)
			if err != nil {
				return nil, err
			}
			for r, id := range ids.Ints[:ids.N] {
				if !where(id) || (p.Deleted != nil && p.Deleted.Get(r)) {
					continue
				}
				if hits[i] == nil {
					hits[i] = make(bitset.Bits, bitset.Words(ids.N))
				}
				hits[i].Set(r)
			}
		}
		return hits, nil
	})
}

func idIs(want int64) func(int64) bool { return func(id int64) bool { return id == want } }
