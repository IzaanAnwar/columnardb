package columnardb

import (
	"math"
	"testing"
)

var edgeSchema = &Schema{Version: 1, Columns: []Column{
	{Name: "f", Type: Float64, Nullable: true},
	{Name: "i", Type: Int64, Nullable: true},
}}

func edgeDB(t *testing.T, rows ...[]any) *DB {
	t.Helper()
	db, err := Create(t.TempDir(), edgeSchema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, r := range rows {
		if err := db.InsertRow(r...); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func TestBind_FloatStrictBoundsAtInfinity(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{math.Inf(-1), int64(1)}, []any{math.Inf(1), int64(2)}, []any{1.5, int64(3)}, []any{nil, int64(4)})
	tests := []struct {
		name   string
		filter Expr
		want   int64
	}{
		{name: "below -Inf", filter: Lt("f", math.Inf(-1)), want: 0},
		{name: "above +Inf", filter: Gt("f", math.Inf(1)), want: 0},
		{name: "not below -Inf", filter: Not(Lt("f", math.Inf(-1))), want: 3},
		{name: "at most -Inf", filter: Le("f", math.Inf(-1)), want: 1},
		{name: "below +Inf", filter: Lt("f", math.Inf(1)), want: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := countRows(t, db, tt.filter); got != tt.want {
				t.Fatalf("count = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestBind_NegatedEmptyInKeepsNullSemantics(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{nil, nil}, []any{2.5, int64(7)})
	for _, col := range []string{"f", "i"} {
		if got := countRows(t, db, Not(In(col))); got != 1 {
			t.Errorf("NOT %s IN () = %d rows, want 1 (null stays unknown)", col, got)
		}
		if got := countRows(t, db, In(col)); got != 0 {
			t.Errorf("%s IN () = %d rows, want 0", col, got)
		}
	}
}
