package columnardb

import (
	"iter"
	"time"

	"github.com/IzaanAnwar/columnardb/internal/exec"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// ResultColumn names and types one column of a Result.
type ResultColumn struct {
	Name string
	Type ColumnType
}

// Result holds a query's rows in columnar form.
type Result struct {
	Columns []ResultColumn
	vecs    []*vector.Vector
}

func newResult(t *exec.Table) *Result {
	r := &Result{Columns: make([]ResultColumn, len(t.Columns)), vecs: t.Vecs}
	for i, c := range t.Columns {
		r.Columns[i] = ResultColumn{Name: c.Name, Type: c.Type}
	}
	return r
}

// Len returns the number of rows.
func (r *Result) Len() int {
	if len(r.vecs) == 0 {
		return 0
	}
	return r.vecs[0].N
}

// ColumnIndex returns the position of the first column with the given
// name, or -1. Columns may share a name, as two aggregates given one alias
// do; address those by position.
func (r *Result) ColumnIndex(name string) int {
	for i, c := range r.Columns {
		if c.Name == name {
			return i
		}
	}
	return -1
}

// Value returns the value at row, col: int64, float64, bool, string,
// time.Time (UTC, for timestamps) or nil for null.
func (r *Result) Value(row, col int) any { return r.vecs[col].Value(row) }

// IsNull reports whether the value at row, col is null.
func (r *Result) IsNull(row, col int) bool { return r.vecs[col].IsNull(row) }

// Int64 returns an int64 or timestamp value as epoch milliseconds.
func (r *Result) Int64(row, col int) (int64, bool) {
	v := r.vecs[col]
	if v.IsNull(row) || v.Ints == nil {
		return 0, false
	}
	return v.Ints[row], true
}

// Float64 returns a float64 value.
func (r *Result) Float64(row, col int) (float64, bool) {
	v := r.vecs[col]
	if v.IsNull(row) || v.Floats == nil {
		return 0, false
	}
	return v.Floats[row], true
}

// String returns a string value.
func (r *Result) String(row, col int) (string, bool) {
	v := r.vecs[col]
	if v.IsNull(row) || v.Type != schema.TypeString {
		return "", false
	}
	return v.Strs[row], true
}

// Bool returns a bool value.
func (r *Result) Bool(row, col int) (bool, bool) {
	v := r.vecs[col]
	if v.IsNull(row) || v.Type != schema.TypeBool {
		return false, false
	}
	return v.Bools.Get(row), true
}

// Time returns a timestamp value.
func (r *Result) Time(row, col int) (time.Time, bool) {
	v := r.vecs[col]
	if v.IsNull(row) || v.Type != schema.TypeTimestamp {
		return time.Time{}, false
	}
	return time.UnixMilli(v.Ints[row]).UTC(), true
}

// Row returns row i boxed, in column order.
func (r *Result) Row(i int) []any {
	out := make([]any, len(r.vecs))
	for c := range r.vecs {
		out[c] = r.vecs[c].Value(i)
	}
	return out
}

// Rows iterates over the rows, boxed.
func (r *Result) Rows() iter.Seq2[int, []any] {
	return func(yield func(int, []any) bool) {
		for i := 0; i < r.Len(); i++ {
			if !yield(i, r.Row(i)) {
				return
			}
		}
	}
}

// Map returns row i as a map from column name to value. A name that
// several columns share maps to the first one's value, as in ColumnIndex.
func (r *Result) Map(i int) map[string]any {
	out := make(map[string]any, len(r.vecs))
	for c, col := range r.Columns {
		if _, ok := out[col.Name]; !ok {
			out[col.Name] = r.vecs[c].Value(i)
		}
	}
	return out
}
