package columnardb

import (
	"time"

	"github.com/IzaanAnwar/columnardb/internal/exec"
	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// Expr is a filter over rows. Build one with Eq, Gt, And and the other
// constructors in this file.
//
// Comparisons follow SQL: a comparison with a null value is never true, so
// Not(Eq("x", 1)) does not select rows where x is null. Use IsNull for those.
type Expr = plan.Expr

// Eq selects rows where column equals value.
func Eq(column string, value any) Expr { return plan.Eq(column, value) }

// Ne selects rows where column is not null and differs from value.
func Ne(column string, value any) Expr { return plan.Ne(column, value) }

// Lt selects rows where column < value.
func Lt(column string, value any) Expr { return plan.Lt(column, value) }

// Le selects rows where column <= value.
func Le(column string, value any) Expr { return plan.Le(column, value) }

// Gt selects rows where column > value.
func Gt(column string, value any) Expr { return plan.Gt(column, value) }

// Ge selects rows where column >= value.
func Ge(column string, value any) Expr { return plan.Ge(column, value) }

// Between selects rows where lo <= column <= hi.
func Between(column string, lo, hi any) Expr { return plan.Between(column, lo, hi) }

// In selects rows where column equals one of values.
func In(column string, values ...any) Expr { return plan.In(column, values...) }

// IsNull selects rows where column is null.
func IsNull(column string) Expr { return plan.IsNull(column) }

// NotNull selects rows where column is not null.
func NotNull(column string) Expr { return plan.NotNull(column) }

// HasPrefix selects rows where the string column starts with prefix.
func HasPrefix(column, prefix string) Expr { return plan.HasPrefix(column, prefix) }

// Contains selects rows where the string column contains substr.
func Contains(column, substr string) Expr { return plan.Contains(column, substr) }

// And selects rows every term selects. And() selects every row.
func And(terms ...Expr) Expr { return plan.And(terms...) }

// Or selects rows any term selects. Or() selects no row.
func Or(terms ...Expr) Expr { return plan.Or(terms...) }

// Not selects rows term does not select, following SQL's handling of nulls.
func Not(term Expr) Expr { return plan.Not(term) }

// ParseTime parses the timestamp formats accepted in filters and imports:
// RFC 3339 with or without fractional seconds, "2006-01-02 15:04:05" and
// "2006-01-02", all read as UTC when they carry no zone.
func ParseTime(s string) (time.Time, error) { return exec.ParseTime(s) }
