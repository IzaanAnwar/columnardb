package columnardb

import (
	"context"
	"testing"
)

func TestParseFilter_MalformedInputErrors(t *testing.T) {
	t.Parallel()
	for _, text := range []string{"", "x", "x =", "x IN (", "x BETWEEN 1", "(", "NOT", "x LIKE", "x IS"} {
		t.Run(text, func(t *testing.T) {
			t.Parallel()
			if _, err := ParseFilter(text); err == nil {
				t.Fatalf("ParseFilter(%q) accepted", text)
			}
		})
	}
}

func TestSQL_TruncatedStatementsError(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{1.0, int64(7)})
	for _, q := range []string{"SELECT", "SELECT i FROM", "SELECT i FROM t WHERE", "SELECT i FROM t ORDER BY", "SELECT i FROM t LIMIT", "SELECT count( FROM t"} {
		t.Run(q, func(t *testing.T) {
			t.Parallel()
			if _, err := db.SQL(context.Background(), q); err == nil {
				t.Fatalf("%q accepted", q)
			}
		})
	}
}

func TestSQL_DuplicateOutputNamesAreRejected(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{1.0, int64(7)})
	_, err := db.SQL(context.Background(), "SELECT sum(i) AS n, count(*) AS n FROM t")
	if err == nil {
		t.Fatal("two outputs named n accepted")
	}
}
