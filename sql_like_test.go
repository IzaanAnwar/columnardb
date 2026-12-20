package columnardb

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// likeValues are matched against likeCases; the expected ids come from
// DuckDB 1.x running the same LIKEs over the same values.
var likeValues = []any{"", "a", "abc", "abcabd", "é", "éx", "aéb", "a%", "a_", `a\`, "a\nb", "ab", "A", nil, "xaxbxcx", "日本語"}

var likeCases = []struct {
	pattern, escape string
	want            []int64
}{
	{"", "", []int64{0}},
	{"%", "", []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 14, 15}},
	{"%%", "", []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 14, 15}},
	{"_", "", []int64{1, 4, 12}},
	{"__", "", []int64{5, 7, 8, 9, 11}},
	{"a%", "", []int64{1, 2, 3, 6, 7, 8, 9, 10, 11}},
	{"%a", "", []int64{1}},
	{"a_b", "", []int64{6, 10}},
	{"%ab_", "", []int64{2, 3}},
	{"_b%", "", []int64{2, 3, 11}},
	{"a!%", "!", []int64{7}},
	{"a!_", "!", []int64{8}},
	{`a\`, "", []int64{9}},
	{`a\%`, "", []int64{9}},
	{"%b%d", "", []int64{3}},
	{"é", "", []int64{4}},
	{"_x", "", []int64{5}},
	{"a%b", "", []int64{6, 10, 11}},
	{"%é%", "", []int64{4, 5, 6}},
	{"%x%x%x%", "", []int64{14}},
	{"x%x%x", "", []int64{14}},
	{"_本_", "", []int64{15}},
	{"%本", "", nil},
	{"a%%", "%", []int64{7}},
	{"!%!_", "!", nil},
}

// stringTable holds values in s at ids 0 on. With padded set, 5000
// distinct strings follow at ids from 100, so the segment stores its
// strings plain rather than with a dictionary.
func stringTable(t *testing.T, values []any, padded bool) *DB {
	t.Helper()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{{Name: "id", Type: Int64}, {Name: "s", Type: String, Nullable: true}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for i, v := range values {
		if err := db.InsertRow(int64(i), v); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; padded && i < 5000; i++ {
		if err := db.InsertRow(int64(100+i), fmt.Sprintf("zz%05d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	st, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	for enc := range st.Columns[1].Encodings {
		if strings.HasPrefix(enc, "dict+") == padded {
			t.Fatalf("padded %v: s is stored as %s", padded, enc)
		}
	}
	return db
}

func queryIDs(t *testing.T, db *DB, query string) []int64 {
	t.Helper()
	res, err := db.SQL(context.Background(), query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	var ids []int64
	for _, row := range res.Rows() {
		ids = append(ids, row[0].(int64))
	}
	return ids
}

func TestSQL_LikeMatchesDuckDB(t *testing.T) {
	t.Parallel()
	for _, padded := range []bool{false, true} {
		db := stringTable(t, likeValues, padded)
		for _, c := range likeCases {
			pattern := "'" + c.pattern + "'"
			if c.escape != "" {
				pattern += " ESCAPE '" + c.escape + "'"
			}
			var notWant []int64
			for i, v := range likeValues {
				if v != nil && !slices.Contains(c.want, int64(i)) {
					notWant = append(notWant, int64(i))
				}
			}
			// A column's LIKE runs on its codes or strings; substring(s, 1)
			// is s as an expression, which the scan evaluates per batch.
			for _, value := range []string{"s", "substring(s, 1)"} {
				for _, not := range []bool{false, true} {
					cond, want := value+" LIKE "+pattern, c.want
					if not {
						cond, want = value+" NOT LIKE "+pattern, notWant
					}
					q := "SELECT id FROM t WHERE id < 100 AND " + cond + " ORDER BY id"
					if got := queryIDs(t, db, q); !slices.Equal(got, want) {
						t.Errorf("padded %v: %s: got %v, want %v", padded, q, got, want)
					}
				}
			}
		}
	}
}

func TestSQL_LikeAfterAggregation(t *testing.T) {
	t.Parallel()
	db := stringTable(t, likeValues, false)
	res, err := db.SQL(context.Background(), "SELECT s, COUNT(*) FROM t GROUP BY s HAVING s LIKE 'a_b' ORDER BY s")
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(resultRows(res)); got != "[[a\nb 1] [aéb 1]]" {
		t.Errorf("got %q", got)
	}
}

func TestSQL_LikeErrors(t *testing.T) {
	t.Parallel()
	db := stringTable(t, likeValues, false)
	for _, tt := range []struct{ query, want string }{
		{"SELECT id FROM t WHERE s LIKE 'a!' ESCAPE '!'", "ends with its escape character"},
		{"SELECT id FROM t WHERE s LIKE 'a' ESCAPE 'xy'", "must be empty or one single-byte character"},
		{"SELECT id FROM t WHERE s LIKE 'a' ESCAPE '本'", "must be empty or one single-byte character"},
		{"SELECT id FROM t WHERE id LIKE 'a%b'", "need a string column"},
		{"SELECT id FROM t WHERE id + 1 LIKE 'a%b'", "LIKE needs a string, not a int64 value"},
	} {
		if _, err := db.SQL(context.Background(), tt.query); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want %q", tt.query, err, tt.want)
		}
	}
}
