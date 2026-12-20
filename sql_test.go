package columnardb

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
)

func TestSQL_MatchesBuilder(t *testing.T) {
	t.Parallel()
	db, _ := loadOracleDB(t, rand.New(rand.NewPCG(5, 5)), 2000)
	ctx := context.Background()
	tests := []struct {
		name    string
		sql     string
		builder *Query
	}{
		{
			name:    "filter with every operator",
			sql:     "SELECT id FROM t WHERE (small >= 3 AND small <> 7) OR price BETWEEN 10 AND 20.5 OR city IN ('oslo', 'lima') ORDER BY id",
			builder: db.Query().Select("id").Where(Or(And(Ge("small", 3), Ne("small", 7)), Between("price", 10, 20.5), In("city", "oslo", "lima"))).OrderBy(Asc("id")),
		},
		{
			name:    "null tests and negation",
			sql:     "select id from t where city is null and not flag = true and uid is not null order by id limit 50",
			builder: db.Query().Select("id").Where(IsNull("city"), Not(Eq("flag", true)), NotNull("uid")).OrderBy(Asc("id")).Limit(50),
		},
		{
			name:    "like patterns",
			sql:     "SELECT id FROM t WHERE city LIKE 'b%' OR uid LIKE '%ab%' OR city NOT LIKE 'lima' ORDER BY id",
			builder: db.Query().Select("id").Where(Or(HasPrefix("city", "b"), Contains("uid", "ab"), Not(Eq("city", "lima")))).OrderBy(Asc("id")),
		},
		{
			name:    "timestamps as strings",
			sql:     "SELECT id FROM t WHERE ts >= '2023-11-20' AND ts < '2023-11-25T12:00:00Z' ORDER BY id",
			builder: db.Query().Select("id").Where(Ge("ts", "2023-11-20"), Lt("ts", "2023-11-25T12:00:00Z")).OrderBy(Asc("id")),
		},
		{
			name:    "group by with aliases",
			sql:     "SELECT city, count(*) AS n, avg(price) FROM t WHERE flag = false GROUP BY city ORDER BY n DESC, city LIMIT 5",
			builder: db.Query().Where(Eq("flag", false)).GroupBy("city").Aggregate(CountAll().As("n"), Avg("price")).OrderBy(Desc("n"), Asc("city")).Limit(5),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := db.SQL(ctx, tt.sql)
			if err != nil {
				t.Fatalf("SQL: %v", err)
			}
			want, err := tt.builder.Run(ctx)
			if err != nil {
				t.Fatalf("builder: %v", err)
			}
			if got.Len() != want.Len() || got.Len() == 0 {
				t.Fatalf("rows: sql %d, builder %d", got.Len(), want.Len())
			}
			for r := 0; r < got.Len(); r++ {
				if fmt.Sprint(got.Row(r)) != fmt.Sprint(want.Row(r)) {
					t.Fatalf("row %d: sql %v, builder %v", r, got.Row(r), want.Row(r))
				}
			}
		})
	}
}

func TestSQL_ProjectsAggregatesInSelectOrder(t *testing.T) {
	t.Parallel()
	db, _ := loadOracleDB(t, rand.New(rand.NewPCG(6, 6)), 500)
	res, err := db.SQL(context.Background(), "SELECT max(price), flag, count(*) FROM t GROUP BY flag")
	if err != nil {
		t.Fatal(err)
	}
	names := []string{res.Columns[0].Name, res.Columns[1].Name, res.Columns[2].Name}
	if fmt.Sprint(names) != "[max(price) flag count(*)]" {
		t.Fatalf("columns = %v", names)
	}
}

func TestSQL_Errors(t *testing.T) {
	t.Parallel()
	db, _ := loadOracleDB(t, rand.New(rand.NewPCG(1, 1)), 10)
	for _, q := range []string{
		"SELECT FROM t",
		"SELECT id FROM t WHERE",
		"SELECT id FROM t WHERE city = NULL",
		"SELECT id FROM t WHERE city LIKE 'a!' ESCAPE '!'",
		"SELECT id FROM t WHERE price LIKE 'a%b'",
		"SELECT nope FROM t",
		"SELECT id, count(*) FROM t",
		"SELECT id FROM t LIMIT -1",
		"SELECT id FROM t WHERE name = 'unterminated",
		"DELETE FROM t",
	} {
		if _, err := db.SQL(context.Background(), q); err == nil {
			t.Errorf("%q: no error", q)
		}
	}
}
