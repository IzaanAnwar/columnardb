package columnardb

import (
	"context"
	"math/rand/v2"
	"testing"
)

var benchEventsSchema = &Schema{Version: 1, Columns: []Column{
	{Name: "user_id", Type: Int64},
	{Name: "country", Type: String},
	{Name: "event", Type: String},
	{Name: "device", Type: String},
	{Name: "amount", Type: Float64, Nullable: true},
	{Name: "latency_ms", Type: Int64},
}}

// loadBenchEvents writes rows shaped like a product event log: a few
// events and devices, tens of countries and many users.
func loadBenchEvents(b *testing.B, rows, users int) *DB {
	b.Helper()
	db, err := Create(b.TempDir(), benchEventsSchema)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	rng := rand.New(rand.NewPCG(1, 2))
	events := []string{"view", "click", "scroll", "purchase", "signup", "logout"}
	devices := []string{"ios", "android", "web", "tv"}
	countries := make([]string, 40)
	for i := range countries {
		countries[i] = string(rune('a'+i%26)) + string(rune('a'+i/26))
	}
	batch := db.NewBatch()
	for start := 0; start < rows; start += 100_000 {
		batch.Reset()
		for range min(100_000, rows-start) {
			batch.Column("user_id").Int64(rng.Int64N(int64(users)))
			batch.Column("country").String(countries[rng.IntN(len(countries))])
			event := events[rng.IntN(len(events))]
			batch.Column("event").String(event)
			batch.Column("device").String(devices[rng.IntN(len(devices))])
			if event == "purchase" {
				batch.Column("amount").Float64(float64(rng.IntN(10_000)) / 100)
			} else {
				batch.Column("amount").Null(1)
			}
			batch.Column("latency_ms").Int64(rng.Int64N(2_000))
		}
		if err := db.InsertBatch(batch); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	return db
}

func BenchmarkGroupBy(b *testing.B) {
	db := loadBenchEvents(b, 1_000_000, 50_000)
	ctx := context.Background()
	cases := []struct {
		name  string
		query string
	}{
		{"LowCardinality", "SELECT event, avg(latency_ms) FROM e GROUP BY event"},
		{"LowCardinalityFloatSums", "SELECT device, sum(latency_ms * 0.5), avg(latency_ms * 1.5) FROM e GROUP BY device"},
		{"TwoDictKeysFiltered", "SELECT country, device, sum(amount) FROM e WHERE event = 'purchase' GROUP BY country, device"},
		{"HighCardinality", "SELECT user_id, count(*) FROM e GROUP BY user_id ORDER BY count(*) DESC LIMIT 3"},
		{"HighCardinalityManyAggs", "SELECT user_id, count(*), sum(latency_ms), min(country), max(amount) FROM e GROUP BY user_id"},
		{"HighCardinalityOrderedByKey", "SELECT user_id, count(*) FROM e GROUP BY user_id ORDER BY user_id"},
	}
	for _, c := range cases {
		b.Run(c.name, func(b *testing.B) {
			for b.Loop() {
				if _, err := db.SQL(ctx, c.query); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
