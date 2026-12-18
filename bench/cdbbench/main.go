// Command cdbbench prints its measurements as JSON lines, the format
// bench/compare.py reads for every engine.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	columnardb "github.com/IzaanAnwar/columnardb"
)

type measurement struct {
	Engine  string  `json:"engine"`
	Kind    string  `json:"kind"`
	ID      string  `json:"id,omitempty"`
	BestMS  float64 `json:"best_ms,omitempty"`
	MedMS   float64 `json:"median_ms,omitempty"`
	Rows    int     `json:"rows,omitempty"`
	PerSec  float64 `json:"per_sec,omitempty"`
	Error   string  `json:"error,omitempty"`
	Comment string  `json:"comment,omitempty"`
}

// queryResult carries a query's complete result, empty ones included, so
// compare.py can check every row against the other engines.
type queryResult struct {
	Engine string  `json:"engine"`
	Kind   string  `json:"kind"`
	ID     string  `json:"id"`
	BestMS float64 `json:"best_ms"`
	MedMS  float64 `json:"median_ms"`
	Rows   int     `json:"rows"`
	Result [][]any `json:"result"`
	Error  string  `json:"error,omitempty"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: cdbbench query|inserts|open|reader|append [flags]")
		os.Exit(2)
	}
	fs := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	dir := fs.String("d", "", "datastore directory")
	queries := fs.String("q", "", "queries file")
	reps := fs.Int("reps", 5, "timed runs per query, after one warm-up")
	n := fs.Int("n", 100000, "rows to insert")
	durability := fs.String("durability", "process", "process or sync")
	sql := fs.String("sql", "", "query")
	dur := fs.Duration("for", 5*time.Second, "how long the reader or writer runs")
	batch := fs.Int("batch", 1000, "rows per commit for append")
	rate := fs.Float64("rate", 0, "commits per second append offers; 0 commits as fast as it can")
	_ = fs.Parse(os.Args[2:])
	ctx := context.Background()
	enc := json.NewEncoder(os.Stdout)
	var err error
	switch os.Args[1] {
	case "query":
		err = runQueries(ctx, enc, *dir, *queries, *reps)
	case "inserts":
		err = runInserts(enc, *dir, *n, *durability)
	case "open":
		err = runOpen(ctx, enc, *dir, *sql)
	case "reader":
		err = runReader(ctx, enc, *dir, *sql, *dur)
	case "append":
		err = runAppend(enc, *dir, *batch, *dur, *rate)
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "cdbbench:", err)
		os.Exit(1)
	}
}

type query struct{ id, sql string }

func readQueries(path string) ([]query, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var qs []query
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, "|", 3)
		if len(parts) != 3 {
			return nil, fmt.Errorf("bad query line %q", line)
		}
		qs = append(qs, query{parts[0], parts[2]})
	}
	return qs, sc.Err()
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// median averages the two middle samples of an even count.
func median(times []time.Duration) time.Duration {
	s := slices.Clone(times)
	slices.Sort(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

func runQueries(ctx context.Context, enc *json.Encoder, dir, path string, reps int) error {
	qs, err := readQueries(path)
	if err != nil {
		return err
	}
	db, err := columnardb.Open(dir, columnardb.ReadOnly())
	if err != nil {
		return err
	}
	defer db.Close()
	for _, q := range qs {
		m := queryResult{Engine: "columnardb", Kind: "query", ID: q.id, Result: [][]any{}}
		rows, err := run(ctx, db, q.sql)
		if err != nil {
			m.Error = err.Error()
			_ = enc.Encode(m)
			continue
		}
		times := make([]time.Duration, reps)
		for i := range times {
			start := time.Now()
			if rows, err = run(ctx, db, q.sql); err != nil {
				return fmt.Errorf("%s: %w", q.id, err)
			}
			times[i] = time.Since(start)
		}
		m.BestMS, m.MedMS = ms(slices.Min(times)), ms(median(times))
		m.Rows = len(rows)
		for _, row := range rows {
			m.Result = append(m.Result, jsonRow(row))
		}
		if err := enc.Encode(m); err != nil {
			return err
		}
	}
	return nil
}

// run executes a query and materialises every value as a Go value, the
// same end point as the Python drivers' fetchall.
func run(ctx context.Context, db *columnardb.DB, sql string) ([][]any, error) {
	res, err := db.SQL(ctx, sql)
	if err != nil {
		return nil, err
	}
	rows := make([][]any, res.Len())
	for i := range rows {
		rows[i] = res.Row(i)
	}
	return rows, nil
}

func jsonRow(row []any) []any {
	for i, v := range row {
		if t, ok := v.(time.Time); ok {
			row[i] = t.UTC().Format("2006-01-02T15:04:05.000Z")
		}
	}
	return row
}

var insertSchema = &columnardb.Schema{Version: 1, Columns: []columnardb.Column{
	{Name: "ts", Type: columnardb.Timestamp},
	{Name: "user_id", Type: columnardb.Int64},
	{Name: "event", Type: columnardb.String},
	{Name: "latency_ms", Type: columnardb.Int64},
}}

func runInserts(enc *json.Encoder, dir string, n int, durability string) error {
	d := columnardb.DurabilityProcess
	if durability == "sync" {
		d = columnardb.DurabilitySync
	}
	db, err := columnardb.Create(dir, insertSchema, columnardb.WithDurability(d))
	if err != nil {
		return err
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	start := time.Now()
	for i := 0; i < n; i++ {
		if err := db.InsertRow(base.Add(time.Duration(i)*time.Millisecond), int64(i%1000), "view", int64(i%200)); err != nil {
			return err
		}
	}
	if err := db.Close(); err != nil {
		return err
	}
	elapsed := time.Since(start)
	return enc.Encode(measurement{Engine: "columnardb", Kind: "inserts", ID: durability, Rows: n, BestMS: ms(elapsed), PerSec: float64(n) / elapsed.Seconds()})
}

func runOpen(ctx context.Context, enc *json.Encoder, dir, sql string) error {
	start := time.Now()
	db, err := columnardb.Open(dir, columnardb.ReadOnly())
	if err != nil {
		return err
	}
	defer db.Close()
	if _, err := run(ctx, db, sql); err != nil {
		return err
	}
	return enc.Encode(measurement{Engine: "columnardb", Kind: "open", BestMS: ms(time.Since(start))})
}

func unixSeconds(t time.Time) float64 { return float64(t.UnixNano()) / 1e9 }

type readerResult struct {
	Queries  int     `json:"queries"`
	MedianMS float64 `json:"median_ms"`
	Start    float64 `json:"start"`
	End      float64 `json:"end"`
	Error    string  `json:"error,omitempty"`
}

// runReader reports its window in wall-clock time so compare.py can count
// the writer's commits that landed while it ran.
func runReader(ctx context.Context, enc *json.Encoder, dir, sql string, d time.Duration) error {
	start := time.Now()
	db, err := columnardb.Open(dir, columnardb.ReadOnly())
	if err != nil {
		return enc.Encode(readerResult{Error: err.Error()})
	}
	defer db.Close()
	var times []time.Duration
	deadline := start.Add(d)
	for time.Now().Before(deadline) {
		qs := time.Now()
		if _, err := run(ctx, db, sql); err != nil {
			return enc.Encode(readerResult{Error: err.Error()})
		}
		times = append(times, time.Since(qs))
	}
	if len(times) == 0 {
		return enc.Encode(readerResult{Error: "no query finished"})
	}
	return enc.Encode(readerResult{Queries: len(times), MedianMS: ms(median(times)), Start: unixSeconds(start), End: unixSeconds(time.Now())})
}

// runAppend flushes after every batch: a flush is the only commit a
// read-only process sees. "ready" tells compare.py it may start a reader.
// With a rate, commit c starts no earlier than c/rate seconds in; a commit
// that runs late is followed at once by the next, never skipped. No commit
// starts at or after the deadline, even one scheduled before it.
func runAppend(enc *json.Encoder, dir string, batch int, d time.Duration, rate float64) error {
	db, err := columnardb.Open(dir)
	if err != nil {
		return err
	}
	fmt.Println("ready")
	b := db.NewBatch()
	base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	var commits []float64
	k := 0
	start := time.Now()
	deadline := start.Add(d)
	for c := 0; ; c++ {
		at := slot(start, c, rate)
		if !at.Before(deadline) {
			break
		}
		time.Sleep(time.Until(at))
		if !time.Now().Before(deadline) {
			break
		}
		b.Reset()
		for i := range batch {
			b.Column("ts").Time(base.Add(time.Duration(k+i) * time.Millisecond))
			b.Column("user_id").Int64(int64((k + i) % 200000))
			b.Column("country").String("US")
			b.Column("event").String("view")
			b.Column("device").String("web")
			b.Column("amount").Null(1)
			b.Column("latency_ms").Int64(42)
			b.Column("is_bot").Bool(false)
			b.Column("path").String("/p/1")
		}
		if err := db.InsertBatch(b); err != nil {
			return err
		}
		if err := db.Flush(); err != nil {
			return err
		}
		k += batch
		commits = append(commits, unixSeconds(time.Now()))
	}
	if err := db.Close(); err != nil {
		return err
	}
	return enc.Encode(struct {
		CommitTimes []float64 `json:"commit_times"`
	}{commits})
}

// slot is when commit c may start: c/rate seconds after start, or start
// itself, which never waits, when rate is 0.
func slot(start time.Time, c int, rate float64) time.Time {
	if rate <= 0 {
		return start
	}
	return start.Add(time.Duration(float64(c) / rate * float64(time.Second)))
}
