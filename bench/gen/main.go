package main

import (
	"bufio"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"strconv"
	"time"
)

// Command gen writes a deterministic CSV of web events for the benchmarks:
// gen <rows> > events.csv.
func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: gen <rows>")
		os.Exit(2)
	}
	n, err := strconv.Atoi(os.Args[1])
	if err != nil || n < 0 {
		fmt.Fprintln(os.Stderr, "gen: rows must be a non-negative integer")
		os.Exit(2)
	}
	if err := write(os.Stdout, n); err != nil {
		fmt.Fprintln(os.Stderr, "gen:", err)
		os.Exit(1)
	}
}

func write(out io.Writer, n int) error {
	rng := rand.New(rand.NewPCG(1, 2))
	w := bufio.NewWriterSize(out, 1<<20)
	countries := []string{"US", "IN", "DE", "BR", "JP", "GB", "FR", "CA", "AU", "NG", "MX", "ID"}
	events := []string{"view", "click", "add_to_cart", "purchase", "signup", "logout"}
	devices := []string{"ios", "android", "web", "desktop"}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	fmt.Fprintln(w, "ts,user_id,country,event,device,amount,latency_ms,is_bot,path")
	for i := 0; i < n; i++ {
		ts := time.UnixMilli(base + int64(i)*6 + rng.Int64N(5)).UTC().Format("2006-01-02T15:04:05.000Z")
		ev := events[min(int(rng.ExpFloat64()*1.2), len(events)-1)]
		amount := ""
		if ev == "purchase" {
			amount = strconv.FormatFloat(float64(rng.IntN(50000))/100, 'f', 2, 64)
		}
		bot := "false"
		if rng.IntN(50) == 0 {
			bot = "true"
		}
		fmt.Fprintf(w, "%s,%d,%s,%s,%s,%s,%d,%s,/p/%d\n", ts, rng.IntN(200000), countries[int(rng.ExpFloat64()*2)%len(countries)], ev, devices[rng.IntN(4)], amount, 20+int(rng.ExpFloat64()*80), bot, rng.IntN(5000))
	}
	// A bufio.Writer keeps its first write error, so Flush reports any.
	if err := w.Flush(); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	return nil
}
