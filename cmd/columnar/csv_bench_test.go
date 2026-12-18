package main

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
)

// eventRows returns n CSV rows shaped like a typical event log.
func eventRows(n int) string {
	rng := rand.New(rand.NewPCG(1, 2))
	countries := []string{"BR", "DE", "US", "IN", "JP"}
	events := []string{"view", "click", "purchase"}
	var b strings.Builder
	for i := range n {
		amount := ""
		if rng.IntN(10) == 0 {
			amount = fmt.Sprintf("%d.%02d", rng.IntN(500), rng.IntN(100))
		}
		fmt.Fprintf(&b, "2026-01-01T00:%02d:%02d.%03dZ,%d,%s,%s,ios,%s,%d,false,/p/%d\n",
			i/60000%60, i/1000%60, i%1000, rng.IntN(200000), countries[rng.IntN(5)], events[rng.IntN(3)], amount, rng.IntN(500), rng.IntN(5000))
	}
	return b.String()
}

func BenchmarkCSVParser_Records(b *testing.B) {
	text := eventRows(chunkRows)
	b.SetBytes(int64(len(text)))
	for b.Loop() {
		p := csvParser{comma: ',', line: 1}
		for pos := 0; ; {
			next, ok, err := p.record(text, pos)
			if err != nil {
				b.Fatal(err)
			}
			if !ok {
				break
			}
			pos = next
		}
	}
}
