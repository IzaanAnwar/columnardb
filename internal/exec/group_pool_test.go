package exec

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"sync/atomic"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// cancelAfter is a context that is cancelled once Err has been asked n
// times: the scan asks before each block, so the query stops mid-scan.
type cancelAfter struct {
	context.Context
	n atomic.Int64
}

func newCancelAfter(n int) *cancelAfter {
	c := &cancelAfter{Context: context.Background()}
	c.n.Store(int64(n))
	return c
}

func (c *cancelAfter) Err() error {
	if c.n.Add(-1) < 0 {
		return context.Canceled
	}
	return nil
}

// TestGroupBuffers_ReuseLeaksNothing runs group-bys of every table kind
// one after another on pooled buffers, each first cancelled mid-scan and
// then run in full, and checks every result against a brute-force count:
// a table, key arena, interner or state slab that kept anything from an
// earlier query would show as an extra group or a wrong aggregate.
func TestGroupBuffers_ReuseLeaksNothing(t *testing.T) {
	// The pool is emptied at garbage collection; without it the buffers
	// stay pooled from one query to the next.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	rng := rand.New(rand.NewPCG(5, 9))
	maybe := func(v any) any {
		if rng.IntN(8) == 0 {
			return nil
		}
		return v
	}
	var src Source
	var all []map[string]any
	for range 3 {
		recs := make([]map[string]any, 3000)
		for i := range recs {
			recs[i] = map[string]any{
				"id":     int64(len(all) + i),
				"dense":  maybe(rng.Int64N(20)),
				"sparse": maybe(rng.Int64N(1 << 40)),
				"name":   maybe(fmt.Sprintf("n%d", rng.IntN(2000))),
				"city":   maybe(fmt.Sprintf("c%d", rng.IntN(9))),
				"price":  maybe(float64(rng.IntN(100)) / 4),
				"flag":   maybe(rng.IntN(2) == 0),
			}
		}
		all = append(all, recs...)
		src.Schema = groupTestSchema
		src.Parts = append(src.Parts, memSource(t, groupTestSchema, 64, recs).Parts...)
	}
	keySets := [][]string{
		{"sparse"}, {"name"}, {"dense", "name"}, {"sparse", "city", "flag"},
		{"name", "city", "sparse", "flag"}, {"id", "dense", "sparse", "name", "city"}, {"dense", "flag"},
	}
	aggs := []plan.Agg{{Fn: plan.AggCountAll}, {Fn: plan.AggSum, Column: "dense"}, {Fn: plan.AggMax, Column: "name"}}
	for round := range 2 {
		for _, keys := range keySets {
			for _, par := range []int{1, 2, 8} {
				groupBy := make([]plan.Scalar, len(keys))
				for i, k := range keys {
					groupBy[i] = plan.ColRef{Name: k}
				}
				q := &plan.Query{GroupBy: groupBy, Aggs: aggs, Limit: -1}
				before := groupBuffersInUse.Load()
				if _, err := Run(newCancelAfter(3+round), src, q, par); !errors.Is(err, context.Canceled) {
					t.Fatalf("keys %v parallelism %d: cancelled query: err = %v", keys, par, err)
				}
				if n := groupBuffersInUse.Load(); n != before {
					t.Fatalf("keys %v parallelism %d: %d buffers in use after a cancelled query, %d before", keys, par, n, before)
				}
				res, err := Run(context.Background(), src, q, par)
				if err != nil {
					t.Fatal(err)
				}
				checkGroups(t, fmt.Sprintf("keys %v parallelism %d", keys, par), res, all, keys)
			}
		}
	}
	var held []*groupBuffers
	for range 64 {
		b := groupBufferPool.Get().(*groupBuffers)
		if n := b.retainedBytes(); n > maxRetainedBytes {
			t.Fatalf("a pooled worker keeps %d bytes, more than %d", n, maxRetainedBytes)
		}
		for _, d := range b.strs.dicts[:cap(b.strs.dicts)] {
			if d != nil {
				t.Fatal("a pooled interner keeps a segment's dictionary")
			}
		}
		held = append(held, b)
	}
	for _, b := range held {
		groupBufferPool.Put(b)
	}
}

// checkGroups compares a result of count(*), sum(dense) and max(name)
// grouped by keys with the same computed over rows.
func checkGroups(t *testing.T, label string, res *Table, rows []map[string]any, keys []string) {
	t.Helper()
	type agg struct {
		n, sum  int64
		sums    int
		maxName any
	}
	want := map[string]*agg{}
	for _, r := range rows {
		k := fmt.Sprint(groupKeyOf(r, keys))
		a := want[k]
		if a == nil {
			a = &agg{}
			want[k] = a
		}
		a.n++
		if d, ok := r["dense"].(int64); ok {
			a.sum += d
			a.sums++
		}
		if s, ok := r["name"].(string); ok && (a.maxName == nil || s > a.maxName.(string)) {
			a.maxName = s
		}
	}
	if res.Len() != len(want) {
		t.Fatalf("%s: %d groups, want %d", label, res.Len(), len(want))
	}
	nk := len(keys)
	for i := range res.Len() {
		key := make([]any, nk)
		for c := range nk {
			key[c] = res.Vecs[c].Value(i)
		}
		a := want[fmt.Sprint(key)]
		if a == nil {
			t.Fatalf("%s: unexpected group %v", label, key)
		}
		var sum any
		if a.sums > 0 {
			sum = a.sum
		}
		got := []any{res.Vecs[nk].Value(i), res.Vecs[nk+1].Value(i), res.Vecs[nk+2].Value(i)}
		if fmt.Sprint(got) != fmt.Sprint([]any{a.n, sum, a.maxName}) {
			t.Fatalf("%s: group %v = %v, want [%d %v %v]", label, key, got, a.n, sum, a.maxName)
		}
		delete(want, fmt.Sprint(key))
	}
}

func groupKeyOf(r map[string]any, keys []string) []any {
	key := make([]any, len(keys))
	for c, k := range keys {
		key[c] = r[k]
	}
	return key
}

// retainedBytes is the group memory b holds for the next query.
func (b *groupBuffers) retainedBytes() int {
	total := 0
	b.retain(func(n int) bool {
		total += n
		return true
	})
	return total
}
