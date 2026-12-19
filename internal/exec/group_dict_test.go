package exec

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// dictSegments builds three segments whose strings overlap: two with
// dictionaries of more than 1<<denseKeyBits entries, from overlapping
// ranges of the strings, so that a string has a different code in each,
// and a small one with more distinct strings than a dictionary pays for,
// stored plain. A tenth of the names are null. The segments are built
// once and shared, read-only.
var dictSegments = sync.OnceValues(func() (Source, []map[string]any) {
	rng := rand.New(rand.NewPCG(11, 12))
	src := Source{Schema: groupTestSchema}
	var all []map[string]any
	for _, seg := range []struct{ rows, lo, span int }{{200_000, 0, 75_000}, {200_000, 30_000, 75_000}, {5_000, 0, 105_000}} {
		recs := make([]map[string]any, seg.rows)
		for i := range recs {
			n := seg.lo + rng.IntN(seg.span)
			recs[i] = map[string]any{
				"id":    int64(len(all) + i),
				"dense": rng.Int64N(7),
				"name":  fmt.Sprintf("url/%d/%s", n, "abcdefgh"[:n%9]),
				"city":  fmt.Sprintf("c%d", n%5),
				"flag":  n%3 == 0,
			}
			if rng.IntN(10) == 0 {
				recs[i]["name"] = nil
			}
		}
		all = append(all, recs...)
		part, err := memPart(groupTestSchema, 64<<10, recs)
		if err != nil {
			panic(err)
		}
		src.Parts = append(src.Parts, part)
	}
	return src, all
})

// TestGroupBy_DictKeysAcrossSegments groups by strings whose codes differ
// per segment, alone and with other keys, at parallelisms that do and do
// not cut blocks into spans, and checks every group against a brute-force
// count.
func TestGroupBy_DictKeysAcrossSegments(t *testing.T) {
	t.Parallel()
	src, all := dictSegments()
	for i, part := range src.Parts {
		c := part.Seg.Footer.Columns[part.Seg.ColumnIndex("name")]
		if big := c.StrKind == format.StrDict && c.DictLen > 1<<denseKeyBits; big != (i < 2) {
			t.Fatalf("segment %d: string kind %v with %d entries", i, c.StrKind, c.DictLen)
		}
	}
	aggs := []plan.Agg{{Fn: plan.AggCountAll}, {Fn: plan.AggSum, Column: "dense"}, {Fn: plan.AggMax, Column: "name"}}
	for _, keys := range [][]string{{"name"}, {"name", "dense"}, {"city", "name", "flag"}, {"dense", "name", "city", "flag", "id"}} {
		for _, par := range []int{1, 3, 8} {
			t.Run(fmt.Sprintf("%v parallelism %d", keys, par), func(t *testing.T) {
				t.Parallel()
				groupBy := make([]plan.Scalar, len(keys))
				for i, k := range keys {
					groupBy[i] = plan.ColRef{Name: k}
				}
				res, err := Run(context.Background(), src, &plan.Query{GroupBy: groupBy, Aggs: aggs, Limit: -1}, par)
				if err != nil {
					t.Fatal(err)
				}
				checkGroups(t, "", res, all, keys)
			})
		}
	}
}

// TestGroupBy_DictKeysTopK takes a page of the groups by count from deep
// in the ties, as the top-k path compares string keys of one dictionary
// by code and of different dictionaries by bytes.
func TestGroupBy_DictKeysTopK(t *testing.T) {
	t.Parallel()
	src, all := dictSegments()
	type group struct {
		name any
		n    int64
	}
	counts := map[any]int64{}
	for _, r := range all {
		counts[r["name"]]++
	}
	var want []group
	for name, n := range counts {
		want = append(want, group{name, n})
	}
	slices.SortFunc(want, func(a, b group) int {
		if c := cmp.Compare(b.n, a.n); c != 0 {
			return c
		}
		switch {
		case a.name == nil:
			return 1
		case b.name == nil:
			return -1
		}
		return cmp.Compare(a.name.(string), b.name.(string))
	})
	const limit, offset = 40, 30_000
	want = want[offset : offset+limit]
	for _, par := range []int{1, 8} {
		q := &plan.Query{
			GroupBy: []plan.Scalar{plan.ColRef{Name: "name"}},
			Aggs:    []plan.Agg{{Fn: plan.AggCountAll}},
			Order:   []plan.Order{{Column: "count(*)", IsDesc: true}, {Column: "name"}},
			Limit:   limit, Offset: offset,
		}
		res, err := Run(context.Background(), src, q, par)
		if err != nil {
			t.Fatal(err)
		}
		if res.Len() != limit {
			t.Fatalf("parallelism %d: %d rows, want %d", par, res.Len(), limit)
		}
		for i, w := range want {
			if got := (group{res.Vecs[0].Value(i), res.Vecs[1].Value(i).(int64)}); got != w {
				t.Fatalf("parallelism %d: row %d = %v, want %v", par, offset+i, got, w)
			}
		}
	}
}

// TestGroupBy_DictKeysCountDistinct counts distinct strings across the
// segments, per group of an integer key and overall.
func TestGroupBy_DictKeysCountDistinct(t *testing.T) {
	t.Parallel()
	src, all := dictSegments()
	perDense := map[int64]map[string]bool{}
	allNames := map[string]bool{}
	for _, r := range all {
		name, ok := r["name"].(string)
		if !ok {
			continue
		}
		d := r["dense"].(int64)
		if perDense[d] == nil {
			perDense[d] = map[string]bool{}
		}
		perDense[d][name] = true
		allNames[name] = true
	}
	distinct := []plan.Agg{{Fn: plan.AggCountDistinct, Column: "name"}}
	for _, par := range []int{1, 8} {
		res, err := Run(context.Background(), src, &plan.Query{GroupBy: []plan.Scalar{plan.ColRef{Name: "dense"}}, Aggs: distinct, Limit: -1}, par)
		if err != nil {
			t.Fatal(err)
		}
		if res.Len() != len(perDense) {
			t.Fatalf("parallelism %d: %d groups, want %d", par, res.Len(), len(perDense))
		}
		for i := range res.Len() {
			d := res.Vecs[0].Value(i).(int64)
			if got, want := res.Vecs[1].Value(i).(int64), int64(len(perDense[d])); got != want {
				t.Fatalf("parallelism %d: dense %d has %d distinct names, want %d", par, d, got, want)
			}
		}
		res, err = Run(context.Background(), src, &plan.Query{Aggs: distinct, Limit: -1}, par)
		if err != nil {
			t.Fatal(err)
		}
		if got := res.Vecs[0].Value(0).(int64); got != int64(len(allNames)) {
			t.Fatalf("parallelism %d: %d distinct names, want %d", par, got, len(allNames))
		}
	}
}
