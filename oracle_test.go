package columnardb

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// The oracle keeps every inserted row in memory and answers queries the
// slow, obvious way. Random queries must give identical answers from the
// engine, whatever mix of flushed segments, in-memory rows, deletions and
// encodings the data ends up in.

var oracleSchema = &Schema{Version: 1, Columns: []Column{
	{Name: "id", Type: Int64},
	{Name: "small", Type: Int64, Nullable: true},
	{Name: "big", Type: Int64, Nullable: true},
	{Name: "price", Type: Float64, Nullable: true},
	{Name: "flag", Type: Bool, Nullable: true},
	{Name: "city", Type: String, Nullable: true},
	{Name: "uid", Type: String, Nullable: true},
	{Name: "ts", Type: Timestamp, Nullable: true},
}}

var cities = []string{"amsterdam", "berlin", "boston", "cairo", "delhi", "denver", "lagos", "lima", "oslo", "paris", "perth", "quito"}

type oracle struct {
	rows []map[string]any
}

func randomRow(rng *rand.Rand, id int64) map[string]any {
	maybe := func(v any) any {
		if rng.IntN(10) == 0 {
			return nil
		}
		return v
	}
	return map[string]any{
		"id":    id,
		"small": maybe(rng.Int64N(50) - 10),
		"big":   maybe(rng.Int64() - math.MaxInt64/2),
		"price": maybe(math.Round(rng.Float64()*10000) / 100),
		"flag":  maybe(rng.IntN(3) == 0),
		"city":  maybe(cities[rng.IntN(len(cities))]),
		"uid":   maybe(fmt.Sprintf("u-%08x", rng.Uint32())),
		"ts":    maybe(time.UnixMilli(1_700_000_000_000 + rng.Int64N(86_400_000*30)).UTC()),
	}
}

func (o *oracle) matches(e Expr, row map[string]any) (bool, bool) {
	switch x := e.(type) {
	case plan.AndExpr:
		res, known := true, true
		for _, t := range x.Terms {
			v, k := o.matches(t, row)
			if k && !v {
				return false, true
			}
			known = known && k
		}
		return res, known
	case plan.OrExpr:
		known := true
		for _, t := range x.Terms {
			v, k := o.matches(t, row)
			if k && v {
				return true, true
			}
			known = known && k
		}
		return false, known
	case plan.NotExpr:
		v, k := o.matches(x.Term, row)
		return !v, k
	case plan.CompareExpr:
		val := row[x.Column]
		if x.Op == plan.OpIsNull {
			return val == nil, true
		}
		if val == nil {
			return false, false
		}
		return compareOracle(val, x), true
	case plan.CompareScalar:
		return matchesScalar(x, row)
	}
	panic(fmt.Sprintf("unknown expr %T", e))
}

func toComparable(v any) any {
	switch x := v.(type) {
	case time.Time:
		return x.UnixMilli()
	case int:
		return int64(x)
	}
	return v
}

func cmpAny(a, b any) int {
	a, b = toComparable(a), toComparable(b)
	switch x := a.(type) {
	case int64:
		switch y := b.(type) {
		case int64:
			return cmp.Compare(x, y)
		case float64:
			return cmp.Compare(float64(x), y)
		}
	case float64:
		switch y := b.(type) {
		case int64:
			return cmp.Compare(x, float64(y))
		case float64:
			return cmp.Compare(x, y)
		}
	case string:
		return cmp.Compare(x, b.(string))
	case bool:
		y := b.(bool)
		switch {
		case x == y:
			return 0
		case !x:
			return -1
		}
		return 1
	}
	panic(fmt.Sprintf("cannot compare %T with %T", a, b))
}

func compareOracle(val any, x plan.CompareExpr) bool {
	switch x.Op {
	case plan.OpEq:
		return cmpAny(val, x.Values[0]) == 0
	case plan.OpNe:
		return cmpAny(val, x.Values[0]) != 0
	case plan.OpLt:
		return cmpAny(val, x.Values[0]) < 0
	case plan.OpLe:
		return cmpAny(val, x.Values[0]) <= 0
	case plan.OpGt:
		return cmpAny(val, x.Values[0]) > 0
	case plan.OpGe:
		return cmpAny(val, x.Values[0]) >= 0
	case plan.OpBetween:
		return cmpAny(val, x.Values[0]) >= 0 && cmpAny(val, x.Values[1]) <= 0
	case plan.OpIn:
		for _, v := range x.Values {
			if cmpAny(val, v) == 0 {
				return true
			}
		}
		return false
	case plan.OpPrefix:
		return strings.HasPrefix(val.(string), x.Values[0].(string))
	case plan.OpContains:
		return strings.Contains(val.(string), x.Values[0].(string))
	case plan.OpLike:
		return likeRegexp(x.Values[0].(string)).MatchString(val.(string))
	}
	panic("unknown op")
}

func (o *oracle) filter(e Expr) []map[string]any {
	var out []map[string]any
	for _, r := range o.rows {
		if e == nil {
			out = append(out, r)
			continue
		}
		if v, known := o.matches(e, r); v && known {
			out = append(out, r)
		}
	}
	return out
}

func randomLeaf(rng *rand.Rand) Expr {
	col := oracleSchema.Columns[rng.IntN(len(oracleSchema.Columns))]
	if rng.IntN(12) == 0 {
		return IsNull(col.Name)
	}
	val := func() any {
		switch col.Name {
		case "id":
			return rng.Int64N(3000)
		case "small":
			if rng.IntN(4) == 0 {
				return float64(rng.Int64N(50)-10) + 0.5
			}
			return rng.Int64N(60) - 15
		case "big":
			return rng.Int64() - math.MaxInt64/2
		case "price":
			if rng.IntN(3) == 0 {
				return rng.Int64N(100)
			}
			return math.Round(rng.Float64()*10000) / 100
		case "flag":
			return rng.IntN(2) == 0
		case "city":
			if rng.IntN(5) == 0 {
				return "c"
			}
			return cities[rng.IntN(len(cities))]
		case "uid":
			return fmt.Sprintf("u-%x", rng.Uint32()>>uint(rng.IntN(28)))
		default:
			return time.UnixMilli(1_700_000_000_000 + rng.Int64N(86_400_000*30)).UTC()
		}
	}
	if col.Type == String && rng.IntN(4) == 0 {
		s := val().(string)
		if rng.IntN(2) == 0 {
			return HasPrefix(col.Name, s[:rng.IntN(len(s)+1)])
		}
		return Contains(col.Name, s[rng.IntN(len(s)):])
	}
	switch rng.IntN(9) {
	case 0:
		return Eq(col.Name, val())
	case 1:
		return Ne(col.Name, val())
	case 2:
		return Lt(col.Name, val())
	case 3:
		return Le(col.Name, val())
	case 4:
		return Gt(col.Name, val())
	case 5:
		return Ge(col.Name, val())
	case 6:
		a, b := val(), val()
		if cmpAny(a, b) > 0 {
			a, b = b, a
		}
		return Between(col.Name, a, b)
	default:
		return In(col.Name, val(), val(), val())
	}
}

func randomExpr(rng *rand.Rand, depth int) Expr {
	if depth == 0 || rng.IntN(3) == 0 {
		return randomLeaf(rng)
	}
	switch rng.IntN(3) {
	case 0:
		return And(randomExpr(rng, depth-1), randomExpr(rng, depth-1))
	case 1:
		return Or(randomExpr(rng, depth-1), randomExpr(rng, depth-1))
	}
	return Not(randomExpr(rng, depth-1))
}

// repeatValues gives row most of prev's values, so that about half the
// batches hold runs long enough to be stored as runs.
func repeatValues(rng *rand.Rand, row, prev map[string]any) {
	for k, v := range prev {
		if k != "id" && rng.IntN(16) != 0 {
			row[k] = v
		}
	}
}

// reuseValues gives row the values of one of the batch's first eight rows,
// so that about a quarter of the batches hold few distinct values in no
// particular order, which a block dictionary stores.
func reuseValues(rng *rand.Rand, row map[string]any, batch []map[string]any) {
	for k, v := range batch[rng.IntN(min(len(batch), 8))] {
		if k != "id" {
			row[k] = v
		}
	}
}

func loadOracleDB(t *testing.T, rng *rand.Rand, rows int, opts ...Option) (*DB, *oracle) {
	t.Helper()
	opts = append([]Option{WithBlockRows(256), WithSegmentRows(1000)}, opts...)
	db, err := Create(t.TempDir(), oracleSchema, opts...)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	o := &oracle{}
	for start := 0; start < rows; {
		n := min(rows-start, 1+rng.IntN(400))
		batch := make([]map[string]any, n)
		mode := rng.IntN(4)
		for i := range batch {
			batch[i] = randomRow(rng, int64(start+i))
			switch {
			case i == 0:
			case mode < 2:
				repeatValues(rng, batch[i], batch[i-1])
			case mode == 2:
				reuseValues(rng, batch[i], batch[:i])
			}
		}
		if err := db.Insert(batch...); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		o.rows = append(o.rows, batch...)
		start += n
	}
	return db, o
}

func TestOracle_Count(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(42, 6))
	db, o := loadOracleDB(t, rng, 3500)
	ctx := context.Background()
	for i := 0; i < 400; i++ {
		e := randomExpr(rng, 3)
		want := len(o.filter(e))
		got, err := db.Query().Where(e).Count(ctx)
		if err != nil {
			t.Fatalf("query %d %#v: %v", i, e, err)
		}
		if int(got) != want {
			t.Fatalf("query %d %#v: count %d, want %d", i, e, got, want)
		}
	}
}

func TestOracle_SelectOrdered(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(7, 6))
	db, o := loadOracleDB(t, rng, 2500)
	ctx := context.Background()
	for i := 0; i < 120; i++ {
		e := randomExpr(rng, 2)
		limit := -1
		if rng.IntN(2) == 0 {
			limit = rng.IntN(40)
		}
		offset := rng.IntN(5)
		q := db.Query().Where(e).Select("id", "city", "price").OrderBy(Desc("price"), Asc("id")).Offset(offset)
		if limit >= 0 {
			q = q.Limit(limit)
		}
		res, err := q.Run(ctx)
		if err != nil {
			t.Fatalf("query %d: %v", i, err)
		}
		want := o.filter(e)
		slices.SortStableFunc(want, func(a, b map[string]any) int {
			pa, pb := a["price"], b["price"]
			switch {
			case pa == nil && pb != nil:
				return 1
			case pa != nil && pb == nil:
				return -1
			case pa != nil && pb != nil:
				if c := cmpAny(pb, pa); c != 0 {
					return c
				}
			}
			return cmpAny(a["id"], b["id"])
		})
		want = want[min(offset, len(want)):]
		if limit >= 0 && len(want) > limit {
			want = want[:limit]
		}
		if res.Len() != len(want) {
			t.Fatalf("query %d %#v: %d rows, want %d", i, e, res.Len(), len(want))
		}
		for r := range want {
			if got := res.Value(r, 0); got != want[r]["id"] {
				t.Fatalf("query %d row %d: id %v, want %v", i, r, got, want[r]["id"])
			}
		}
	}
}

func TestOracle_SelectUnorderedWithLimit(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(9, 3))
	db, o := loadOracleDB(t, rng, 2000)
	ctx := context.Background()
	for i := 0; i < 80; i++ {
		e := randomExpr(rng, 2)
		limit, offset := rng.IntN(300), rng.IntN(50)
		res, err := db.Query().Where(e).Select("id").Offset(offset).Limit(limit).Run(ctx)
		if err != nil {
			t.Fatal(err)
		}
		want := o.filter(e)
		want = want[min(offset, len(want)):]
		want = want[:min(limit, len(want))]
		if res.Len() != len(want) {
			t.Fatalf("query %d: %d rows, want %d", i, res.Len(), len(want))
		}
		for r := range want {
			if res.Value(r, 0) != want[r]["id"] {
				t.Fatalf("query %d row %d: storage order broken", i, r)
			}
		}
	}
}

type oracleAgg struct {
	count   int64
	nonNull int64
	sum     float64
	lo, hi  any
}

func oracleAggregate(rows []map[string]any, col string) oracleAgg {
	var a oracleAgg
	for _, r := range rows {
		a.count++
		v := r[col]
		if v == nil {
			continue
		}
		a.nonNull++
		switch x := toComparable(v).(type) {
		case int64:
			a.sum += float64(x)
		case float64:
			a.sum += x
		case bool:
			if x {
				a.sum++
			}
		}
		if a.lo == nil || cmpAny(v, a.lo) < 0 {
			a.lo = v
		}
		if a.hi == nil || cmpAny(v, a.hi) > 0 {
			a.hi = v
		}
	}
	return a
}

func assertAgg(t *testing.T, label string, res *Result, row int, want oracleAgg, colType ColumnType) {
	t.Helper()
	if got, _ := res.Int64(row, res.ColumnIndex("n")); got != want.count {
		t.Fatalf("%s: count %d, want %d", label, got, want.count)
	}
	if got, _ := res.Int64(row, res.ColumnIndex("nn")); got != want.nonNull {
		t.Fatalf("%s: count(col) %d, want %d", label, got, want.nonNull)
	}
	lo, hi := res.Value(row, res.ColumnIndex("lo")), res.Value(row, res.ColumnIndex("hi"))
	if fmt.Sprint(toComparable(lo)) != fmt.Sprint(toComparable(want.lo)) || fmt.Sprint(toComparable(hi)) != fmt.Sprint(toComparable(want.hi)) {
		t.Fatalf("%s: min/max %v/%v, want %v/%v", label, lo, hi, want.lo, want.hi)
	}
	if colType == String || colType == Timestamp {
		return
	}
	got := res.Value(row, res.ColumnIndex("s"))
	if want.nonNull == 0 {
		if got != nil {
			t.Fatalf("%s: sum of no values = %v, want null", label, got)
		}
		return
	}
	var g float64
	switch x := got.(type) {
	case int64:
		g = float64(x)
	case float64:
		g = x
	}
	if math.Abs(g-want.sum) > 1e-6*math.Max(1, math.Abs(want.sum)) {
		t.Fatalf("%s: sum %v, want %v", label, g, want.sum)
	}
}

func aggsFor(col string, t ColumnType) []Agg {
	aggs := []Agg{CountAll().As("n"), Count(col).As("nn"), Min(col).As("lo"), Max(col).As("hi")}
	if t != String && t != Timestamp {
		aggs = append(aggs, Sum(col).As("s"))
	}
	return aggs
}

func TestOracle_Aggregate(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(11, 6))
	db, o := loadOracleDB(t, rng, 3000)
	ctx := context.Background()
	for i := 0; i < 150; i++ {
		var e Expr
		if rng.IntN(4) != 0 {
			e = randomExpr(rng, 2)
		}
		col := oracleSchema.Columns[1+rng.IntN(len(oracleSchema.Columns)-1)]
		if col.Name == "big" {
			continue
		}
		q := db.Query().Aggregate(aggsFor(col.Name, col.Type)...)
		if e != nil {
			q = q.Where(e)
		}
		res, err := q.Run(ctx)
		if err != nil {
			t.Fatalf("query %d: %v", i, err)
		}
		assertAgg(t, fmt.Sprintf("query %d on %s", i, col.Name), res, 0, oracleAggregate(o.filter(e), col.Name), col.Type)
	}
}

func TestOracle_GroupBy(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(13, 6))
	db, o := loadOracleDB(t, rng, 3000)
	ctx := context.Background()
	keySets := [][]string{{"city"}, {"flag"}, {"small"}, {"city", "flag"}, {"uid"}, {"price"}, {"small", "city", "flag"}}
	for i := 0; i < 60; i++ {
		keys := keySets[rng.IntN(len(keySets))]
		e := randomExpr(rng, 2)
		res, err := db.Query().Where(e).GroupBy(keys...).Aggregate(aggsFor("price", Float64)...).Run(ctx)
		if err != nil {
			t.Fatalf("query %d: %v", i, err)
		}
		groups := map[string][]map[string]any{}
		for _, r := range o.filter(e) {
			parts := make([]string, len(keys))
			for j, k := range keys {
				parts[j] = fmt.Sprint(r[k])
			}
			groups[strings.Join(parts, "|")] = append(groups[strings.Join(parts, "|")], r)
		}
		if res.Len() != len(groups) {
			t.Fatalf("query %d keys %v: %d groups, want %d", i, keys, res.Len(), len(groups))
		}
		for r := 0; r < res.Len(); r++ {
			parts := make([]string, len(keys))
			for j := range keys {
				parts[j] = fmt.Sprint(res.Value(r, j))
			}
			rows, ok := groups[strings.Join(parts, "|")]
			if !ok {
				t.Fatalf("query %d: unexpected group %v", i, parts)
			}
			assertAgg(t, fmt.Sprintf("query %d group %v", i, parts), res, r, oracleAggregate(rows, "price"), Float64)
		}
	}
}

// TestOracle_GroupByKeyWidths covers each way a group-by holds its keys,
// one word, two to four inline and five in an arena, with nulls in every
// column, over enough groups that the workers' groups are merged in
// parallel partitions, and with ORDER BY and LIMIT, at parallelism 1,
// whose groups need no merge, 2 and 8.
func TestOracle_GroupByKeyWidths(t *testing.T) {
	t.Parallel()
	keySets := [][]string{
		{"uid"}, {"big"},
		{"small", "city"}, {"uid", "flag"},
		{"big", "city", "flag"}, {"small", "price", "ts"},
		{"city", "flag", "small", "uid"},
		{"small", "city", "flag", "ts", "big"}, {"uid", "price", "flag", "city", "small"},
	}
	type order struct {
		col           string
		desc          bool
		limit, offset int
	}
	for _, par := range []int{1, 2, 8} {
		t.Run(fmt.Sprintf("parallelism %d", par), func(t *testing.T) {
			t.Parallel()
			db, o := loadOracleDB(t, rand.New(rand.NewPCG(17, 6)), 30000, WithParallelism(par))
			ctx := context.Background()
			for _, keys := range keySets {
				res, err := db.Query().GroupBy(keys...).Aggregate(aggsFor("price", Float64)...).Run(ctx)
				if err != nil {
					t.Fatalf("keys %v: %v", keys, err)
				}
				groups := oracleGroups(o.rows, keys)
				if res.Len() != len(groups) {
					t.Fatalf("keys %v: %d groups, want %d", keys, res.Len(), len(groups))
				}
				for r := range res.Len() {
					k := make([]any, len(keys))
					for j := range keys {
						k[j] = res.Value(r, j)
					}
					rows, ok := groups[fmt.Sprint(k)]
					if !ok {
						t.Fatalf("keys %v: unexpected group %v", keys, k)
					}
					assertAgg(t, fmt.Sprintf("keys %v group %v", keys, k), res, r, oracleAggregate(rows, "price"), Float64)
				}
				for _, ord := range []order{{"n", true, 10, 0}, {"s", false, 5, 3}, {keys[0], true, 7, 0}, {"n", false, 1 << 30, 0}} {
					q := db.Query().GroupBy(keys...).Aggregate(CountAll().As("n"), Sum("small").As("s"))
					o := Asc(ord.col)
					if ord.desc {
						o = Desc(ord.col)
					}
					res, err := q.OrderBy(o).Limit(ord.limit).Offset(ord.offset).Run(ctx)
					if err != nil {
						t.Fatalf("keys %v order %v: %v", keys, ord, err)
					}
					want := oracleTop(groups, keys, ord.col, ord.desc)
					want = want[min(ord.offset, len(want)):min(ord.offset+ord.limit, len(want))]
					got := make([]string, res.Len())
					for r := range got {
						row := make([]any, len(keys)+2)
						for j := range row {
							row[j] = toComparable(res.Value(r, j))
						}
						got[r] = fmt.Sprint(row)
					}
					if fmt.Sprint(got) != fmt.Sprint(want) {
						t.Fatalf("keys %v order %v:\n got %v\nwant %v", keys, ord, got, want)
					}
				}
			}
		})
	}
}

func oracleGroups(rows []map[string]any, keys []string) map[string][]map[string]any {
	groups := map[string][]map[string]any{}
	for _, r := range rows {
		k := make([]any, len(keys))
		for j, c := range keys {
			k[j] = r[c]
		}
		groups[fmt.Sprint(k)] = append(groups[fmt.Sprint(k)], r)
	}
	return groups
}

// oracleTop returns every group's keys, count(*) as n and sum(small) as
// s, printed, ordered by col and then by the keys, nulls last.
func oracleTop(groups map[string][]map[string]any, keys []string, col string, desc bool) []string {
	type row struct {
		vals map[string]any
		out  []any
	}
	var out []row
	for _, rows := range groups {
		vals := map[string]any{"n": int64(len(rows))}
		var sum int64
		for _, r := range rows {
			if x, ok := r["small"].(int64); ok {
				sum += x
				vals["s"] = sum
			}
		}
		for _, k := range keys {
			vals[k] = rows[0][k]
		}
		var o []any
		for _, k := range keys {
			o = append(o, toComparable(vals[k]))
		}
		out = append(out, row{vals, append(o, vals["n"], vals["s"])})
	}
	slices.SortFunc(out, func(a, b row) int {
		c := orderValuesBy(a.vals[col], b.vals[col], desc, false)
		for _, k := range keys {
			if c != 0 {
				return c
			}
			c = orderValues(a.vals[k], b.vals[k])
		}
		return c
	})
	printed := make([]string, len(out))
	for i, r := range out {
		printed[i] = fmt.Sprint(r.out)
	}
	return printed
}
