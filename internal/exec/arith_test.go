package exec

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

func vectorOf(t *testing.T, typ schema.ColumnType, values ...any) *vector.Vector {
	t.Helper()
	v := vector.New(typ, len(values))
	for _, x := range values {
		if err := v.AppendAny(x); err != nil {
			t.Fatal(err)
		}
	}
	return v
}

func values(v *vector.Vector) string {
	out := make([]any, v.N)
	for i := range out {
		out[i] = v.Value(i)
	}
	return fmt.Sprint(out)
}

// The expectations follow DuckDB 2.0.1, which the ClickBench comparison
// checks against: SELECT 1/0 is inf, 0/0 nan, 7 % 0 an error, 7.0 % 0
// nan, and BIGINT +, - and * are errors on overflow.
func TestEvalArith_MatchesDuckDB(t *testing.T) {
	t.Parallel()
	ints := func(xs ...any) *vector.Vector { return vectorOf(t, schema.TypeInt64, xs...) }
	floats := func(xs ...any) *vector.Vector { return vectorOf(t, schema.TypeFloat64, xs...) }
	tests := []struct {
		op      plan.ArithOp
		l, r    *vector.Vector
		want    string
		wantErr string
	}{
		{op: plan.ArithAdd, l: ints(int64(1), nil, int64(3)), r: ints(int64(10), int64(20), nil), want: "[11 <nil> <nil>]"},
		{op: plan.ArithSub, l: ints(int64(1), int64(-7)), r: floats(0.5, 1.5), want: "[0.5 -8.5]"},
		{op: plan.ArithDiv, l: ints(int64(7), int64(-7), int64(0), int64(6)), r: ints(int64(2), int64(0), int64(0), int64(3)), want: "[3.5 -Inf NaN 2]"},
		{op: plan.ArithDiv, l: floats(1.0), r: floats(0.0), want: "[+Inf]"},
		{op: plan.ArithMod, l: ints(int64(-7), int64(7), int64(math.MinInt64)), r: ints(int64(3), int64(-3), int64(-1)), want: "[-1 1 0]"},
		{op: plan.ArithMod, l: ints(int64(7), int64(7)), r: ints(nil, int64(2)), want: "[<nil> 1]"},
		{op: plan.ArithMod, l: ints(int64(7)), r: ints(int64(0)), wantErr: "division by zero in x"},
		{op: plan.ArithMod, l: floats(7.5), r: ints(int64(0)), want: "[NaN]"},
		{op: plan.ArithMul, l: floats(1e308), r: ints(int64(10)), want: "[+Inf]"},
		{op: plan.ArithAdd, l: ints(int64(math.MaxInt64)), r: ints(int64(1)), wantErr: "x overflows int64"},
		{op: plan.ArithSub, l: ints(int64(math.MinInt64)), r: ints(int64(1)), wantErr: "overflows int64"},
		{op: plan.ArithMul, l: ints(int64(1 << 62)), r: ints(int64(2)), wantErr: "overflows int64"},
		{op: plan.ArithMul, l: ints(int64(math.MinInt64)), r: ints(int64(-1)), wantErr: "overflows int64"},
		{op: plan.ArithMul, l: ints(int64(-1)), r: ints(int64(math.MinInt64)), wantErr: "overflows int64"},
		{op: plan.ArithMul, l: ints(int64(-3)), r: ints(int64(math.MaxInt64 / 3)), want: "[-9223372036854775806]"},
		// A null slot holds zero, and 0 - MinInt64 would overflow.
		{op: plan.ArithSub, l: ints(nil, int64(5)), r: ints(int64(math.MinInt64), int64(1)), want: "[<nil> 4]"},
		{op: plan.ArithAdd, l: ints(int64(1)), r: vectorOf(t, schema.TypeString, "a"), wantErr: "cannot apply + to a string value"},
		{op: plan.ArithAdd, l: vectorOf(t, schema.TypeTimestamp, int64(1)), r: ints(int64(1)), wantErr: "cannot apply + to a timestamp value"},
	}
	for _, tt := range tests {
		got, err := evalArith(tt.op, tt.l, tt.r, "x")
		label := fmt.Sprintf("%s %s %s", values(tt.l), tt.op, values(tt.r))
		if tt.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("%s: err = %v, want %q", label, err, tt.wantErr)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", label, err)
			continue
		}
		if values(got) != tt.want {
			t.Errorf("%s = %s, want %s", label, values(got), tt.want)
		}
	}
}

func TestEvalNeg(t *testing.T) {
	t.Parallel()
	got, err := evalNeg(vectorOf(t, schema.TypeInt64, int64(3), nil), "x")
	if err != nil || values(got) != "[-3 <nil>]" {
		t.Errorf("-x = %v, %v", got, err)
	}
	if _, err := evalNeg(vectorOf(t, schema.TypeInt64, int64(math.MinInt64)), "x"); err == nil {
		t.Error("negating MinInt64 did not overflow")
	}
}
