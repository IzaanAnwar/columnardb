package sql

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// decimalLit is a number written without an exponent, kept exact while
// the parser folds constant arithmetic and made a plan.Const once it is
// used as a value. Folded in float64, 0.06 + 0.01 is 0.06999999999999999
// and would miss every stored 0.07; folded exactly it is the float that
// the literal 0.07 parses to.
type decimalLit struct {
	r *big.Rat
	// isInt marks an int64: a literal without a point that fits, or a
	// sum, difference or product of two of them that still fits.
	isInt bool
}

// literal parses a number token. One with an exponent is a float, as in
// DuckDB, so it never folds exactly.
func literal(text string) (any, error) {
	if strings.ContainsAny(text, "eE") {
		return number(text)
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok {
		return nil, fmt.Errorf("sql: bad number %q", text)
	}
	if f, _ := r.Float64(); math.IsInf(f, 0) {
		return nil, fmt.Errorf("sql: bad number %q", text)
	}
	_, err := strconv.ParseInt(text, 10, 64)
	return decimalLit{r: r, isInt: err == nil}, nil
}

func (d decimalLit) constant() plan.Const {
	if d.isInt {
		return plan.Const{Value: d.r.Num().Int64()}
	}
	f, _ := d.r.Float64()
	return plan.Const{Value: f}
}

func (d decimalLit) neg() (decimalLit, error) {
	r := new(big.Rat).Neg(d.r)
	if d.isInt && !r.Num().IsInt64() {
		return decimalLit{}, fmt.Errorf("sql: -(%s) overflows int64", d.r.RatString())
	}
	return decimalLit{r: r, isInt: d.isInt}, nil
}

// foldDecimal folds x op y when the result is exact: + - and * of
// decimals. Division is left to run in float64, as DuckDB divides
// decimals; integer overflow is left to the engine's own error.
func foldDecimal(op plan.ArithOp, x, y decimalLit) (decimalLit, bool) {
	r := new(big.Rat)
	switch op {
	case plan.ArithAdd:
		r.Add(x.r, y.r)
	case plan.ArithSub:
		r.Sub(x.r, y.r)
	case plan.ArithMul:
		r.Mul(x.r, y.r)
	default:
		return decimalLit{}, false
	}
	isInt := x.isInt && y.isInt
	if isInt && !r.Num().IsInt64() {
		return decimalLit{}, false
	}
	return decimalLit{r: r, isInt: isInt}, true
}

// interval is an INTERVAL literal. It exists only while parsing: adding it
// to or subtracting it from a date constant folds to a date.
type interval struct{ months, days int }

var intervalUnits = map[string]interval{
	"day": {days: 1}, "days": {days: 1}, "week": {days: 7}, "weeks": {days: 7},
	"month": {months: 1}, "months": {months: 1}, "year": {months: 12}, "years": {months: 12},
}

// maxIntervalAmount bounds an INTERVAL's amount: more days than that
// leave the years 1 to 9999 from any date in them, and a bound this far
// below the int range keeps the amount times its unit exact.
const maxIntervalAmount = 10_000 * 366

// intervalLit parses the rest of INTERVAL 'n' unit [(precision)] or
// INTERVAL 'n unit'.
func (p *sqlParser) intervalLit() (interval, error) {
	t := p.next()
	if t.kind != tokString {
		return interval{}, p.errorf("INTERVAL needs a quoted amount such as '90'")
	}
	amount, unit, hasUnit := strings.Cut(strings.TrimSpace(t.text), " ")
	if !hasUnit {
		u := p.peek()
		if u.kind != tokIdent && u.kind != tokKeyword {
			return interval{}, p.errorf("INTERVAL needs a unit such as day")
		}
		p.i++
		unit = u.text
		if p.acceptSymbol("(") {
			if n := p.next(); n.kind != tokNumber || !p.acceptSymbol(")") {
				return interval{}, p.errorf("expected a precision such as (3)")
			}
		}
	}
	n, err := strconv.Atoi(amount)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return interval{}, fmt.Errorf("sql: bad INTERVAL %q", t.text)
	}
	if err != nil || n > maxIntervalAmount || n < -maxIntervalAmount {
		return interval{}, fmt.Errorf("sql: INTERVAL %q is out of range", t.text)
	}
	u, ok := intervalUnits[strings.ToLower(strings.TrimSpace(unit))]
	if !ok {
		return interval{}, fmt.Errorf("sql: unknown INTERVAL unit %q; use day, week, month or year", unit)
	}
	return interval{months: n * u.months, days: n * u.days}, nil
}

var errIntervalUse = fmt.Errorf("sql: INTERVAL can only be added to or subtracted from a date constant")

// foldInterval folds date ± interval and interval + date.
func foldInterval(op plan.ArithOp, l, r any) (any, error) {
	iv, isInterval := r.(interval)
	date, isDate := timeConst(l)
	if !isInterval {
		iv, isInterval = l.(interval)
		date, isDate = timeConst(r)
		isDate = isDate && op == plan.ArithAdd
	}
	if !isInterval || !isDate || (op != plan.ArithAdd && op != plan.ArithSub) {
		return nil, errIntervalUse
	}
	if op == plan.ArithSub {
		iv = interval{months: -iv.months, days: -iv.days}
	}
	t := addInterval(date, iv)
	if y := t.Year(); y < 1 || y > 9999 {
		return nil, fmt.Errorf("sql: date %s with INTERVAL is out of range: years run from 1 to 9999", date.Format(time.DateOnly))
	}
	return plan.Const{Value: t}, nil
}

func timeConst(v any) (time.Time, bool) {
	c, ok := v.(plan.Const)
	if !ok {
		return time.Time{}, false
	}
	t, ok := c.Value.(time.Time)
	return t, ok
}

// addInterval adds the months first, keeping the day unless the month is
// shorter (January 31 + 1 month is February 28 or 29), then the days, as
// DuckDB and PostgreSQL do.
func addInterval(t time.Time, iv interval) time.Time {
	y, m, d := t.Date()
	months := int(m) - 1 + iv.months
	y += months / 12
	if months %= 12; months < 0 {
		months += 12
		y--
	}
	m = time.Month(months + 1)
	d = min(d, time.Date(y, m+1, 0, 0, 0, 0, 0, time.UTC).Day())
	return time.Date(y, m, d+iv.days, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
}

func parseDate(s string) (plan.Const, error) {
	d, err := time.Parse(time.DateOnly, s)
	if err != nil {
		return plan.Const{}, fmt.Errorf("sql: bad date %q; write yyyy-mm-dd", s)
	}
	return plan.Const{Value: d}, nil
}

// castExpr parses the rest of CAST(x AS DATE). Only constants cast: TPC-H
// writes its dates as CAST('1998-09-02' AS date).
func (p *sqlParser) castExpr() (plan.Scalar, error) {
	t, err := p.additive()
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("AS"); err != nil {
		return nil, err
	}
	if !p.acceptWord("date") {
		return nil, p.errorf("CAST supports only AS DATE")
	}
	if err := p.expectSymbol(")"); err != nil {
		return nil, err
	}
	if c, ok := t.(plan.Const); ok {
		switch v := c.Value.(type) {
		case string:
			return parseDate(v)
		case time.Time:
			return plan.Const{Value: v.Truncate(24 * time.Hour)}, nil
		}
	}
	return nil, fmt.Errorf("sql: CAST(... AS DATE) needs a string or date constant")
}
