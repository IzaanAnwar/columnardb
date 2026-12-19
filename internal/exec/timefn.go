package exec

import (
	"fmt"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// EXTRACT and DATE_TRUNC follow DuckDB on timestamps, which are
// milliseconds since the Unix epoch in UTC: the proleptic Gregorian
// calendar, with a year 0, and every unit rounded down, also before 1970.

type timeUnit uint8

const (
	unitSecond timeUnit = iota
	unitMinute
	unitHour
	unitDay
	unitMonth
	unitYear
	timeUnitCount
)

var timeUnitNames = [...]string{"second", "minute", "hour", "day", "month", "year"}

func (u timeUnit) String() string { return timeUnitNames[u] }

func parseTimeUnit(fn, name string) (timeUnit, error) {
	for u, n := range timeUnitNames {
		if n == name {
			return timeUnit(u), nil
		}
	}
	return 0, fmt.Errorf("%s(%q) is not supported yet: use second, minute, hour, day, month or year", fn, name)
}

const (
	msPerSecond = 1000
	msPerMinute = 60 * msPerSecond
	msPerHour   = 60 * msPerMinute
	msPerDay    = 24 * msPerHour
)

// unitMillis is the length of the units that have one.
var unitMillis = [...]int64{unitSecond: msPerSecond, unitMinute: msPerMinute, unitHour: msPerHour, unitDay: msPerDay}

func floorMod(a, b int64) int64 {
	m := a % b
	if m < 0 {
		m += b
	}
	return m
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b < 0 {
		q--
	}
	return q
}

// civil returns the date of days since 1970-01-01 (Howard Hinnant's
// days_from_civil, inverted).
func civil(days int64) (y, m, d int64) {
	z := days + 719468
	era := floorDiv(z, 146097)
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = doy - (153*mp+2)/5 + 1
	m = mp + 3
	if m > 12 {
		m -= 12
	}
	y = yoe + era*400
	if m <= 2 {
		y++
	}
	return y, m, d
}

// daysFromCivil returns the days since 1970-01-01 of a date.
func daysFromCivil(y, m, d int64) int64 {
	if m <= 2 {
		y--
	}
	era := floorDiv(y, 400)
	yoe := y - era*400
	mp := (m + 9) % 12
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

// extractTime sets out[i] to field u of timestamp in[i].
func extractTime(u timeUnit, out, in []int64) {
	out = out[:len(in)]
	switch u {
	case unitSecond:
		for i, t := range in {
			out[i] = floorMod(t, msPerMinute) / msPerSecond
		}
	case unitMinute:
		for i, t := range in {
			out[i] = floorMod(t, msPerHour) / msPerMinute
		}
	case unitHour:
		for i, t := range in {
			out[i] = floorMod(t, msPerDay) / msPerHour
		}
	case unitDay:
		for i, t := range in {
			_, _, out[i] = civil(floorDiv(t, msPerDay))
		}
	case unitMonth:
		for i, t := range in {
			_, out[i], _ = civil(floorDiv(t, msPerDay))
		}
	case unitYear:
		for i, t := range in {
			out[i], _, _ = civil(floorDiv(t, msPerDay))
		}
	}
}

// truncTime sets out[i] to timestamp in[i] rounded down to unit u. A
// result below the least timestamp is an error, except where valid, when
// set, marks the row null.
func truncTime(u timeUnit, out, in []int64, valid bitset.Bits) error {
	out = out[:len(in)]
	if u <= unitDay {
		step := unitMillis[u]
		wrapped := false
		for i, t := range in {
			r := t - floorMod(t, step)
			wrapped = wrapped || r > t
			out[i] = r
		}
		return truncOverflow(u, out, in, valid, wrapped)
	}
	wrapped := false
	for i, t := range in {
		y, m, _ := civil(floorDiv(t, msPerDay))
		if u == unitYear {
			m = 1
		}
		days := daysFromCivil(y, m, 1)
		wrapped = wrapped || days < math.MinInt64/msPerDay
		out[i] = days * msPerDay
	}
	return truncOverflow(u, out, in, valid, wrapped)
}

// truncOverflow, once a batch is known to have a result that left int64,
// fails if a valid row has one and zeroes those of null rows.
func truncOverflow(u timeUnit, out, in []int64, valid bitset.Bits, wrapped bool) error {
	if !wrapped {
		return nil
	}
	for i, t := range in {
		if truncFits(u, t) {
			continue
		}
		if valid == nil || valid.Get(i) {
			return fmt.Errorf("date_trunc('%s', ...) %w", u, errOverflow)
		}
		out[i] = 0
	}
	return nil
}

// truncFits reports whether timestamp t rounded down to unit u is a
// timestamp.
func truncFits(u timeUnit, t int64) bool {
	if u <= unitDay {
		return t-floorMod(t, unitMillis[u]) <= t
	}
	y, m, _ := civil(floorDiv(t, msPerDay))
	if u == unitYear {
		m = 1
	}
	return daysFromCivil(y, m, 1) >= math.MinInt64/msPerDay
}

// span is the closed interval [lo, hi].
type span struct{ lo, hi int64 }

// extractRange bounds field u over the timestamps in r.
func extractRange(u timeUnit, r span) span {
	switch u {
	case unitSecond, unitMinute:
		return span{0, 59}
	case unitHour:
		return span{0, 23}
	case unitDay:
		return span{1, 31}
	case unitMonth:
		return span{1, 12}
	}
	lo, _, _ := civil(floorDiv(r.lo, msPerDay))
	hi, _, _ := civil(floorDiv(r.hi, msPerDay))
	return span{lo, hi}
}

// truncRange bounds date_trunc to unit u over the timestamps in r, as
// rounding down is monotone, and reports false when r.lo has no result.
func truncRange(u timeUnit, r span) (span, bool) {
	if !truncFits(u, r.lo) {
		return span{}, false
	}
	var out [2]int64
	_ = truncTime(u, out[:], []int64{r.lo, r.hi}, nil)
	return span{out[0], out[1]}, true
}

// evalTimeCall applies extract or date_trunc to the timestamps of v;
// isNull says that v is null whatever the data.
func evalTimeCall(fn callFn, u timeUnit, v *vector.Vector, isNull bool, name string) (*vector.Vector, error) {
	if v.Type != schema.TypeTimestamp && !isNull {
		return nil, fmt.Errorf("%s: needs a timestamp, not a %s value", name, v.Type)
	}
	out := &vector.Vector{Type: schema.TypeInt64, N: v.N, Ints: make([]int64, v.N), Valid: v.Valid}
	if fn == fnTrunc {
		out.Type = schema.TypeTimestamp
	}
	switch {
	case isNull:
		return out, nil
	case fn == fnExtract:
		extractTime(u, out.Ints, v.Ints[:v.N])
	default:
		if err := truncTime(u, out.Ints, v.Ints[:v.N], v.Valid); err != nil {
			return nil, err
		}
	}
	zeroNulls(out)
	return out, nil
}
