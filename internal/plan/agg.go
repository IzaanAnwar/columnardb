package plan

import "fmt"

type AggFunc uint8

const (
	AggUnknown AggFunc = iota
	AggCountAll
	AggCount
	AggSum
	AggAvg
	AggMin
	AggMax
	AggCountDistinct
)

var aggNames = map[AggFunc]string{AggCountAll: "count", AggCount: "count", AggSum: "sum", AggAvg: "avg", AggMin: "min", AggMax: "max"}

// Agg is an aggregate to compute: of Column, or of Arg when that is set.
// Column is empty for AggCountAll.
type Agg struct {
	Fn     AggFunc
	Column string
	Arg    Scalar
	Alias  string
}

// Unaliased identifies what the aggregate computes, whatever its name.
func (a Agg) Unaliased() Agg {
	a.Alias = ""
	return a
}

// Name returns the output column name.
func (a Agg) Name() string {
	switch {
	case a.Alias != "":
		return a.Alias
	case a.Fn == AggCountAll:
		return "count(*)"
	case a.Fn == AggCountDistinct:
		return fmt.Sprintf("count(distinct %s)", a.Column)
	case a.Arg != nil:
		return aggNames[a.Fn] + "(" + Name(a.Arg, nil) + ")"
	}
	return fmt.Sprintf("%s(%s)", aggNames[a.Fn], a.Column)
}
