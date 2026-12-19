package main

import (
	"fmt"
	"math"
	"strconv"

	columnardb "github.com/IzaanAnwar/columnardb"
)

// The parsers below decide what a column's type is during inference and
// convert its values during the load, so both passes must agree exactly.
// Each has a fast path for the common shape and falls back to strconv or
// columnardb.ParseTime for anything else, which keeps the semantics of the
// slow path while skipping it for nearly every value.

func parseBool(s string) (bool, bool) {
	switch s {
	case "true", "TRUE", "True", "t", "T":
		return true, true
	case "false", "FALSE", "False", "f", "F":
		return false, true
	}
	return false, false
}

func parseInt(s string) (int64, bool) {
	if v, ok := parseSmallInt(s); ok {
		return v, true
	}
	v, err := strconv.ParseInt(s, 10, 64)
	return v, err == nil
}

// parseSmallInt accepts an optional sign and up to 18 digits, which can
// never overflow an int64.
func parseSmallInt(s string) (int64, bool) {
	neg := false
	if len(s) > 0 && (s[0] == '-' || s[0] == '+') {
		neg = s[0] == '-'
		s = s[1:]
	}
	if len(s) == 0 || len(s) > 18 {
		return 0, false
	}
	var v int64
	for i := 0; i < len(s); i++ {
		d := s[i] - '0'
		if d > 9 {
			return 0, false
		}
		v = v*10 + int64(d)
	}
	if neg {
		v = -v
	}
	return v, true
}

func parseFloat(s string) (float64, error) {
	if !mayBeFloat(s) {
		return 0, fmt.Errorf("%q is not a finite number", s)
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("%q is not a finite number", s)
	}
	return v, nil
}

// mayBeFloat rejects, without calling strconv, text that cannot start a
// number strconv.ParseFloat accepts (digits, sign, point, inf or nan).
func mayBeFloat(s string) bool {
	if len(s) == 0 {
		return false
	}
	switch c := s[0]; {
	case c >= '0' && c <= '9', c == '+', c == '-', c == '.':
		return true
	case c == 'i', c == 'I', c == 'n', c == 'N':
		return true
	}
	return false
}

// parseTimestamp returns epoch milliseconds, the precision the store keeps.
func parseTimestamp(s string) (int64, error) {
	if ms, ok := fastTimestamp(s); ok {
		return ms, nil
	}
	if len(s) < 10 || s[0] < '0' || s[0] > '9' {
		return 0, fmt.Errorf("cannot parse %q as a time", s)
	}
	t, err := columnardb.ParseTime(s)
	if err != nil {
		return 0, err
	}
	return t.UnixMilli(), nil
}
