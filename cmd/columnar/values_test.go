package main

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"testing"

	columnardb "github.com/IzaanAnwar/columnardb"
)

// The fast timestamp path must agree with columnardb.ParseTime on every
// input: same value when both accept, and an error whenever ParseTime
// refuses.
func TestParseTimestamp_MatchesParseTime(t *testing.T) {
	t.Parallel()
	inputs := []string{
		"2026-01-01", "2026-12-31", "1969-12-31", "0001-01-01", "9999-12-31", "0000-03-01",
		"2024-02-29", "2023-02-29", "2026-13-01", "2026-00-10", "2026-04-31", "2026-1-01",
		"2026-01-01T00:00:00", "2026-01-01 23:59:59", "2026-01-01T24:00:00", "2026-01-01T12:60:00",
		"2026-01-01T12:00:60", "2026-01-01T00:00:00Z", "2026-01-01T00:00:00.003Z",
		"2026-01-01T00:00:00.1", "2026-01-01T00:00:00.123456789", "2026-01-01T00:00:00.1234567891",
		"2026-01-01T00:00:00.999999999Z", "2026-01-01T00:00:00+05:30", "2026-01-01T00:00:00-08:00",
		"2026-01-01T00:00:00+24:00", "2026-01-01T00:00:00+05:60", "2026-01-01T00:00:00+0530",
		"2026-01-01 00:00:00Z", "2026-01-01 00:00:00+01:00", "2026-01-01 00:00:00.5",
		"2026-01-01t00:00:00Z", "2026-01-01T00:00:00z", "2026-01-01T00:00:00,5", "2026-01-01T00:00:00.",
		"2026-01-01T1:00:00", "1960-06-15T10:20:30.456Z", "1969-12-31T23:59:59.999Z",
		"2026-01-01T00:00:00.123Zjunk", "20260101", "2026/01/01", "", "x", "2026-01-01 ",
	}
	rng := rand.New(rand.NewPCG(7, 9))
	for range 5000 {
		inputs = append(inputs, randomTimestamp(rng))
	}
	for _, s := range inputs {
		want, wantErr := columnardb.ParseTime(s)
		got, err := parseTimestamp(s)
		if (err != nil) != (wantErr != nil) {
			t.Fatalf("%q: error %v, ParseTime error %v", s, err, wantErr)
		}
		if err == nil && got != want.UnixMilli() {
			t.Fatalf("%q: got %d ms, ParseTime gives %d", s, got, want.UnixMilli())
		}
	}
}

func randomTimestamp(rng *rand.Rand) string {
	s := fmt.Sprintf("%04d-%02d-%02d", rng.IntN(10000), rng.IntN(14), rng.IntN(33))
	if rng.IntN(4) == 0 {
		return s
	}
	sep := "T"
	if rng.IntN(2) == 0 {
		sep = " "
	}
	s += fmt.Sprintf("%s%02d:%02d:%02d", sep, rng.IntN(26), rng.IntN(62), rng.IntN(62))
	if rng.IntN(2) == 0 {
		s += "." + fmt.Sprintf("%09d", rng.IntN(1_000_000_000))[:1+rng.IntN(9)]
	}
	switch rng.IntN(3) {
	case 0:
		s += "Z"
	case 1:
		s += fmt.Sprintf("%c%02d:%02d", "+-"[rng.IntN(2)], rng.IntN(26), rng.IntN(62))
	}
	return s
}

func TestParseInt(t *testing.T) {
	t.Parallel()
	tests := []string{
		"0", "-0", "+7", "42", "-42", "123456789012345678", "9223372036854775807",
		"-9223372036854775808", "9223372036854775808", "1_000", "0x10", "", "-", "+", " 1", "1.0", "1e3",
	}
	for _, s := range tests {
		t.Run(s, func(t *testing.T) {
			t.Parallel()
			want, err := strconv.ParseInt(s, 10, 64)
			got, ok := parseInt(s)
			if ok != (err == nil) || ok && got != want {
				t.Fatalf("parseInt(%q) = %d, %v; strconv gives %d, %v", s, got, ok, want, err)
			}
		})
	}
}

func TestParseFloat(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in   string
		want float64
		ok   bool
	}{
		{"1.5", 1.5, true},
		{"-0.25", -0.25, true},
		{".5", 0.5, true},
		{"1e3", 1000, true},
		{"42", 42, true},
		{"NaN", 0, false},
		{"inf", 0, false},
		{"-Infinity", 0, false},
		{"1e400", 0, false},
		{"abc", 0, false},
		{"", 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			t.Parallel()
			got, err := parseFloat(tt.in)
			if (err == nil) != tt.ok || tt.ok && got != tt.want {
				t.Fatalf("parseFloat(%q) = %v, %v; want %v, ok %v", tt.in, got, err, tt.want, tt.ok)
			}
		})
	}
}

func TestFormatValue(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in   any
		want string
	}{
		{5682153.71, "5682153.71"},
		{0.0, "0"},
		{-1.5, "-1.5"},
		{1e-6, "0.000001"},
		{1e-7, "1e-07"},
		{123456789012345.6, "123456789012345.6"},
		{1e15, "1e+15"},
		{-2.5e20, "-2.5e+20"},
		{int64(7), "7"},
		{nil, "NULL"},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			t.Parallel()
			if got := formatValue(tt.in); got != tt.want {
				t.Fatalf("formatValue(%v) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}
