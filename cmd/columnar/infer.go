package main

import (
	"context"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"unicode"

	columnardb "github.com/IzaanAnwar/columnardb"
)

// candidates is the set of types every value seen so far parses as.
type candidates uint8

const (
	canBool candidates = 1 << iota
	canInt
	canFloat
	canTime
	canAll = canBool | canInt | canFloat | canTime
)

type columnGuess struct {
	name    string
	can     candidates
	nonNull int64
}

func (g *columnGuess) observe(c cell) {
	if c.isNull {
		return
	}
	g.nonNull++
	g.can &= kindAllows[c.kind]
	if g.can == 0 {
		return
	}
	t := c.text
	if g.can&canBool != 0 {
		if _, ok := parseBool(t); !ok {
			g.can &^= canBool
		}
	}
	if g.can&canInt != 0 {
		if _, err := strconv.ParseInt(t, 10, 64); err != nil {
			g.can &^= canInt
		}
	}
	if g.can&canFloat != 0 {
		if _, err := parseFloat(t); err != nil {
			g.can &^= canFloat
		}
	}
	if g.can&canTime != 0 {
		if len(t) < 10 || !unicode.IsDigit(rune(t[0])) {
			g.can &^= canTime
		} else if _, err := columnardb.ParseTime(t); err != nil {
			g.can &^= canTime
		}
	}
}

func (g *columnGuess) columnType() columnardb.ColumnType {
	switch {
	case g.nonNull == 0:
		return columnardb.String
	case g.can&canBool != 0:
		return columnardb.Bool
	case g.can&canInt != 0:
		return columnardb.Int64
	case g.can&canFloat != 0:
		return columnardb.Float64
	case g.can&canTime != 0:
		return columnardb.Timestamp
	}
	return columnardb.String
}

// inferSchema reads every row (or the first sample rows) of every source.
// Reading everything costs one extra pass but means a value late in the
// input cannot contradict a guess made from its first rows, the classic
// way automatic CSV loading fails halfway through a large import.
func inferSchema(ctx context.Context, srcs []source, sample int) (*columnardb.Schema, error) {
	var guesses []*columnGuess
	byName := map[string]*columnGuess{}
	for _, src := range srcs {
		r, closer, err := src.open()
		if err != nil {
			return nil, err
		}
		err = observeAll(ctx, r, sample, func(names []string) []*columnGuess {
			cols := make([]*columnGuess, len(names))
			for i, name := range names {
				g, ok := byName[name]
				if !ok {
					g = &columnGuess{name: name, can: canAll}
					byName[name] = g
					guesses = append(guesses, g)
				}
				cols[i] = g
			}
			return cols
		})
		closer.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", src.name, err)
		}
	}
	if len(guesses) == 0 {
		return nil, fmt.Errorf("no columns found in the input")
	}
	s := &columnardb.Schema{Version: 1}
	for _, g := range guesses {
		s.Columns = append(s.Columns, columnardb.Column{Name: g.name, Type: g.columnType(), Nullable: true})
	}
	return s, nil
}

func observeAll(ctx context.Context, r rowReader, sample int, columns func([]string) []*columnGuess) error {
	if jr, ok := r.(*jsonlReader); ok {
		return jr.observe(ctx, sample, columns)
	}
	cols := columns(r.header())
	for n := 0; sample <= 0 || n < sample; n++ {
		cells, err := r.next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if n&0xffff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		for i, c := range cells {
			cols[i].observe(c)
		}
	}
	return nil
}

func parseBool(s string) (bool, bool) {
	switch s {
	case "true", "TRUE", "True", "t", "T":
		return true, true
	case "false", "FALSE", "False", "f", "F":
		return false, true
	}
	return false, false
}

func parseFloat(s string) (float64, error) {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("%q is not a finite number", s)
	}
	return v, nil
}

// sanitizeName turns a header into a valid column name: letters, digits
// and underscores, not starting with a digit.
func sanitizeName(h string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(h) {
		switch {
		case r == '_' || r < unicode.MaxASCII && (unicode.IsLetter(r) || unicode.IsDigit(r)):
			b.WriteRune(r)
		case b.Len() > 0 && !strings.HasSuffix(b.String(), "_"):
			b.WriteByte('_')
		}
	}
	name := strings.TrimRight(b.String(), "_")
	if name == "" {
		name = "col"
	}
	if unicode.IsDigit(rune(name[0])) {
		name = "_" + name
	}
	return name[:min(len(name), 128)]
}
