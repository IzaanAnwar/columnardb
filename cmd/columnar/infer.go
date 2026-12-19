package main

import (
	"context"
	"fmt"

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

var kindAllows = [...]candidates{
	kindText:   canAll,
	kindString: canTime,
	kindNumber: canInt | canFloat,
	kindBool:   canBool,
	kindNested: 0,
}

type columnGuess struct {
	can     candidates
	nonNull int64
}

func newGuess() columnGuess { return columnGuess{can: canAll} }

// newGuesses extends cols to n columns with nothing observed yet.
func newGuesses(cols []columnGuess, n int) []columnGuess {
	for len(cols) < n {
		cols = append(cols, newGuess())
	}
	return cols
}

func (g *columnGuess) observe(c cell) {
	if c.isNull || c.kind == kindText && c.text == "" {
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
	isInt := false
	if g.can&canInt != 0 {
		if _, isInt = parseInt(t); !isInt {
			g.can &^= canInt
		}
	}
	// Every int64 is also a finite float, so only non-integers need the
	// float parser.
	if g.can&canFloat != 0 && !isInt {
		if _, err := parseFloat(t); err != nil {
			g.can &^= canFloat
		}
	}
	if g.can&canTime != 0 {
		if _, err := parseTimestamp(t); err != nil {
			g.can &^= canTime
		}
	}
}

func (g *columnGuess) merge(o columnGuess) {
	g.can &= o.can
	g.nonNull += o.nonNull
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

// guesses holds column guesses in the order their names first appear.
type guesses struct {
	names []string
	index map[string]int
	cols  []columnGuess
}

func (gs *guesses) add(names []string, cols []columnGuess) {
	for i, name := range names {
		j, ok := gs.index[name]
		if !ok {
			j = len(gs.names)
			gs.index[name] = j
			gs.names = append(gs.names, name)
			gs.cols = append(gs.cols, newGuess())
		}
		gs.cols[j].merge(cols[i])
	}
}

// inferSchema reads every row (or the first sample rows) of every source.
// Reading everything costs one extra pass but means a value late in the
// input cannot contradict a guess made from its first rows, the classic
// way automatic CSV loading fails halfway through a large import.
func inferSchema(ctx context.Context, srcs []source, sample int) (*columnardb.Schema, error) {
	all := &guesses{index: map[string]int{}}
	for _, src := range srcs {
		if err := inferSource(ctx, src, sample, all); err != nil {
			return nil, fmt.Errorf("%s: %w", src.name, err)
		}
	}
	if len(all.names) == 0 {
		return nil, fmt.Errorf("no columns found in the input")
	}
	s := &columnardb.Schema{Version: 1}
	for i, name := range all.names {
		s.Columns = append(s.Columns, columnardb.Column{Name: name, Type: all.cols[i].columnType(), Nullable: true})
	}
	return s, nil
}

func inferSource(ctx context.Context, src source, sample int, all *guesses) error {
	in, err := src.open()
	if err != nil {
		return err
	}
	defer in.close()
	if in.header != nil {
		all.add(in.header, newGuesses(nil, len(in.header)))
	}
	return forEachChunk(ctx, in.chunks, sample, func(c chunk) (*guesses, error) {
		return guessChunk(in.records(c))
	}, func(g *guesses) error {
		all.add(g.names, g.cols)
		return nil
	})
}

func guessChunk(it recordIter) (*guesses, error) {
	var cols []columnGuess
	for {
		cells, ok, err := it.next()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		cols = newGuesses(cols, len(it.columns()))
		for i, c := range cells {
			cols[i].observe(c)
		}
	}
	return &guesses{names: it.columns(), cols: newGuesses(cols, len(it.columns()))}, nil
}
