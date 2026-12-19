package main

import (
	"context"
	"errors"
	"fmt"

	columnardb "github.com/IzaanAnwar/columnardb"
)

// load parses src in parallel and inserts its rows in input order, one
// batch per chunk.
func load(ctx context.Context, db *columnardb.DB, src source) (int64, error) {
	in, err := src.open()
	if err != nil {
		return 0, err
	}
	defer in.close()
	s := db.Schema()
	if err := checkHeader(s, in.header); err != nil {
		return 0, err
	}
	var rows int64
	// Batches are recycled because a reset batch keeps its column sizes,
	// so the next chunk fills it without growing a slice.
	spare := make(chan *columnardb.Batch, inflightChunks()+1)
	err = forEachChunk(ctx, in.chunks, 0, func(c chunk) (*columnardb.Batch, error) {
		var b *columnardb.Batch
		select {
		case b = <-spare:
		default:
			b = db.NewBatch()
		}
		return loadChunk(s, b, in.records(c))
	}, func(b *columnardb.Batch) error {
		if err := db.InsertBatch(b); err != nil {
			return err
		}
		rows += int64(b.Len())
		b.Reset()
		select {
		case spare <- b:
		default:
		}
		return nil
	})
	return rows, err
}

// checkHeader rejects delimited input whose header names a column the
// schema lacks or leaves out one that cannot be null.
func checkHeader(s *columnardb.Schema, header []string) error {
	if header == nil {
		return nil
	}
	present := make(map[int]bool, len(header))
	for _, h := range header {
		c, ok := s.Lookup(h)
		if !ok {
			return fmt.Errorf("column %q is not in the schema", h)
		}
		present[c.Index] = true
	}
	for _, c := range s.Columns {
		if !c.Nullable && !present[c.Index] {
			return fmt.Errorf("column %q is not nullable but the input has no such column", c.Name)
		}
	}
	return nil
}

type target struct {
	name     string
	col      *columnardb.ColumnBuilder
	typ      columnardb.ColumnType
	nullable bool
}

func newTarget(b *columnardb.Batch, c columnardb.Column) target {
	return target{name: c.Name, col: b.Column(c.Name), typ: c.Type, nullable: c.Nullable}
}

var errNotNullable = errors.New("no value, but the column is not nullable")

// chunkLoader fills one batch. Input columns map to schema columns as they
// appear; schema columns no input column maps to get nulls.
type chunkLoader struct {
	schema   *columnardb.Schema
	batch    *columnardb.Batch
	targets  []target
	isMapped []bool
	unmapped []target
}

func loadChunk(s *columnardb.Schema, b *columnardb.Batch, it recordIter) (*columnardb.Batch, error) {
	l := &chunkLoader{schema: s, batch: b, isMapped: make([]bool, len(s.Columns))}
	l.remap()
	for {
		cells, ok, err := it.next()
		if err != nil {
			return nil, err
		}
		if !ok {
			return l.batch, nil
		}
		if err := l.mapColumns(it.columns()); err != nil {
			return nil, fmt.Errorf("line %d: %w", it.line(), err)
		}
		for i, c := range cells {
			if err := appendCell(l.targets[i], c); err != nil {
				return nil, fmt.Errorf("line %d, column %q: %w", it.line(), it.columns()[i], err)
			}
		}
		for _, t := range l.unmapped {
			if !t.nullable {
				return nil, fmt.Errorf("line %d, column %q: %w", it.line(), t.name, errNotNullable)
			}
			t.col.Null(1)
		}
	}
}

func (l *chunkLoader) mapColumns(names []string) error {
	if len(l.targets) == len(names) {
		return nil
	}
	for _, name := range names[len(l.targets):] {
		c, ok := l.schema.Lookup(name)
		if !ok {
			return fmt.Errorf("column %q is not in the schema", name)
		}
		if l.isMapped[c.Index] {
			return fmt.Errorf("column %q appears twice", name)
		}
		l.isMapped[c.Index] = true
		l.targets = append(l.targets, newTarget(l.batch, c))
	}
	l.remap()
	return nil
}

func (l *chunkLoader) remap() {
	l.unmapped = l.unmapped[:0]
	for i, c := range l.schema.Columns {
		if !l.isMapped[i] {
			l.unmapped = append(l.unmapped, newTarget(l.batch, c))
		}
	}
}

// A quoted empty CSV field is an empty string, and no value in a column of
// any other type: tools that quote every field write a missing number as "".
func appendCell(t target, c cell) error {
	if c.isNull || (c.kind == kindText && c.text == "" && t.typ != columnardb.String) {
		if !t.nullable {
			return errNotNullable
		}
		t.col.Null(1)
		return nil
	}
	switch t.typ {
	case columnardb.Int64:
		v, ok := parseInt(c.text)
		if !ok {
			return fmt.Errorf("%q is not an integer", c.text)
		}
		t.col.Int64(v)
	case columnardb.Float64:
		v, err := parseFloat(c.text)
		if err != nil {
			return err
		}
		t.col.Float64(v)
	case columnardb.Bool:
		v, ok := parseBool(c.text)
		if !ok {
			return fmt.Errorf("%q is not a bool", c.text)
		}
		t.col.Bool(v)
	case columnardb.Timestamp:
		ms, err := parseTimestamp(c.text)
		if err != nil {
			return err
		}
		t.col.UnixMilli(ms)
	default:
		t.col.String(c.text)
	}
	return nil
}
