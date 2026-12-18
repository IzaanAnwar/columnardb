package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// cellKind records what the input said a value is. CSV says nothing, so
// any type may fit; JSON's own types narrow the choice.
type cellKind uint8

const (
	kindText cellKind = iota
	kindString
	kindNumber
	kindBool
	kindNested
)

var kindAllows = [...]candidates{
	kindText:   canAll,
	kindString: canTime,
	kindNumber: canInt | canFloat,
	kindBool:   canBool,
	kindNested: 0,
}

type cell struct {
	text   string
	kind   cellKind
	isNull bool
}

type rowReader interface {
	// header returns the column names in input order, or nil when the
	// input has no fixed header.
	header() []string
	// next returns the next row; cells may be reused by the following call.
	next() ([]cell, error)
	line() int
}

// columnNames sanitizes a header and makes repeated names unique.
func columnNames(header []string) []string {
	seen := map[string]int{}
	names := make([]string, len(header))
	for i, h := range header {
		name := sanitizeName(h)
		if n := seen[name]; n > 0 {
			seen[name]++
			name = fmt.Sprintf("%s_%d", name, n+1)
		}
		seen[name]++
		names[i] = name
	}
	return names
}

type delimitedReader struct {
	r     *csv.Reader
	names []string
	cells []cell
}

func newDelimitedReader(r io.Reader, comma rune) (*delimitedReader, error) {
	cr := csv.NewReader(bufio.NewReaderSize(r, 1<<20))
	cr.Comma = comma
	cr.ReuseRecord = true
	if comma == '\t' {
		cr.LazyQuotes = true
	}
	head, err := cr.Read()
	if err == io.EOF {
		return nil, fmt.Errorf("the input is empty")
	}
	if err != nil {
		return nil, err
	}
	if len(head) > 0 {
		head[0] = strings.TrimPrefix(head[0], "\ufeff")
	}
	names := columnNames(head)
	return &delimitedReader{r: cr, names: names, cells: make([]cell, len(names))}, nil
}

func (d *delimitedReader) header() []string { return d.names }

func (d *delimitedReader) line() int {
	l, _ := d.r.FieldPos(0)
	return l
}

func (d *delimitedReader) next() ([]cell, error) {
	rec, err := d.r.Read()
	if err != nil {
		return nil, err
	}
	for i, f := range rec {
		d.cells[i] = cell{text: f, isNull: f == ""}
	}
	return d.cells, nil
}

type jsonlReader struct {
	sc     *bufio.Scanner
	n      int
	index  map[string]int
	names  []string
	cells  []cell
	values map[string]any
}

func newJSONLReader(r io.Reader) *jsonlReader {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 256<<20)
	return &jsonlReader{sc: sc}
}

func (j *jsonlReader) header() []string { return nil }

func (j *jsonlReader) line() int { return j.n }

// setColumns fixes the column order rows are returned in.
func (j *jsonlReader) setColumns(names []string) {
	j.names = names
	j.index = make(map[string]int, len(names))
	for i, n := range names {
		j.index[n] = i
	}
	j.cells = make([]cell, len(names))
}

func (j *jsonlReader) object() (map[string]any, error) {
	for j.sc.Scan() {
		j.n++
		line := bytes.TrimSpace(j.sc.Bytes())
		if len(line) == 0 {
			continue
		}
		d := json.NewDecoder(bytes.NewReader(line))
		d.UseNumber()
		clear(j.values)
		if j.values == nil {
			j.values = map[string]any{}
		}
		if err := d.Decode(&j.values); err != nil {
			return nil, fmt.Errorf("line %d: %w", j.n, err)
		}
		return j.values, nil
	}
	if err := j.sc.Err(); err != nil {
		return nil, err
	}
	return nil, io.EOF
}

func (j *jsonlReader) next() ([]cell, error) {
	obj, err := j.object()
	if err != nil {
		return nil, err
	}
	for i := range j.cells {
		j.cells[i] = cell{isNull: true}
	}
	for k, v := range obj {
		i, ok := j.index[sanitizeName(k)]
		if !ok {
			return nil, fmt.Errorf("line %d: field %q is not in the schema", j.n, k)
		}
		j.cells[i] = jsonCell(v)
	}
	return j.cells, nil
}

// observe infers over every object, adding columns as new keys appear.
func (j *jsonlReader) observe(ctx context.Context, sample int, columns func([]string) []*columnGuess) error {
	cols := map[string]*columnGuess{}
	for n := 0; sample <= 0 || n < sample; n++ {
		obj, err := j.object()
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
		for k, v := range obj {
			g, ok := cols[k]
			if !ok {
				g = columns([]string{sanitizeName(k)})[0]
				cols[k] = g
			}
			g.observe(jsonCell(v))
		}
	}
	return nil
}

func jsonCell(v any) cell {
	switch x := v.(type) {
	case nil:
		return cell{isNull: true}
	case string:
		return cell{text: x, kind: kindString}
	case json.Number:
		return cell{text: x.String(), kind: kindNumber}
	case bool:
		return cell{text: strconv.FormatBool(x), kind: kindBool}
	}
	b, _ := json.Marshal(v)
	return cell{text: string(b), kind: kindNested}
}
