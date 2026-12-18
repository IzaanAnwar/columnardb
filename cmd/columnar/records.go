package main

import (
	"fmt"
	"strings"
	"unicode"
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

type cell struct {
	text   string
	kind   cellKind
	isNull bool
}

// recordIter walks the records of one chunk. Cells are indexed by column
// in the order columns() lists them; a JSONL chunk adds a column whenever a
// new key appears, and a row's cells may be fewer than the columns so far.
type recordIter interface {
	// next returns the next record's cells, valid until the following
	// call, or false at the end of the chunk.
	next() ([]cell, bool, error)
	columns() []string
	// line is the line the last record returned started on.
	line() int
}

// csvIter reads delimited records. Its fields are substrings of one copy
// of the chunk, which string columns then share instead of allocating a
// string per value.
type csvIter struct {
	p     csvParser
	text  string
	pos   int
	names []string
	cells []cell
}

func newCSVIter(c chunk, names []string, comma byte) *csvIter {
	return &csvIter{
		p:     csvParser{comma: comma, lenient: comma != ',', line: c.line},
		text:  string(c.data),
		names: names,
		cells: make([]cell, len(names)),
	}
}

func (it *csvIter) columns() []string { return it.names }

func (it *csvIter) line() int { return it.p.start }

func (it *csvIter) next() ([]cell, bool, error) {
	next, ok, err := it.p.record(it.text, it.pos)
	if err != nil {
		return nil, false, fmt.Errorf("line %d: %w", it.p.start, err)
	}
	if !ok {
		return nil, false, nil
	}
	it.pos = next
	if len(it.p.fields) != len(it.names) {
		return nil, false, fmt.Errorf("line %d: %d fields, but the header has %d", it.p.start, len(it.p.fields), len(it.names))
	}
	for i, f := range it.p.fields {
		it.cells[i] = cell{text: f, isNull: f == ""}
	}
	return it.cells, true, nil
}

// readHeader reads the first record of delimited input as column names.
func readHeader(c *chunker, comma byte) ([]string, error) {
	if err := c.skipBOM(); err != nil {
		return nil, err
	}
	ch, err := c.next(1)
	if err != nil {
		return nil, err
	}
	defer c.release(ch)
	p := csvParser{comma: comma, lenient: comma != ',', line: 1}
	_, ok, err := p.record(string(ch.data), 0)
	if err != nil {
		return nil, fmt.Errorf("line %d: %w", p.start, err)
	}
	if !ok {
		return nil, fmt.Errorf("the input is empty")
	}
	return columnNames(p.fields), nil
}

// columnNames sanitizes a header and makes repeated names unique.
func columnNames(header []string) []string {
	used := make(map[string]bool, len(header))
	names := make([]string, len(header))
	for i, h := range header {
		base := sanitizeName(h)
		name := base
		for n := 2; used[name]; n++ {
			name = fmt.Sprintf("%s_%d", base[:min(len(base), 120)], n)
		}
		used[name] = true
		names[i] = name
	}
	return names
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
