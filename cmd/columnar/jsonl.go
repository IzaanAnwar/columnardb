package main

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// jsonlIter reads one JSON object per line. Columns appear in the order
// their keys first appear in the chunk.
type jsonlIter struct {
	data   []byte
	pos    int
	lineAt int // line number of the line at pos
	start  int
	byKey  map[string]int
	byName map[string]int
	names  []string
	cells  []cell
	// setIn and setBy record, per column, the object that last set it and
	// the key it came from, to catch two keys landing in one column.
	objects int
	setIn   []int
	setBy   []string
}

func newJSONLIter(c chunk) *jsonlIter {
	return &jsonlIter{data: c.data, lineAt: c.line, byKey: map[string]int{}, byName: map[string]int{}}
}

func (it *jsonlIter) columns() []string { return it.names }

func (it *jsonlIter) line() int { return it.start }

func (it *jsonlIter) next() ([]cell, bool, error) {
	for it.pos < len(it.data) {
		end := nextIndex(it.data, it.pos, '\n')
		line := bytes.TrimSpace(it.data[it.pos:end])
		it.start = it.lineAt
		it.pos = min(end+1, len(it.data))
		it.lineAt++
		if len(line) == 0 {
			continue
		}
		if err := it.object(line); err != nil {
			return nil, false, fmt.Errorf("line %d: %w", it.start, err)
		}
		return it.cells, true, nil
	}
	return nil, false, nil
}

func (it *jsonlIter) object(line []byte) error {
	for i := range it.cells {
		it.cells[i] = cell{isNull: true}
	}
	it.objects++
	return eachMember(line, func(key string, raw []byte) error {
		c, err := rawCell(raw)
		if err != nil {
			return err
		}
		i := it.column(key)
		if it.setIn[i] == it.objects {
			if it.setBy[i] == key {
				return fmt.Errorf("key %q appears twice", key)
			}
			return fmt.Errorf("keys %q and %q both become column %q", it.setBy[i], key, it.names[i])
		}
		it.setIn[i], it.setBy[i] = it.objects, key
		it.cells[i] = c
		return nil
	})
}

func (it *jsonlIter) column(key string) int {
	if i, ok := it.byKey[key]; ok {
		return i
	}
	name := sanitizeName(key)
	i, ok := it.byName[name]
	if !ok {
		i = len(it.names)
		it.names = append(it.names, name)
		it.cells = append(it.cells, cell{isNull: true})
		it.setIn = append(it.setIn, 0)
		it.setBy = append(it.setBy, "")
		it.byName[name] = i
	}
	it.byKey[key] = i
	return i
}

// rawCell turns a JSON value into a cell. Nested values keep their JSON
// text, compacted, with keys in the order written.
func rawCell(raw []byte) (cell, error) {
	switch raw[0] {
	case 'n':
		return cell{isNull: true}, nil
	case 't', 'f':
		return cell{text: string(raw), kind: kindBool}, nil
	case '"':
		s, err := jsonString(raw)
		if err != nil {
			return cell{}, err
		}
		return cell{text: s, kind: kindString}, nil
	case '{', '[':
		var b bytes.Buffer
		if err := json.Compact(&b, raw); err != nil {
			return cell{}, err
		}
		return cell{text: b.String(), kind: kindNested}, nil
	}
	return cell{text: string(raw), kind: kindNumber}, nil
}

// nextIndex is bytes.IndexByte from pos that reports a miss as len(buf).
func nextIndex(buf []byte, pos int, c byte) int {
	if i := bytes.IndexByte(buf[pos:], c); i >= 0 {
		return pos + i
	}
	return len(buf)
}
