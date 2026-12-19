package main

import (
	"errors"
	"fmt"
	"math/bits"
	"strings"
)

var (
	errBareQuote = errors.New(`bare " in a field that is not quoted`)
	errQuote     = errors.New(`extraneous or missing " in a quoted field`)
)

// csvParser splits RFC 4180 records held in a string. Fields are substrings
// of the input, so a record costs no allocation unless a quoted field
// holds an escaped quote or a CRLF line break. Lenient mode, used for TSV,
// takes stray quotes literally as encoding/csv's LazyQuotes does.
type csvParser struct {
	comma   byte
	lenient bool
	fields  []string
	quoted  []bool // quoted[i]: fields[i] was in quotes, so "" is a value
	line    int    // line number of the parse position
	start   int    // line number the last record started on
}

// record parses the record starting at s[pos:] into p.fields and returns
// the offset after it. Blank lines are skipped; ok is false when only
// blank lines remain.
func (p *csvParser) record(s string, pos int) (next int, ok bool, err error) {
	pos = p.skipBlankLines(s, pos)
	if pos == len(s) {
		return pos, false, nil
	}
	p.start = p.line
	p.fields = p.fields[:0]
	p.quoted = p.quoted[:0]
	for {
		var f string
		isQuoted := pos < len(s) && s[pos] == '"'
		if isQuoted {
			f, pos, err = p.quotedField(s, pos+1)
		} else {
			f, pos, err = p.unquoted(s, pos)
		}
		if err != nil {
			return 0, false, err
		}
		p.fields = append(p.fields, f)
		p.quoted = append(p.quoted, isQuoted)
		if pos == len(s) {
			return pos, true, nil
		}
		if s[pos] == '\n' {
			p.line++
			return pos + 1, true, nil
		}
		pos++
	}
}

// skipBlankLines steps over empty lines, and over a lone CR ending the
// input, which encoding/csv drops too.
func (p *csvParser) skipBlankLines(s string, pos int) int {
	for pos < len(s) {
		switch {
		case s[pos] == '\n':
			pos++
		case s[pos] == '\r' && pos+1 == len(s):
			return len(s)
		case s[pos] == '\r' && s[pos+1] == '\n':
			pos += 2
		default:
			return pos
		}
		p.line++
	}
	return pos
}

// unquoted returns the field at s[pos:] and the offset of the delimiter
// or line end after it.
func (p *csvParser) unquoted(s string, pos int) (string, int, error) {
	i := p.fieldEnd(s, pos)
	if i < len(s) && s[i] == '"' {
		return "", 0, p.errorAt(s, pos, i, errBareQuote)
	}
	f := s[pos:i]
	if (i == len(s) || s[i] == '\n') && strings.HasSuffix(f, "\r") {
		f = f[:len(f)-1]
	}
	return f, i, nil
}

const (
	lowBits  = 0x0101010101010101
	highBits = 0x8080808080808080
)

// fieldEnd returns the offset of the first delimiter, line feed or, unless
// lenient, quote at or after pos, or len(s). It tests eight bytes at a
// time, which matters because most fields are a few bytes long and every
// input byte passes through here.
func (p *csvParser) fieldEnd(s string, pos int) int {
	comma := uint64(p.comma) * lowBits
	quote := uint64('"') * lowBits
	if p.lenient {
		quote = comma
	}
	i := pos
	for ; i+8 <= len(s); i += 8 {
		w := uint64(s[i]) | uint64(s[i+1])<<8 | uint64(s[i+2])<<16 | uint64(s[i+3])<<24 |
			uint64(s[i+4])<<32 | uint64(s[i+5])<<40 | uint64(s[i+6])<<48 | uint64(s[i+7])<<56
		if m := zeroBytes(w^comma) | zeroBytes(w^('\n'*lowBits)) | zeroBytes(w^quote); m != 0 {
			return i + bits.TrailingZeros64(m)/8
		}
	}
	for ; i < len(s); i++ {
		if c := s[i]; c == p.comma || c == '\n' || c == '"' && !p.lenient {
			break
		}
	}
	return i
}

// zeroBytes has the high bit set in the lowest zero byte of w, and maybe
// in higher bytes too: a borrow can mark bytes above a zero one, never
// below it, so the lowest mark is exact.
func zeroBytes(w uint64) uint64 { return (w - lowBits) &^ w & highBits }

// quotedField returns the field whose content starts at s[pos:], after its
// opening quote, and the offset just past its closing quote.
func (p *csvParser) quotedField(s string, pos int) (string, int, error) {
	escaped := false
	for i := pos; ; {
		q := strings.IndexByte(s[i:], '"')
		if q < 0 {
			if !p.lenient {
				return "", 0, p.errorAt(s, pos, len(s), errQuote)
			}
			p.line += strings.Count(s[pos:], "\n")
			// Only the input's end can end s in a CR; encoding/csv drops it.
			return p.unescape(strings.TrimSuffix(s[pos:], "\r"), escaped), len(s), nil
		}
		q += i
		end := q + 1
		switch {
		case end < len(s) && s[end] == '"':
			escaped = true
			i = end + 1
			continue
		case end == len(s) || s[end] == p.comma || s[end] == '\n':
		case s[end] == '\r' && (end+1 == len(s) || s[end+1] == '\n'):
			end++
		case p.lenient:
			i = end
			continue
		default:
			return "", 0, p.errorAt(s, pos, q, errQuote)
		}
		p.line += strings.Count(s[pos:q], "\n")
		return p.unescape(s[pos:q], escaped), end, nil
	}
}

// unescape undoes doubled quotes and turns CRLF into LF inside a quoted
// field, as encoding/csv does.
func (p *csvParser) unescape(f string, escaped bool) string {
	if escaped {
		f = strings.ReplaceAll(f, `""`, `"`)
	}
	if strings.Contains(f, "\r\n") {
		f = strings.ReplaceAll(f, "\r\n", "\n")
	}
	return f
}

// parseError places malformed input at its line and column, which can be
// past the line its record starts on when quoted fields span lines.
type parseError struct {
	start, line, column int
	err                 error
}

func (e *parseError) Error() string {
	if e.line == e.start {
		return fmt.Sprintf("line %d, column %d: %v", e.line, e.column, e.err)
	}
	return fmt.Sprintf("line %d, column %d (record from line %d): %v", e.line, e.column, e.start, e.err)
}

func (e *parseError) Unwrap() error { return e.err }

// errorAt reports err at offset at of s; from is an offset of the same
// record at or before it that lies on line p.line.
func (p *csvParser) errorAt(s string, from, at int, err error) error {
	line, column := p.position(s, from, at)
	return &parseError{start: p.start, line: line, column: column, err: err}
}

// position returns the line and column of offset at as encoding/csv counts
// them. Only the end of input differs from plain counting: there a final
// CR is dropped, a trailing line break ends the line it is on rather than
// starting another, and a CRLF counts as one byte. Chunks end on record
// boundaries, so the end of a chunk an error runs into is the input's end.
func (p *csvParser) position(s string, from, at int) (line, column int) {
	end := at // the last byte counted, plus one
	if at == len(s) {
		if end > from && s[end-1] == '\r' {
			end--
		}
		if end > from && s[end-1] == '\n' {
			end--
			if end > from && s[end-1] == '\r' {
				end--
			}
			at = end + 1
		} else {
			at = end
		}
	}
	line = p.line + strings.Count(s[from:end], "\n")
	return line, at - strings.LastIndexByte(s[:end], '\n')
}
