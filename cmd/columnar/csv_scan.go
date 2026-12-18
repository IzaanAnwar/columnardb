package main

import "bytes"

// csvScanner returns a recordScanner for RFC 4180 input. A quote opens a
// quoted field only at the start of a field, and inside one a quote is
// closing only before a delimiter or line end; this matches the parser in
// lenient mode, so a newline inside quotes is never taken for a record
// end. Blank lines are not records, as encoding/csv skips them.
//
// Scanning jumps from quote to quote and from line end to line end with
// bytes.IndexByte, so input without quotes costs one search per record.
func csvScanner(comma byte) recordScanner {
	return func(buf []byte, want int, atEOF bool) (end, records int) {
		start, pos := 0, 0
		quote, nl := nextIndex(buf, 0, '"'), -1
		for records < want {
			if quote < pos {
				quote = nextIndex(buf, pos, '"')
			}
			if nl < pos {
				nl = nextIndex(buf, pos, '\n')
			}
			if nl < quote {
				if !isEmptyLine(buf[start:nl]) {
					records++
				}
				start, pos = nl+1, nl+1
				continue
			}
			if quote == len(buf) {
				break
			}
			if quote > start && buf[quote-1] != comma {
				pos = quote + 1
				continue
			}
			after, ok := skipQuoted(buf, quote+1, comma, atEOF)
			if !ok {
				pos = len(buf)
				break
			}
			pos = after
		}
		if records < want && atEOF {
			if start < len(buf) && !isEmptyLine(buf[start:]) {
				records++
			}
			start = len(buf)
		}
		return start, records
	}
}

// nextIndex is bytes.IndexByte from pos that reports a miss as len(buf).
func nextIndex(buf []byte, pos int, c byte) int {
	if i := bytes.IndexByte(buf[pos:], c); i >= 0 {
		return pos + i
	}
	return len(buf)
}

// skipQuoted returns the offset just past the closing quote of a quoted
// field whose content starts at i, or false when buf ends first.
func skipQuoted(buf []byte, i int, comma byte, atEOF bool) (int, bool) {
	for {
		q := bytes.IndexByte(buf[i:], '"')
		if q < 0 {
			return 0, false
		}
		q += i
		if q+1 == len(buf) {
			return q + 1, atEOF
		}
		switch buf[q+1] {
		case '"':
			i = q + 2
		case comma, '\n':
			return q + 1, true
		case '\r':
			if q+2 == len(buf) {
				return q + 1, atEOF
			}
			if buf[q+2] == '\n' {
				return q + 1, true
			}
			i = q + 1
		default:
			i = q + 1
		}
	}
}

func isEmptyLine(b []byte) bool {
	return len(b) == 0 || len(b) == 1 && b[0] == '\r'
}
