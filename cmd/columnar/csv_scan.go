package main

import "bytes"

// csvScanner finds RFC 4180 record ends. A quote opens a quoted field only
// at the start of a field, and inside one a quote is closing only before a
// delimiter or line end; this matches the parser in lenient mode, so a
// newline inside quotes is never taken for a record end. Blank lines are
// not records, as encoding/csv skips them.
//
// Scanning jumps from quote to quote and from line end to line end with
// bytes.IndexByte, and resumes where it stopped when more input arrives.
type csvScanner struct {
	comma         byte
	recStart, pos int
	isQuoted      bool // pos is inside a quoted field
	quote, nl     finder
}

func newCSVScanner(comma byte) *csvScanner {
	return &csvScanner{comma: comma, quote: finder{c: '"', at: -1}, nl: finder{c: '\n', at: -1}}
}

func (s *csvScanner) next(buf []byte, atEOF bool) (int, bool, bool) {
	for {
		if s.isQuoted {
			if !s.skipQuoted(buf, atEOF) {
				break
			}
			continue
		}
		quote, nl := s.quote.find(buf, s.pos), s.nl.find(buf, s.pos)
		if nl < quote {
			isRecord := !isEmptyLine(buf[s.recStart:nl])
			s.recStart, s.pos = nl+1, nl+1
			return nl + 1, isRecord, true
		}
		if quote == len(buf) {
			s.pos = len(buf)
			break
		}
		s.pos = quote + 1
		s.isQuoted = quote == s.recStart || buf[quote-1] == s.comma
	}
	if !atEOF || s.recStart == len(buf) {
		return 0, false, false
	}
	isRecord := !isEmptyLine(buf[s.recStart:])
	s.recStart, s.pos, s.isQuoted = len(buf), len(buf), false
	return len(buf), isRecord, true
}

// skipQuoted moves pos past the closing quote of the quoted field it is
// in, or reports false when buf ends first; pos then marks where to
// resume.
func (s *csvScanner) skipQuoted(buf []byte, atEOF bool) bool {
	for {
		q := s.quote.find(buf, s.pos)
		if q == len(buf) {
			s.pos = len(buf)
			return false
		}
		next := byte(0)
		switch {
		case q+1 < len(buf):
			next = buf[q+1]
		case !atEOF:
			s.pos = q
			return false
		}
		switch {
		case next == '"':
			s.pos = q + 2
			continue
		case next == '\r' && q+2 == len(buf) && !atEOF:
			s.pos = q
			return false
		case q+1 == len(buf), next == s.comma, next == '\n',
			next == '\r' && (q+2 == len(buf) || buf[q+2] == '\n'):
			s.pos, s.isQuoted = q+1, false
			return true
		}
		s.pos = q + 1
	}
}

func (s *csvScanner) consumed(n int) {
	s.recStart -= n
	s.pos -= n
	s.quote.consumed(n)
	s.nl.consumed(n)
}

// finder remembers how far a search for c got, so a search that reached
// the end of the buffer resumes there once more input arrives.
type finder struct {
	c    byte
	at   int // offset of the last c found, or -1
	from int // no c in buf[from:] at the last search when at < from
}

// find returns the offset of the first c at or after pos, or len(buf).
func (f *finder) find(buf []byte, pos int) int {
	if f.at >= pos {
		return f.at
	}
	f.from = max(f.from, pos)
	if i := bytes.IndexByte(buf[f.from:], f.c); i >= 0 {
		f.at = f.from + i
		return f.at
	}
	f.at, f.from = -1, len(buf)
	return len(buf)
}

func (f *finder) consumed(n int) {
	if f.at >= 0 {
		f.at -= n
	}
	f.from = max(f.from-n, 0)
}

func isEmptyLine(b []byte) bool {
	return len(b) == 0 || len(b) == 1 && b[0] == '\r'
}
