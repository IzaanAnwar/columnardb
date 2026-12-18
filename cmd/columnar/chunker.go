package main

import (
	"bytes"
	"errors"
	"io"
)

// A recordScanner finds where records end in buf, which starts at a record
// boundary. It returns the offset just past the last of at most want
// complete records and how many records that is. With atEOF set, bytes
// after the last record terminator form a final record and end is
// len(buf) whenever fewer than want records were found.
type recordScanner func(buf []byte, want int, atEOF bool) (end, records int)

// chunk is a run of whole records cut from the input.
type chunk struct {
	data []byte
	line int // line number of the first byte of data, counting from 1
	rows int
}

const minChunkBytes = 256 << 10

// chunker cuts a stream into chunks of whole records. Reading and finding
// record boundaries is all it does, so one chunker keeps many parsers busy.
type chunker struct {
	r       io.Reader
	scan    recordScanner
	pending []byte
	isEOF   bool
	readErr error
	scanned int // len(pending) when a scan last found too few records
	line    int
	estSize int
	free    chan []byte
}

func newChunker(r io.Reader, scan recordScanner, buffers int) *chunker {
	return &chunker{r: r, scan: scan, line: 1, estSize: minChunkBytes, free: make(chan []byte, buffers)}
}

// next returns the next chunk of up to want records, or io.EOF. The chunk's
// data belongs to the caller until it hands it back with release. After a
// read error, the complete records read before it come first, then the
// error.
func (c *chunker) next(want int) (chunk, error) {
	for {
		// Rescanning only once the pending bytes have doubled keeps the
		// scanning of a record longer than many reads linear in its size.
		if c.isEOF || c.readErr != nil || len(c.pending) >= 2*c.scanned {
			end, n := c.scan(c.pending, want, c.isEOF)
			if n == want || c.isEOF {
				if c.isEOF && len(c.pending) == 0 {
					return chunk{}, io.EOF
				}
				return c.cut(end, n), nil
			}
			if c.readErr != nil {
				if n > 0 {
					return c.cut(end, n), nil
				}
				return chunk{}, c.readErr
			}
			c.scanned = len(c.pending)
		}
		c.readErr = c.fill()
	}
}

func (c *chunker) cut(end, rows int) chunk {
	out := chunk{data: c.pending[:end], line: c.line, rows: rows}
	c.scanned = 0
	c.line += bytes.Count(out.data, []byte{'\n'})
	c.estSize = max(minChunkBytes, end+end/8)
	tail := c.pending[end:]
	next := c.buffer(len(tail) + c.estSize)
	c.pending = append(next, tail...)
	return out
}

// fill reads up to about one more chunk's worth of input, doubling the
// buffer when it is too small.
func (c *chunker) fill() error {
	want := max(len(c.pending)+c.estSize/4, c.estSize)
	if want > cap(c.pending) {
		grown := make([]byte, len(c.pending), max(want, 2*cap(c.pending)))
		copy(grown, c.pending)
		c.pending = grown
	}
	// One Read, not ReadFull: a pipe's records are cut as they arrive
	// instead of waiting for a buffer's worth.
	n, err := c.r.Read(c.pending[len(c.pending):want])
	c.pending = c.pending[:len(c.pending)+n]
	if errors.Is(err, io.EOF) {
		c.isEOF = true
		return nil
	}
	return err
}

func (c *chunker) buffer(size int) []byte {
	select {
	case b := <-c.free:
		if cap(b) >= size {
			return b[:0]
		}
	default:
	}
	return make([]byte, 0, size)
}

// release hands a chunk's buffer back for reuse.
func (c *chunker) release(ch chunk) {
	select {
	case c.free <- ch.data[:0]:
	default:
	}
}

// skipBOM drops a UTF-8 byte order mark at the start of the input.
func (c *chunker) skipBOM() error {
	for len(c.pending) < 3 && !c.isEOF {
		if err := c.fill(); err != nil {
			return err
		}
	}
	c.pending = bytes.TrimPrefix(c.pending, []byte("\ufeff"))
	return nil
}

// scanLines treats every line holding more than whitespace as a record.
func scanLines(buf []byte, want int, atEOF bool) (end, records int) {
	pos := 0
	for records < want {
		nl := bytes.IndexByte(buf[pos:], '\n')
		if nl < 0 {
			break
		}
		if !isBlank(buf[pos : pos+nl]) {
			records++
		}
		pos += nl + 1
	}
	if records < want && atEOF {
		if !isBlank(buf[pos:]) {
			records++
		}
		pos = len(buf)
	}
	return pos, records
}

func isBlank(b []byte) bool { return len(bytes.TrimSpace(b)) == 0 }
