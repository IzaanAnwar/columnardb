package main

import (
	"bytes"
	"errors"
	"io"
	"sync/atomic"
)

// A recordScanner finds record ends incrementally. buf starts at the first
// byte the chunker has not handed out, which is a record boundary, and only
// grows at its end between calls, so each byte is scanned once.
type recordScanner interface {
	// next returns the offset just past the next complete record, whether
	// it holds a record rather than a blank line, and false when buf holds
	// no further complete record yet. With atEOF set, bytes after the last
	// terminator form a final record.
	next(buf []byte, atEOF bool) (end int, isRecord, ok bool)
	// consumed reports that the first n bytes of buf were handed out.
	consumed(n int)
}

// chunk is a run of whole records cut from the input.
type chunk struct {
	data []byte
	line int // line number of the first byte of data, counting from 1
	rows int
	buf  *buffer
}

// buffer is a read buffer shared by the chunker and the chunks cut from
// it. It is reused once the last of them lets go of it.
type buffer struct {
	data []byte
	refs atomic.Int32
}

const minChunkBytes = 256 << 10

// chunker cuts a stream into chunks of whole records. Reading and finding
// record boundaries is all it does, so one chunker keeps many parsers busy.
//
// Chunks are slices of the read buffer, so a cut copies nothing; when the
// buffer fills, the bytes not yet handed out move to another buffer, at
// least twice as large when they fill over half of the old one. A buffer
// is reused once every chunk cut from it is released.
type chunker struct {
	r       io.Reader
	scan    recordScanner
	cur     *buffer
	buf     []byte // cur.data, as far as it is filled
	free    chan *buffer
	start   int // first byte not handed out
	end     int // just past the last complete record scanned
	rows    int // records in buf[start:end]
	isEOF   bool
	isShort bool // the last read returned less than it asked for
	readErr error
	line    int
	estSize int
}

func newChunker(r io.Reader, scan recordScanner) *chunker {
	return &chunker{r: r, scan: scan, line: 1, estSize: minChunkBytes, free: make(chan *buffer, inflightChunks()+1)}
}

// next returns the next chunk of up to want records, or io.EOF. It cuts
// fewer than want when the last read came up short, since the next one may
// wait on a pipe: records that have arrived are never held back for more
// input. After a read error the records read before it come first.
func (c *chunker) next(want int) (chunk, error) {
	for {
		for c.rows < want {
			end, isRecord, ok := c.scan.next(c.buf[c.start:], c.isEOF)
			if !ok {
				break
			}
			c.end = c.start + end
			if isRecord {
				c.rows++
			}
		}
		switch {
		case c.rows == want, c.rows > 0 && (c.isShort || c.isEOF || c.readErr != nil):
			return c.cut(want), nil
		case c.isEOF:
			return chunk{}, io.EOF
		case c.readErr != nil:
			return chunk{}, c.readErr
		}
		c.readErr = c.fill()
	}
}

func (c *chunker) cut(want int) chunk {
	out := chunk{data: c.buf[c.start:c.end:c.end], line: c.line, rows: c.rows, buf: c.cur}
	c.cur.refs.Add(1)
	c.line += bytes.Count(out.data, []byte{'\n'})
	if c.rows == want {
		c.estSize = max(minChunkBytes, len(out.data)+len(out.data)/8)
	}
	c.scan.consumed(c.end - c.start)
	c.start, c.rows = c.end, 0
	return out
}

func (c *chunker) fill() error {
	if len(c.buf) == cap(c.buf) {
		c.moveToNewBuffer()
	}
	// One Read, not ReadFull: a pipe's records are cut as they arrive
	// instead of waiting for a buffer's worth.
	free := c.buf[len(c.buf):cap(c.buf)]
	n, err := c.r.Read(free)
	c.buf = c.buf[:len(c.buf)+n]
	c.isShort = n < len(free)
	if errors.Is(err, io.EOF) {
		c.isEOF = true
		return nil
	}
	return err
}

// moveToNewBuffer copies the bytes not handed out to the front of another
// buffer; chunks still being parsed may hold the old one.
func (c *chunker) moveToNewBuffer() {
	pending := c.buf[c.start:]
	size := max(cap(c.buf), c.estSize)
	if 2*len(pending) > size {
		size *= 2
	}
	next := c.buffer(size)
	next.data = append(next.data, pending...)
	if c.cur != nil {
		c.unref(c.cur)
	}
	c.cur, c.buf, c.end, c.start = next, next.data, c.end-c.start, 0
}

// buffer returns an empty buffer of at least size bytes, held once.
func (c *chunker) buffer(size int) *buffer {
	select {
	case b := <-c.free:
		if cap(b.data) >= size {
			b.data = b.data[:0]
			b.refs.Store(1)
			return b
		}
	default:
	}
	b := &buffer{data: make([]byte, 0, size)}
	b.refs.Store(1)
	return b
}

// release hands back a chunk's hold on its buffer; its data must not be
// used afterwards.
func (c *chunker) release(ch chunk) { c.unref(ch.buf) }

func (c *chunker) unref(b *buffer) {
	if b.refs.Add(-1) == 0 {
		select {
		case c.free <- b:
		default:
		}
	}
}

// skipBOM drops a UTF-8 byte order mark at the start of the input.
func (c *chunker) skipBOM() error {
	for len(c.buf) < 3 && !c.isEOF {
		if err := c.fill(); err != nil {
			return err
		}
	}
	if bytes.HasPrefix(c.buf, []byte("\ufeff")) {
		c.start, c.end = 3, 3
	}
	return nil
}

// lineScanner treats every line holding more than whitespace as a record.
type lineScanner struct {
	recStart, pos int
}

func (s *lineScanner) next(buf []byte, atEOF bool) (int, bool, bool) {
	end := len(buf)
	if nl := bytes.IndexByte(buf[s.pos:], '\n'); nl >= 0 {
		end = s.pos + nl + 1
	} else if !atEOF || s.recStart == len(buf) {
		s.pos = len(buf)
		return 0, false, false
	}
	isRecord := !isBlank(buf[s.recStart:end])
	s.recStart, s.pos = end, end
	return end, isRecord, true
}

func (s *lineScanner) consumed(n int) { s.recStart, s.pos = s.recStart-n, s.pos-n }

func isBlank(b []byte) bool { return len(bytes.TrimSpace(b)) == 0 }
