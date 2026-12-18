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

const (
	minBufferBytes = 256 << 10
	// maxReadBytes caps a read and the buffers kept for reuse. Reads grow
	// to it so records from a file arrive in batches large enough to cut
	// whole chunks from; only a record longer than it needs a larger buffer.
	maxReadBytes = 4 << 20
)

// chunker cuts a stream into chunks of whole records. Reading and finding
// record boundaries is all it does, so one chunker keeps many parsers busy.
//
// Chunks are slices of the read buffer, so a cut copies nothing. When the
// buffer fills, the bytes not yet handed out move to its front if no chunk
// still holds it, or else to another buffer. A buffer is reused once every
// chunk cut from it is released.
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
	readErr error
	line    int
}

func newChunker(r io.Reader, scan recordScanner) *chunker {
	return &chunker{r: r, scan: scan, line: 1, free: make(chan *buffer, inflightChunks()+1)}
}

// next returns the next chunk of up to want records, or io.EOF. It never
// reads while it holds complete records, since a read may wait on a pipe:
// it cuts whatever records the last read completed, even fewer than want.
// After a read error the records read before it come first.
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
		case c.rows > 0:
			return c.cut(), nil
		case c.isEOF:
			return chunk{}, io.EOF
		case c.readErr != nil:
			return chunk{}, c.readErr
		}
		c.dropBlankLines()
		c.readErr = c.fill()
	}
}

func (c *chunker) cut() chunk {
	out := chunk{data: c.buf[c.start:c.end:c.end], line: c.line, rows: c.rows, buf: c.cur}
	c.cur.refs.Add(1)
	c.line += bytes.Count(out.data, []byte{'\n'})
	c.scan.consumed(c.end - c.start)
	c.start, c.rows = c.end, 0
	return out
}

// dropBlankLines discards the blank lines scanned since the last cut,
// counting their lines, so a long run of them does not stay pending and
// grow the buffer. The scanner's next record starts at c.end.
func (c *chunker) dropBlankLines() {
	c.line += bytes.Count(c.buf[c.start:c.end], []byte{'\n'})
	c.scan.consumed(c.end - c.start)
	c.start = c.end
}

func (c *chunker) fill() error {
	if len(c.buf) == cap(c.buf) {
		c.makeRoom()
	}
	// One Read, not ReadFull: a pipe's records are cut as they arrive
	// instead of waiting for a buffer's worth.
	free := c.buf[len(c.buf):min(cap(c.buf), len(c.buf)+maxReadBytes)]
	n, err := c.r.Read(free)
	c.buf = c.buf[:len(c.buf)+n]
	if errors.Is(err, io.EOF) {
		c.isEOF = true
		return nil
	}
	return err
}

// makeRoom moves the bytes not handed out to the front of a buffer with
// free space: the current one when no chunk holds it and it is the right
// size, or else another.
func (c *chunker) makeRoom() {
	pending := c.buf[c.start:]
	size := nextBufferSize(cap(c.buf), len(pending))
	if c.cur != nil && c.cur.refs.Load() == 1 && size <= cap(c.buf) && cap(c.buf) <= maxReadBytes {
		c.buf = c.buf[:copy(c.buf, pending)]
	} else {
		next := c.buffer(size)
		next.data = append(next.data, pending...)
		if c.cur != nil {
			c.unref(c.cur)
		}
		c.cur, c.buf = next, next.data
	}
	c.end, c.start = c.end-c.start, 0
}

// nextBufferSize doubles reads up to maxReadBytes, and leaves at least as
// much free space as is pending, so a long record is copied only a
// logarithmic number of times. It is sized by what is pending, not by the
// last buffer, so one long record does not make every later buffer large.
func nextBufferSize(last, pending int) int {
	size := max(minBufferBytes, min(2*last, maxReadBytes))
	for size < 2*pending {
		size *= 2
	}
	return size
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

// unref drops a hold on b. Only buffers of the usual size are kept for
// reuse; one grown for a long record goes to the garbage collector.
func (c *chunker) unref(b *buffer) {
	if b.refs.Add(-1) == 0 && cap(b.data) <= maxReadBytes {
		select {
		case c.free <- b:
		default:
		}
	}
}

// skipBOM drops a UTF-8 byte order mark at the start of the input.
func (c *chunker) skipBOM() error {
	bom := []byte("\ufeff")
	// Reading stops once the input cannot start with a mark, so a short
	// first record is not held back waiting for a third byte.
	for len(c.buf) < len(bom) && !c.isEOF && bytes.HasPrefix(bom, c.buf) {
		if err := c.fill(); err != nil {
			return err
		}
	}
	if bytes.HasPrefix(c.buf, bom) {
		c.start, c.end = len(bom), len(bom)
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
