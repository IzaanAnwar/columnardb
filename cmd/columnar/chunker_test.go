package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

// Complete records read before a read error are handed out first, so a
// bad record in them is reported rather than hidden by the read error.
func TestChunker_EmitsRecordsBeforeReadError(t *testing.T) {
	t.Parallel()
	errIO := errors.New("input/output error")
	c := newChunker(io.MultiReader(strings.NewReader("bad\n"), iotest.ErrReader(errIO)), &lineScanner{})
	ch, err := c.next(10)
	if err != nil || string(ch.data) != "bad\n" || ch.rows != 1 {
		t.Fatalf("first chunk %q with %d rows, error %v; want \"bad\\n\" with 1 row", ch.data, ch.rows, err)
	}
	if _, err := c.next(10); !errors.Is(err, errIO) {
		t.Fatalf("second call: got %v, want the read error", err)
	}
}

// shortReader returns at most n bytes per Read, like a pipe.
type shortReader struct {
	r io.Reader
	n int
}

func (s shortReader) Read(p []byte) (int, error) { return s.r.Read(p[:min(len(p), s.n)]) }

// countingScanner is a lineScanner that counts the bytes it examines and,
// from where the buffer it is handed starts, the pending bytes the chunker
// moves to another buffer. It assumes no record is cut while it counts.
type countingScanner struct {
	lineScanner
	examined, moved int
	last            *byte
	lastLen         int
}

func (s *countingScanner) next(buf []byte, atEOF bool) (int, bool, bool) {
	if len(buf) > 0 {
		if s.last != nil && &buf[0] != s.last {
			s.moved += s.lastLen
		}
		s.last, s.lastLen = &buf[0], len(buf)
	}
	s.examined += len(buf) - s.pos
	return s.lineScanner.next(buf, atEOF)
}

// A record far larger than a read must cost work linear in its size: no
// rescanning of everything pending after each short read, and no copy of
// the buffer on each one. The work is counted, not timed, so a slow
// machine cannot fail it.
func TestChunker_LongRecordThroughShortReads(t *testing.T) {
	t.Parallel()
	line := `{"s":"` + strings.Repeat("x", 16<<20) + "\"}\n"
	scan := &countingScanner{}
	c := newChunker(shortReader{strings.NewReader(line), 4 << 10}, scan)
	ch, err := c.next(chunkRows)
	if err != nil || ch.rows != 1 || len(ch.data) != len(line) {
		t.Fatalf("got %d rows in %d bytes, error %v; want the one %d-byte line", ch.rows, len(ch.data), err, len(line))
	}
	t.Logf("examined %d bytes, moved %d bytes, for a %d-byte line", scan.examined, scan.moved, len(line))
	if scan.examined > 2*len(line) || scan.moved > 3*len(line) {
		t.Fatalf("a %d-byte line read 4 KiB at a time: scanned %d bytes and moved %d", len(line), scan.examined, scan.moved)
	}
}

// scriptedReader returns its parts one Read at a time, then blocks until
// the test ends, like a pipe whose writer stays open.
type scriptedReader struct {
	parts []string
	done  <-chan struct{}
}

func (s *scriptedReader) Read(p []byte) (int, error) {
	if len(s.parts) == 0 {
		<-s.done
		return 0, io.EOF
	}
	n := copy(p, s.parts[0])
	s.parts[0] = s.parts[0][n:]
	if s.parts[0] == "" {
		s.parts = s.parts[1:]
	}
	return n, nil
}

// A complete record must be handed out as soon as it has arrived, not
// after more input that may never come, whether or not the read that
// completed it filled the buffer.
func TestChunker_CompleteRecordDoesNotWaitForMoreInput(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		parts []string
	}{
		{"short read", []string{"{ ", "\n"}},
		{"read fills the buffer", []string{"{" + strings.Repeat(" ", minBufferBytes-2), "\n"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			done := make(chan struct{})
			t.Cleanup(func() { close(done) })
			r := &scriptedReader{parts: tt.parts, done: done}
			errc := make(chan error, 1)
			go func() {
				errc <- forEachChunk(context.Background(), newChunker(r, &lineScanner{}), 0,
					func(c chunk) (*guesses, error) { return guessChunk(newJSONLIter(c)) },
					func(*guesses) error { return nil })
			}()
			select {
			case err := <-errc:
				if err == nil || !strings.HasPrefix(err.Error(), "line 1: ") {
					t.Fatalf("got %v, want the syntax error on line 1", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the buffered record is still waiting for more input")
			}
		})
	}
}

var errReadWhileHolding = errors.New("read started while complete records were held back")

// watchedReader serves input in reads of the sizes size picks, and fails a
// read that starts while a record it has delivered was not handed out.
type watchedReader struct {
	input     string
	off       int
	size      func(asked int) int
	delivered int // records served
	handedOut int
}

func (w *watchedReader) Read(p []byte) (int, error) {
	if w.delivered > w.handedOut {
		return 0, errReadWhileHolding
	}
	if w.off == len(w.input) {
		return 0, io.EOF
	}
	n := copy(p[:max(1, min(len(p), w.size(len(p))))], w.input[w.off:])
	w.delivered += strings.Count(w.input[w.off:w.off+n], "\n")
	w.off += n
	return n, nil
}

// The chunker never starts a read, which may block on a pipe, while it
// holds complete records it has not handed out, however reads fall.
func TestChunker_NeverReadsWhileHoldingRecords(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(7, 9))
	var b strings.Builder
	for b.Len() < 12<<20 {
		n := 1 + rng.IntN(200)
		if rng.IntN(500) == 0 {
			n = 1 + rng.IntN(3<<20)
		}
		b.WriteString(strings.Repeat("x", n) + "\n")
	}
	input := b.String()
	tests := []struct {
		name string
		size func(asked int) int
	}{
		{"full reads, like a file", func(asked int) int { return asked }},
		{"4 KiB reads", func(int) int { return 4 << 10 }},
		{"random reads", func(int) int { return 1 + rand.IntN(256<<10) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := &watchedReader{input: input, size: tt.size}
			c := newChunker(r, &lineScanner{})
			for {
				ch, err := c.next(chunkRows)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatalf("after %d of %d bytes: %v", r.off, len(input), err)
				}
				r.handedOut += ch.rows
				c.release(ch)
			}
			if want := strings.Count(input, "\n"); r.handedOut != want {
				t.Fatalf("got %d rows, want %d", r.handedOut, want)
			}
		})
	}
}

// After one long record, buffers return to their usual size: the chunker
// does not keep pooling or replacing buffers sized for that record.
func TestChunker_LongRecordDoesNotPinLargeBuffers(t *testing.T) {
	t.Parallel()
	input := strings.Repeat("x", 12<<20) + "\n" + strings.Repeat("{}\n", 16<<20)
	c := newChunker(shortReader{strings.NewReader(input), 4 << 10}, &lineScanner{})
	rows := 0
	for {
		ch, err := c.next(chunkRows)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		rows += ch.rows
		c.release(ch)
	}
	if want := strings.Count(input, "\n"); rows != want {
		t.Fatalf("got %d rows, want %d", rows, want)
	}
	held := cap(c.cur.data)
	for len(c.free) > 0 {
		held += cap((<-c.free).data)
	}
	if held > 8<<20 {
		t.Fatalf("after the long record the chunker still holds %d MiB of buffers", held>>20)
	}
}

// Rows arriving in short reads after a long wait for one record must not
// make every later chunk copy everything still pending. Not parallel: it
// measures allocation.
func TestChunker_CopiesLinearlyAfterALongRecord(t *testing.T) {
	var b strings.Builder
	long := `{"s":"` + strings.Repeat("x", 1000) + "\"}\n"
	for range chunkRows {
		b.WriteString(long)
	}
	for b.Len() < 32<<20 {
		b.WriteString("{}\n")
	}
	input := b.String()
	c := newChunker(shortReader{strings.NewReader(input), 4 << 10}, &lineScanner{})
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	rows := 0
	for {
		ch, err := c.next(chunkRows)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		rows += ch.rows
	}
	runtime.ReadMemStats(&after)
	if want := strings.Count(input, "\n"); rows != want {
		t.Fatalf("got %d rows, want %d", rows, want)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 4*uint64(len(input)) {
		t.Fatalf("chunking %d bytes allocated %d bytes", len(input), allocated)
	}
}

// Blank lines are not records, but they must not stay pending until one
// arrives: a long run of them would otherwise grow the buffer to its size.
func TestChunker_BlankRunsDoNotGrowTheBuffer(t *testing.T) {
	t.Parallel()
	const blankBytes = 32 << 20
	tests := []struct {
		name     string
		blank    string
		scan     func() recordScanner
		tail     string
		wantRows int
	}{
		{"csv mid-file", "\n", func() recordScanner { return newCSVScanner(',') }, "x\n", 1},
		{"csv at end of input", "\r\n", func() recordScanner { return newCSVScanner(',') }, "", 0},
		{"jsonl mid-file", " \n", func() recordScanner { return &lineScanner{} }, "{}\n", 1},
		{"jsonl at end of input", "\t\n", func() recordScanner { return &lineScanner{} }, "", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			blanks := strings.Repeat(tt.blank, blankBytes/len(tt.blank))
			c := newChunker(strings.NewReader("h\n"+blanks+tt.tail), tt.scan())
			var chunks []chunk
			for {
				ch, err := c.next(chunkRows)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				// A chunk may start with blank lines; its last line holds
				// its last record.
				last := ch.line + bytes.Count(ch.data[:len(ch.data)-1], []byte{'\n'})
				chunks = append(chunks, chunk{line: last, rows: ch.rows})
				c.release(ch)
			}
			if held := cap(c.cur.data); held > 2*maxReadBytes {
				t.Fatalf("a run of %d blank bytes grew the buffer to %d MiB", blankBytes, held>>20)
			}
			if len(chunks) != 1+tt.wantRows || chunks[0].rows != 1 {
				t.Fatalf("got chunks %+v, want the header then %d row(s)", chunks, tt.wantRows)
			}
			if tt.wantRows > 0 {
				if want := 2 + strings.Count(blanks, "\n"); chunks[1].line != want {
					t.Fatalf("the row after the blank run is on line %d, want %d", chunks[1].line, want)
				}
			}
		})
	}
}
