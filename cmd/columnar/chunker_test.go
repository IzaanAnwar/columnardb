package main

import (
	"errors"
	"io"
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
	c := newChunker(io.MultiReader(strings.NewReader("bad\n"), iotest.ErrReader(errIO)), scanLines, 2)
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

// A record far larger than a read must cost work linear in its size: no
// rescanning of everything pending after each short read, and no copy of
// the buffer on each one.
func TestChunker_LongRecordThroughShortReads(t *testing.T) {
	t.Parallel()
	line := `{"s":"` + strings.Repeat("x", 16<<20) + "\"}\n"
	c := newChunker(shortReader{strings.NewReader(line), 4 << 10}, scanLines, 2)
	start := time.Now()
	ch, err := c.next(chunkRows)
	if err != nil || ch.rows != 1 || len(ch.data) != len(line) {
		t.Fatalf("got %d rows in %d bytes, error %v; want the one %d-byte line", ch.rows, len(ch.data), err, len(line))
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("reading a %d-byte line 4 KiB at a time took %s", len(line), d)
	}
}
