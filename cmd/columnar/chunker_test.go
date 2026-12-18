package main

import (
	"context"
	"errors"
	"io"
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

// A record far larger than a read must cost work linear in its size: no
// rescanning of everything pending after each short read, and no copy of
// the buffer on each one.
func TestChunker_LongRecordThroughShortReads(t *testing.T) {
	t.Parallel()
	line := `{"s":"` + strings.Repeat("x", 16<<20) + "\"}\n"
	c := newChunker(shortReader{strings.NewReader(line), 4 << 10}, &lineScanner{})
	start := time.Now()
	ch, err := c.next(chunkRows)
	if err != nil || ch.rows != 1 || len(ch.data) != len(line) {
		t.Fatalf("got %d rows in %d bytes, error %v; want the one %d-byte line", ch.rows, len(ch.data), err, len(line))
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("reading a %d-byte line 4 KiB at a time took %s", len(line), d)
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
// after more input that may never come.
func TestChunker_CompleteRecordDoesNotWaitForMoreInput(t *testing.T) {
	t.Parallel()
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	r := &scriptedReader{parts: []string{"{ ", "\n"}, done: done}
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
