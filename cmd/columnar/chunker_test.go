package main

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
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
