package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

// An import must stop when its context ends or a chunk fails, even while
// the splitter waits on input that never ends, such as an open pipe.
func TestForEachChunk_StopsWhileReadBlocks(t *testing.T) {
	t.Parallel()
	errBad := errors.New("bad chunk")
	tests := []struct {
		name    string
		input   string
		cancel  bool
		wantErr error
	}{
		{name: "canceled", input: "x", cancel: true, wantErr: context.Canceled},
		{name: "worker error", input: strings.Repeat("x\n", 3*chunkRows+5), wantErr: errBad},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pr, pw := io.Pipe()
			t.Cleanup(func() { _ = pw.Close() })
			written := make(chan struct{})
			go func() {
				_, _ = io.WriteString(pw, tt.input)
				close(written)
			}()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				done <- forEachChunk(ctx, newChunker(pr, &lineScanner{}), 0,
					func(c chunk) (int, error) {
						if c.line > 1 {
							return 0, nil
						}
						<-written
						return 0, errBad
					},
					func(int) error { return nil })
			}()
			if tt.cancel {
				time.Sleep(50 * time.Millisecond)
				cancel()
			}
			select {
			case err := <-done:
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("got %v, want %v", err, tt.wantErr)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("forEachChunk still waits on its input")
			}
		})
	}
}

// However reads fall, no chunk crosses a multiple of chunkRows, so the
// batches an import inserts fill segments exactly.
func TestForEachChunk_ChunksStayOnTheChunkRowsGrid(t *testing.T) {
	t.Parallel()
	input := strings.Repeat("x\n", 5*chunkRows+7)
	tests := []struct {
		name string
		r    io.Reader
	}{
		{"whole", strings.NewReader(input)},
		{"short reads", shortReader{strings.NewReader(input), 1000}},
		{"half reads", iotest.HalfReader(strings.NewReader(input))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rows := 0
			err := forEachChunk(context.Background(), newChunker(tt.r, &lineScanner{}), 0,
				func(c chunk) (chunk, error) { return chunk{line: c.line, rows: c.rows}, nil },
				func(c chunk) error {
					if before := c.line - 1; before%chunkRows+c.rows > chunkRows {
						return fmt.Errorf("a chunk of %d rows after row %d crosses a multiple of %d", c.rows, before, chunkRows)
					}
					rows += c.rows
					return nil
				})
			if err != nil {
				t.Fatal(err)
			}
			if want := 5*chunkRows + 7; rows != want {
				t.Fatalf("got %d rows, want %d", rows, want)
			}
		})
	}
}
