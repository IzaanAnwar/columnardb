package main

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// An import must stop when its context ends or a chunk fails, even while
// the splitter waits on input that never ends, such as an open pipe.
func TestForEachChunk_StopsWhileReadBlocks(t *testing.T) {
	t.Parallel()
	errBad := errors.New("bad chunk")
	tests := []struct {
		name    string
		lines   int
		cancel  bool
		wantErr error
	}{
		{name: "canceled", lines: 3, cancel: true, wantErr: context.Canceled},
		{name: "worker error", lines: 3*chunkRows + 5, wantErr: errBad},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pr, pw := io.Pipe()
			t.Cleanup(func() { _ = pw.Close() })
			written := make(chan struct{})
			go func() {
				_, _ = io.WriteString(pw, strings.Repeat("x\n", tt.lines))
				close(written)
			}()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				done <- forEachChunk(ctx, newChunker(pr, scanLines, chunkBuffers()), 0,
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
