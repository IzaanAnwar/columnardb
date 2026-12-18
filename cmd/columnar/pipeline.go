package main

import (
	"context"
	"errors"
	"io"
	"runtime"
	"sync"
)

// chunkRows is the number of records per chunk. It divides the default
// segment size, so batches fill segments exactly and none is left with a
// small remainder.
const chunkRows = 1 << 14

// chunkBuffers is how many chunk buffers the chunker keeps for reuse: one
// per chunk that can be in flight.
func chunkBuffers() int { return 2*runtime.GOMAXPROCS(0) + 1 }

type result[R any] struct {
	done chan struct{}
	val  R
	err  error
}

// forEachChunk cuts the input into chunks of chunkRows records, runs work
// on them in parallel and passes the results to consume one at a time, in
// input order. It stops after limit records when limit is positive. The
// first error in input order wins, so a bad record is reported the same
// way however the work was scheduled.
func forEachChunk[R any](ctx context.Context, c *chunker, limit int, work func(chunk) (R, error), consume func(R) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	workers := runtime.GOMAXPROCS(0)
	inflight := make(chan struct{}, chunkBuffers()-1)
	order := make(chan *result[R], 2*workers)
	jobs := make(chan func())
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for {
				select {
				case job, ok := <-jobs:
					if !ok {
						return
					}
					job()
				case <-ctx.Done():
					return
				}
			}
		})
	}
	// The splitter is not waited for: it may be blocked reading input that
	// only closing the source ends, which the caller does after we return.
	go func() {
		defer close(order)
		defer close(jobs)
		split(ctx, c, limit, inflight, func(ch chunk, err error) bool {
			r := &result[R]{done: make(chan struct{})}
			select {
			case order <- r:
			case <-ctx.Done():
				return false
			}
			if err != nil {
				r.err = err
				close(r.done)
				return false
			}
			job := func() {
				defer close(r.done)
				r.val, r.err = work(ch)
				c.release(ch)
			}
			select {
			case jobs <- job:
				return true
			case <-ctx.Done():
				return false
			}
		})
	}()
	err := drain(ctx, order, inflight, consume)
	cancel()
	wg.Wait()
	return err
}

// split feeds chunks to emit until the input or the limit runs out, or
// emit declines. Each chunk takes an inflight slot, which drain frees.
func split(ctx context.Context, c *chunker, limit int, inflight chan struct{}, emit func(chunk, error) bool) {
	for left := limit; limit <= 0 || left > 0; {
		select {
		case inflight <- struct{}{}:
		case <-ctx.Done():
			return
		}
		want := chunkRows
		if limit > 0 {
			want = min(want, left)
		}
		ch, err := c.next(want)
		if errors.Is(err, io.EOF) {
			return
		}
		if !emit(ch, err) {
			return
		}
		left -= ch.rows
	}
}

func drain[R any](ctx context.Context, order <-chan *result[R], inflight <-chan struct{}, consume func(R) error) error {
	for {
		var r *result[R]
		select {
		case next, ok := <-order:
			if !ok {
				return ctx.Err()
			}
			r = next
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-r.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		<-inflight
		if r.err != nil {
			return r.err
		}
		if err := consume(r.val); err != nil {
			return err
		}
	}
}
