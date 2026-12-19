package main

import (
	"testing"
	"time"
)

func TestSlot(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		c    int
		rate float64
		want time.Duration
	}{
		{"unthrottled never waits", 7, 0, 0},
		{"first commit starts at once", 0, 20, 0},
		{"20 per second", 3, 20, 150 * time.Millisecond},
		{"slower than one per second", 1, 0.2, 5 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := slot(start, tt.c, tt.rate).Sub(start); got != tt.want {
				t.Fatalf("slot(start, %d, %v) = start+%v, want start+%v", tt.c, tt.rate, got, tt.want)
			}
		})
	}
}
