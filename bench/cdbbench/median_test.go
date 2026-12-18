package main

import (
	"testing"
	"time"
)

func TestMedian(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		times []time.Duration
		want  time.Duration
	}{
		{"one", []time.Duration{5}, 5},
		{"odd", []time.Duration{3, 1, 2}, 2},
		{"even averages the middle two", []time.Duration{3, 1}, 2},
		{"even unsorted", []time.Duration{10, 1, 4, 2}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := median(tt.times); got != tt.want {
				t.Fatalf("median(%v) = %v, want %v", tt.times, got, tt.want)
			}
		})
	}
}
