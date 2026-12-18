package format

import (
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

func marshalSample(t *testing.T) []byte {
	t.Helper()
	vecs := generate(rand.New(rand.NewPCG(3, 3)), genConfig{rows: 5000, nullRate: 0.1, intRange: 1000, distinct: 20})
	raw, _, err := Marshal(allTypes, vecs, WriteOptions{BlockRows: 1024})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return raw
}

func TestOpen_MapsFile(t *testing.T) {
	t.Parallel()
	raw := marshalSample(t)
	path := filepath.Join(t.TempDir(), "x.seg")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	seg, err := Open(path, OpenOptions{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer seg.Close()
	if seg.Footer.Rows != 5000 || seg.Footer.NumBlocks() != 5 {
		t.Fatalf("rows %d blocks %d", seg.Footer.Rows, seg.Footer.NumBlocks())
	}
	if err := seg.Verify(); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestFromBytes_DetectsCorruption(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func([]byte) []byte
		atOpen bool
	}{
		{name: "truncated", mutate: func(b []byte) []byte { return b[:len(b)-3] }, atOpen: true},
		{name: "bad header", mutate: func(b []byte) []byte { b[0] = 'X'; return b }, atOpen: true},
		{name: "footer bit flip", mutate: func(b []byte) []byte { b[len(b)-trailerSize-5] ^= 1; return b }, atOpen: true},
		{name: "data bit flip", mutate: func(b []byte) []byte { b[headerSize+3] ^= 0x40; return b }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			raw := tt.mutate(marshalSample(t))
			seg, err := FromBytes(raw, OpenOptions{})
			if tt.atOpen {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("FromBytes error = %v, want ErrCorrupt", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("FromBytes: %v", err)
			}
			if err := seg.Verify(); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Verify error = %v, want ErrCorrupt", err)
			}
		})
	}
}
