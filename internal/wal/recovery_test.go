package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"runtime"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

func writeLog(t *testing.T, records ...string) (dir string, ends []int64) {
	t.Helper()
	dir = t.TempDir()
	w, err := Create(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range records {
		if err := w.Append([]byte(r), false); err != nil {
			t.Fatal(err)
		}
		ends = append(ends, w.Size())
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return dir, ends
}

// header is a record header for a payload of n bytes with checksum crc.
func header(n, crc uint32) []byte {
	b := binary.LittleEndian.AppendUint32(nil, n)
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	return binary.LittleEndian.AppendUint32(b, crc)
}

func replayAll(path string) ([]string, int64, error) {
	var got []string
	valid, err := Replay(path, func(p []byte) error { got = append(got, string(p)); return nil })
	return got, valid, err
}

func TestReplay_CorruptFrameBeforeIntactOnesIsAnError(t *testing.T) {
	t.Parallel()
	dir, ends := writeLog(t, "first", "second", "third")
	path := Path(dir, 1)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[ends[0]+recordHeader] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := replayAll(path); !errors.Is(err, format.ErrCorrupt) {
		t.Fatalf("Replay err = %v, want ErrCorrupt (an intact frame follows the bad one)", err)
	}
}

func TestReplay_TornTails(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		tail []byte
	}{
		{name: "partial header", tail: []byte{9, 0, 0}},
		{name: "length past end of file", tail: append(header(100, 12345), 'x')},
		{name: "zero-filled frame", tail: make([]byte, recordHeader+16)},
		{name: "bad checksum on the last frame", tail: append(header(3, 12345), 'a', 'b', 'c')},
		{name: "bad length checksum, zeros after", tail: func() []byte { h := header(3, 12345); h[4] ^= 0xff; return append(h, 0, 0, 0) }()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir, ends := writeLog(t, "one", "two")
			path := Path(dir, 1)
			f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write(tt.tail); err != nil {
				t.Fatal(err)
			}
			f.Close()
			got, valid, err := replayAll(path)
			if err != nil || valid != ends[1] || len(got) != 2 {
				t.Fatalf("Replay = %v, valid %d, err %v; want 2 records, valid %d, nil", got, valid, err, ends[1])
			}
		})
	}
}

func allocatedBytes(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestReplay_HugeDeclaredLengthDoesNotAllocate(t *testing.T) {
	dir := t.TempDir()
	path := Path(dir, 1)
	if err := os.WriteFile(path, header(1<<30, 0), 0o644); err != nil {
		t.Fatal(err)
	}
	if n := allocatedBytes(func() { _, _, _ = replayAll(path) }); n > 1<<20 {
		t.Fatalf("replaying an 8-byte log allocated %d bytes", n)
	}
}

func TestDecodeBatch_ImplausibleCountsDoNotAllocate(t *testing.T) {
	payload := binary.AppendUvarint(nil, 1<<20)
	payload = binary.AppendUvarint(payload, 1)
	payload = append(payload, 0)
	payload = append(payload, make([]byte, 128<<10)...)
	if n := allocatedBytes(func() { _, _ = DecodeBatch(payload, []schema.ColumnType{schema.TypeInt64}) }); n > 1<<20 {
		t.Fatalf("decoding a 128 KiB payload allocated %d bytes", n)
	}
	if _, err := DecodeBatch(payload, []schema.ColumnType{schema.TypeInt64}); err == nil {
		t.Fatal("a payload too short for its rows decoded")
	}
}

// A length damaged to run past the end of the file is no torn tail when
// intact records follow it: cutting there would lose them.
func TestReplay_DamagedLengthBeforeIntactRecordsIsAnError(t *testing.T) {
	t.Parallel()
	dir, _ := writeLog(t, "first", "second", "third")
	path := Path(dir, 1)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(data, 0x7fffffff)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if got, _, err := replayAll(path); !errors.Is(err, format.ErrCorrupt) {
		t.Fatalf("Replay = %q, %v; want ErrCorrupt", got, err)
	}
}

func TestReplay_RecordCutShortIsATornTail(t *testing.T) {
	t.Parallel()
	dir, ends := writeLog(t, "first", "second", "third record")
	path := Path(dir, 1)
	if err := os.Truncate(path, ends[2]-4); err != nil {
		t.Fatal(err)
	}
	got, valid, err := replayAll(path)
	if err != nil || valid != ends[1] || len(got) != 2 {
		t.Fatalf("Replay = %q, valid %d, err %v; want 2 records, valid %d, nil", got, valid, err, ends[1])
	}
}

// The size checks hold for counts whose byte sizes overflow an int, as a
// count of 1<<29 int64 values does on 32-bit platforms.
func TestDecodeBatch_SizeChecksCannotOverflow(t *testing.T) {
	t.Parallel()
	tests := []struct {
		typ schema.ColumnType
		n   int
	}{
		{schema.TypeInt64, math.MaxInt/8 + 1},
		{schema.TypeFloat64, math.MaxInt/8 + 1},
		{schema.TypeBool, math.MaxInt},
		{schema.TypeString, math.MaxInt},
	}
	for _, tt := range tests {
		r := &reader{b: make([]byte, 64)}
		if r.fitsColumn(tt.typ, tt.n) {
			t.Errorf("a column of %d %s values fits in 64 bytes", tt.n, tt.typ)
		}
	}
}
