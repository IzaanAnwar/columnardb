package wal

import (
	"fmt"
	"os"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

func TestReplay_StopsAtTornTail(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, err := Create(dir, 7)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := w.Append([]byte(fmt.Sprintf("record-%d", i)), false); err != nil {
			t.Fatal(err)
		}
	}
	intact := w.Size()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(Path(dir, 7), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{200, 0, 0, 0, 1, 2}); err != nil {
		t.Fatal(err)
	}
	f.Close()

	var got []string
	valid, err := Replay(Path(dir, 7), func(p []byte) error { got = append(got, string(p)); return nil })
	if err != nil {
		t.Fatal(err)
	}
	if valid != intact || len(got) != 3 || got[2] != "record-2" {
		t.Fatalf("valid %d (want %d), records %v", valid, intact, got)
	}
	seqs, err := List(dir)
	if err != nil || len(seqs) != 1 || seqs[0] != 7 {
		t.Fatalf("List = %v, %v", seqs, err)
	}
}

func TestDecodeBatch_RoundTrip(t *testing.T) {
	t.Parallel()
	types := []schema.ColumnType{schema.TypeInt64, schema.TypeFloat64, schema.TypeBool, schema.TypeString, schema.TypeTimestamp}
	vecs := make([]*vector.Vector, len(types))
	for c, ty := range types {
		vecs[c] = vector.New(ty, 100)
		for i := 0; i < 100; i++ {
			if i%9 == 0 && c != 0 {
				vecs[c].AppendNull()
				continue
			}
			if err := vecs[c].AppendAny(sample(ty, i)); err != nil {
				t.Fatal(err)
			}
		}
	}
	got, err := DecodeBatch(AppendBatch(nil, vecs), types)
	if err != nil {
		t.Fatal(err)
	}
	for c := range types {
		for i := 0; i < 100; i++ {
			if fmt.Sprint(got[c].Value(i)) != fmt.Sprint(vecs[c].Value(i)) {
				t.Fatalf("col %d row %d: got %v want %v", c, i, got[c].Value(i), vecs[c].Value(i))
			}
		}
	}
	if _, err := DecodeBatch(AppendBatch(nil, vecs)[:50], types); err == nil {
		t.Fatal("truncated batch decoded without error")
	}
}

func sample(t schema.ColumnType, i int) any {
	switch t {
	case schema.TypeFloat64:
		return float64(i) / 4
	case schema.TypeBool:
		return i%3 == 0
	case schema.TypeString:
		return fmt.Sprintf("s%d", i)
	}
	return int64(i * 1000)
}
