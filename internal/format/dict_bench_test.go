package format

import (
	"fmt"
	"io"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

func BenchmarkEncodeStringColumn(b *testing.B) {
	const rows = 1 << 20
	cases := []struct {
		name     string
		distinct int
	}{
		{"unique", rows},
		{"paths", 5000},
		{"countries", 20},
	}
	for _, c := range cases {
		v := vector.New(schema.TypeString, rows)
		for i := range rows {
			v.AppendString(fmt.Sprintf("/p/%d", i*7919%c.distinct))
		}
		for _, workers := range []int{1, 10} {
			b.Run(fmt.Sprintf("%s/workers=%d", c.name, workers), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					encodeStringColumn(&regionWriter{w: io.Discard}, &Column{}, v, workers)
				}
			})
		}
	}
}
