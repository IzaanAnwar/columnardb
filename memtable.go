package columnardb

import (
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// memtable holds rows that are inserted but not yet in a segment. Queries
// see them immediately: full blocks are encoded once into in-memory
// segments, and only the partial last block is re-encoded, and only when
// rows were added since the previous query.
type memtable struct {
	specs []format.ColumnSpec
	vecs  []*vector.Vector
	rows  int
	// capacity is how many rows the vectors hold without growing; full is
	// the row count that triggers a flush.
	capacity, full int

	frozen     []*format.Segment
	frozenRows int
	tail       *format.Segment
	tailRows   int
}

func newMemtable(s *schema.Schema, full int) *memtable {
	m := &memtable{full: full}
	m.reset(s)
	return m
}

func (m *memtable) reset(s *schema.Schema) {
	m.specs = make([]format.ColumnSpec, len(s.Columns))
	m.vecs = make([]*vector.Vector, len(s.Columns))
	for i, c := range s.Columns {
		m.specs[i] = format.ColumnSpec{Name: c.Name, Type: c.Type}
		m.vecs[i] = vector.New(c.Type, 0)
	}
	m.capacity = 0
	m.empty()
}

// flushed empties the buffer after its rows were written. A buffer that
// filled to the flush threshold means rows arrive in bulk, so it keeps its
// arrays for the next segment, but only when they hold little more than a
// segment: a buffer grown past that by a large batch is released.
func (m *memtable) flushed(s *schema.Schema) {
	if m.rows < m.full || m.capacity > m.full+m.full/8 {
		m.reset(s)
		return
	}
	for _, v := range m.vecs {
		v.Clear()
	}
	m.empty()
}

func (m *memtable) empty() {
	m.rows, m.frozen, m.frozenRows, m.tail, m.tailRows = 0, nil, 0, nil, 0
}

func (m *memtable) append(vecs []*vector.Vector) {
	if len(vecs) == 0 {
		return
	}
	m.reserve(m.rows + vecs[0].N)
	for i, v := range vecs {
		m.vecs[i].AppendVector(v)
	}
	m.rows += vecs[0].N
}

// reserve grows the vectors to hold n rows. Rows arrive until the buffer is
// full, so it doubles up to that size: past a few hundred values append
// grows a slice by only a quarter, which copies a full buffer's values
// several times over. The batch that crosses the threshold gets exactly the
// room it needs, since a flush follows; only when flushes fail and rows
// pile up past it does the buffer double again.
func (m *memtable) reserve(n int) {
	if n <= m.capacity {
		return
	}
	switch {
	case n < m.full:
		n = min(max(n, 2*m.capacity), m.full)
	case m.rows >= m.full:
		n = max(n, 2*m.capacity)
	}
	m.capacity = n
	for _, v := range m.vecs {
		v.Reserve(n)
	}
}

func (m *memtable) parts(blockRows int) ([]part, error) {
	for m.rows-m.frozenRows >= blockRows {
		seg, err := m.encode(m.frozenRows, blockRows, blockRows)
		if err != nil {
			return nil, err
		}
		m.frozen = append(m.frozen, seg)
		m.frozenRows += blockRows
	}
	out := make([]part, 0, len(m.frozen)+1)
	for _, s := range m.frozen {
		out = append(out, part{seg: s})
	}
	if rest := m.rows - m.frozenRows; rest > 0 {
		if m.tail == nil || m.tailRows != m.rows {
			seg, err := m.encode(m.frozenRows, rest, blockRows)
			if err != nil {
				return nil, err
			}
			m.tail, m.tailRows = seg, m.rows
		}
		out = append(out, part{seg: m.tail})
	}
	return out, nil
}

func (m *memtable) encode(from, n, blockRows int) (*format.Segment, error) {
	vecs := make([]*vector.Vector, len(m.vecs))
	for i, v := range m.vecs {
		vecs[i] = v.Slice(from, n)
	}
	raw, _, err := format.Marshal(m.specs, vecs, format.WriteOptions{BlockRows: blockRows})
	if err != nil {
		return nil, err
	}
	return format.FromBytes(raw, format.OpenOptions{SkipChecksums: true})
}
