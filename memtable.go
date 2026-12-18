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

	frozen     []*format.Segment
	frozenRows int
	tail       *format.Segment
	tailRows   int
}

func newMemtable(s *schema.Schema) *memtable {
	m := &memtable{}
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
	m.rows, m.frozen, m.frozenRows, m.tail, m.tailRows = 0, nil, 0, nil, 0
}

func (m *memtable) append(vecs []*vector.Vector) {
	for i, v := range vecs {
		m.vecs[i].AppendVector(v)
	}
	if len(vecs) > 0 {
		m.rows += vecs[0].N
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
