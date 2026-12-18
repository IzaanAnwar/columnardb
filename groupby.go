package columnardb

import (
	"context"
	"encoding/binary"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// denseKeyBits bounds the key space that is grouped with a plain array
// indexed by the packed key (64K slots) instead of a hash map.
const denseKeyBits = 16

type group struct {
	key  []any
	accs []accumulator
}

// groupWorker aggregates the blocks one goroutine scans. Within a segment
// it groups on packed keys (dictionary codes and integer offsets), which
// are cheap to hash; when it moves to another segment, it translates those
// groups to real values and merges them into its global table.
type groupWorker struct {
	keys   []schema.Column
	aggs   []boundAgg
	global map[string]*group
	buf    []byte
	seg    *format.Segment
	packer *keyPacker
	local  map[uint64]*group
	dense  []*group
}

func newGroupWorker(keys []schema.Column, aggs []boundAgg) *groupWorker {
	return &groupWorker{keys: keys, aggs: aggs, global: map[string]*group{}}
}

func runGroupBy(ctx context.Context, sc *scan, keys []schema.Column, aggs []boundAgg) (*Result, error) {
	workers := make([]*groupWorker, sc.parallelism)
	for i := range workers {
		workers[i] = newGroupWorker(keys, aggs)
	}
	err := sc.run(ctx, func(w int, s *blockSel) error { return workers[w].consume(s) }, nil)
	if err != nil {
		return nil, err
	}
	total := newGroupWorker(keys, aggs)
	for _, wk := range workers {
		if err := wk.flushLocal(); err != nil {
			return nil, err
		}
		for k, g := range wk.global {
			total.mergeGroup(k, g)
		}
	}
	res := aggResult(keys, aggs)
	for _, g := range total.global {
		for i, k := range g.key {
			if err := res.vecs[i].AppendAny(k); err != nil {
				return nil, err
			}
		}
		for i := range aggs {
			if err := aggs[i].appendResult(res.vecs[len(keys)+i], &g.accs[i]); err != nil {
				return nil, err
			}
		}
	}
	return res, nil
}

func (w *groupWorker) mergeGroup(k string, g *group) {
	dst, ok := w.global[k]
	if !ok {
		w.global[k] = g
		return
	}
	for i := range w.aggs {
		dst.accs[i].merge(w.aggs[i].col.Type, &g.accs[i])
	}
}

func (w *groupWorker) consume(s *blockSel) error {
	seg := s.segment()
	if seg != w.seg {
		if err := w.flushLocal(); err != nil {
			return err
		}
		w.seg = seg
		p, err := newKeyPacker(seg, w.keys)
		if err != nil {
			return err
		}
		w.packer = p
		switch {
		case p == nil:
		case p.totalBits <= denseKeyBits:
			w.dense = make([]*group, 1<<p.totalBits)
		default:
			w.local = map[uint64]*group{}
		}
	}
	keyReaders := make([]*cellReader, len(w.keys))
	for i, k := range w.keys {
		r, err := newCellReader(seg, seg.ColumnIndex(k.Name), k.Type, s.blk)
		if err != nil {
			return err
		}
		keyReaders[i] = r
	}
	var codeReaders []func(int) int64
	if w.packer != nil {
		var err error
		if codeReaders, err = w.packer.readers(s.blk); err != nil {
			return err
		}
	}
	aggReaders := make([]*cellReader, len(w.aggs))
	for i, a := range w.aggs {
		if a.fn == aggCountAll {
			continue
		}
		r, err := newCellReader(seg, seg.ColumnIndex(a.col.Name), a.col.Type, s.blk)
		if err != nil {
			return err
		}
		aggReaders[i] = r
	}
	visit := func(row int) {
		var g *group
		if w.packer != nil {
			g = w.localGroup(w.packer.pack(codeReaders, row), keyReaders, row)
		} else {
			g = w.globalGroup(keyReaders, row)
		}
		for i := range w.aggs {
			updateRow(&w.aggs[i], &g.accs[i], aggReaders[i], row)
		}
	}
	if s.bits == nil {
		for row := 0; row < s.rows; row++ {
			visit(row)
		}
		return nil
	}
	s.bits.ForEach(visit)
	return nil
}

func (w *groupWorker) newGroup(keyReaders []*cellReader, row int) *group {
	g := &group{key: make([]any, len(keyReaders)), accs: make([]accumulator, len(w.aggs))}
	for i, r := range keyReaders {
		g.key[i] = r.value(row)
	}
	return g
}

func (w *groupWorker) localGroup(packed uint64, keyReaders []*cellReader, row int) *group {
	if w.dense != nil {
		g := w.dense[packed]
		if g == nil {
			g = w.newGroup(keyReaders, row)
			w.dense[packed] = g
		}
		return g
	}
	g, ok := w.local[packed]
	if !ok {
		g = w.newGroup(keyReaders, row)
		w.local[packed] = g
	}
	return g
}

func (w *groupWorker) globalGroup(keyReaders []*cellReader, row int) *group {
	w.buf = w.buf[:0]
	for _, r := range keyReaders {
		w.buf = appendKeyBytes(w.buf, r, row)
	}
	if g, ok := w.global[string(w.buf)]; ok {
		return g
	}
	g := w.newGroup(keyReaders, row)
	w.global[string(w.buf)] = g
	return g
}

// flushLocal moves the current segment's groups into the global table.
func (w *groupWorker) flushLocal() error {
	add := func(g *group) {
		w.buf = w.buf[:0]
		for _, k := range g.key {
			w.buf = appendValueBytes(w.buf, k)
		}
		w.mergeGroup(string(w.buf), g)
	}
	for _, g := range w.dense {
		if g != nil {
			add(g)
		}
	}
	for _, g := range w.local {
		add(g)
	}
	w.seg, w.packer, w.local, w.dense = nil, nil, nil, nil
	return nil
}

func updateRow(a *boundAgg, acc *accumulator, r *cellReader, row int) {
	if a.fn == aggCountAll {
		acc.count++
		return
	}
	if r.isNull(row) {
		return
	}
	switch a.col.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		acc.addInt(r.ints(row))
	case schema.TypeFloat64:
		acc.addFloat(r.floats(row))
	case schema.TypeBool:
		if r.bools(row) {
			acc.addInt(1)
		} else {
			acc.addInt(0)
		}
	case schema.TypeString:
		acc.count++
		if a.fn == aggMin || a.fn == aggMax {
			s := r.strs(row)
			acc.mergeStringRange(s, s)
		}
	}
}

func appendKeyBytes(dst []byte, r *cellReader, row int) []byte {
	if r.isNull(row) {
		return append(dst, 0)
	}
	dst = append(dst, 1)
	switch r.typ {
	case schema.TypeInt64, schema.TypeTimestamp:
		return binary.LittleEndian.AppendUint64(dst, uint64(r.ints(row)))
	case schema.TypeFloat64:
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(r.floats(row)))
	case schema.TypeBool:
		if r.bools(row) {
			return append(dst, 1)
		}
		return append(dst, 0)
	}
	s := r.strs(row)
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

// appendValueBytes encodes a boxed key exactly as appendKeyBytes encodes
// the same value read from a segment.
func appendValueBytes(dst []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(dst, 0)
	case int64:
		return binary.LittleEndian.AppendUint64(append(dst, 1), uint64(x))
	case float64:
		return binary.LittleEndian.AppendUint64(append(dst, 1), math.Float64bits(x))
	case bool:
		if x {
			return append(dst, 1, 1)
		}
		return append(dst, 1, 0)
	case string:
		dst = binary.AppendUvarint(append(dst, 1), uint64(len(x)))
		return append(dst, x...)
	}
	return dst
}
