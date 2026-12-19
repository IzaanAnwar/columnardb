package columnardb

import (
	"fmt"
	"math"
	"time"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// Batch collects rows column by column for one InsertBatch call. Typed
// appends (Int64, String, ...) do no boxing or reflection, which makes a
// batch the fastest way to load data.
//
// Every column must receive the same number of values before the batch is
// inserted. A Batch is not safe for concurrent use.
type Batch struct {
	schema *schema.Schema
	vecs   []*vector.Vector
	err    error
}

// ColumnBuilder appends values to one column of a Batch. It stays valid
// across Reset.
type ColumnBuilder struct {
	b       *Batch
	col     schema.Column
	isKnown bool
}

// vec is looked up on every call because a failed AppendRow replaces the
// batch's vectors.
func (c *ColumnBuilder) vec() *vector.Vector { return c.b.vecs[c.col.Index] }

// NewBatch returns an empty batch for the current schema.
func (db *DB) NewBatch() *Batch { return newBatch(db.Schema()) }

// Insert appends rows given as maps from column name to value. Missing
// columns are null. Rows are visible to queries on this DB as soon as
// Insert returns; see Durability for when they survive a crash.
func (db *DB) Insert(records ...map[string]any) error {
	b := db.NewBatch()
	for i, r := range records {
		if err := b.AppendRecord(r); err != nil {
			return fmt.Errorf("columnardb: record %d: %w", i, err)
		}
	}
	return db.InsertBatch(b)
}

// InsertRow appends one row given in schema order.
func (db *DB) InsertRow(values ...any) error {
	b := db.NewBatch()
	if err := b.AppendRow(values...); err != nil {
		return fmt.Errorf("columnardb: %w", err)
	}
	return db.InsertBatch(b)
}

// InsertBatch appends every row of b atomically: all of them or none. The
// batch can be reset and reused afterwards.
//
// An error from writing the batch to the log wraps ErrBroken: the batch
// may or may not be durable, even under DurabilitySync, and the DB takes no
// more writes until reopened, which holds the batch if the log does. Once
// broken, by this or a failed commit, every write returns ErrBroken. While
// automatic flushes fail, InsertBatch refuses a batch that would buffer
// more than four segments' rows, until a flush succeeds.
func (db *DB) InsertBatch(b *Batch) error {
	if err := b.validate(); err != nil {
		return fmt.Errorf("columnardb: %w", err)
	}
	if b.Len() == 0 {
		return nil
	}
	return db.e.Insert(b.schema, b.vecs)
}

func newBatch(s *schema.Schema) *Batch {
	b := &Batch{schema: s, vecs: make([]*vector.Vector, len(s.Columns))}
	for i, c := range s.Columns {
		b.vecs[i] = vector.New(c.Type, 0)
	}
	return b
}

// Len returns the number of complete rows, the length of the shortest
// column.
func (b *Batch) Len() int {
	n := math.MaxInt
	for _, v := range b.vecs {
		n = min(n, v.N)
	}
	if n == math.MaxInt {
		return 0
	}
	return n
}

// Reset empties the batch for reuse. It keeps the batch's memory, which
// InsertBatch copies from rather than takes, so refilling it allocates
// nothing.
func (b *Batch) Reset() {
	for _, v := range b.vecs {
		v.Clear()
	}
	b.err = nil
}

// Column returns a builder for the named column. An unknown name makes the
// batch fail at insert.
func (b *Batch) Column(name string) *ColumnBuilder {
	c, ok := b.schema.Lookup(name)
	if !ok {
		b.setErr(fmt.Errorf("%w: %q", ErrUnknownColumn, name))
		return &ColumnBuilder{b: b}
	}
	return &ColumnBuilder{b: b, col: c, isKnown: true}
}

func (b *Batch) setErr(err error) {
	if b.err == nil {
		b.err = err
	}
}

// check reports whether values of type t may be appended. It runs once
// per append call, which is once per value when a loader appends cell by
// cell, so it is kept small enough to inline.
func (c *ColumnBuilder) check(t schema.ColumnType) bool {
	if c.isKnown && c.col.Type == t {
		return true
	}
	c.reject(t)
	return false
}

func (c *ColumnBuilder) reject(t schema.ColumnType) {
	if c.isKnown {
		c.b.setErr(fmt.Errorf("column %q is %s, cannot append %s", c.col.Name, c.col.Type, t))
	}
}

// Int64 appends values to an int64 column.
func (c *ColumnBuilder) Int64(values ...int64) *ColumnBuilder {
	if c.check(schema.TypeInt64) {
		v := c.vec()
		for _, x := range values {
			v.AppendInt(x)
		}
	}
	return c
}

// Float64 appends values to a float64 column. NaN is rejected.
func (c *ColumnBuilder) Float64(values ...float64) *ColumnBuilder {
	if c.check(schema.TypeFloat64) {
		for _, x := range values {
			if math.IsNaN(x) {
				c.b.setErr(fmt.Errorf("column %q: NaN is not allowed", c.col.Name))
				return c
			}
			c.vec().AppendFloat(x)
		}
	}
	return c
}

// Bool appends values to a bool column.
func (c *ColumnBuilder) Bool(values ...bool) *ColumnBuilder {
	if c.check(schema.TypeBool) {
		v := c.vec()
		for _, x := range values {
			v.AppendBool(x)
		}
	}
	return c
}

// String appends values to a string column.
func (c *ColumnBuilder) String(values ...string) *ColumnBuilder {
	if c.check(schema.TypeString) {
		v := c.vec()
		for _, x := range values {
			v.AppendString(x)
		}
	}
	return c
}

// Time appends values to a timestamp column, at millisecond precision.
func (c *ColumnBuilder) Time(values ...time.Time) *ColumnBuilder {
	if c.check(schema.TypeTimestamp) {
		v := c.vec()
		for _, x := range values {
			v.AppendInt(x.UnixMilli())
		}
	}
	return c
}

// UnixMilli appends epoch milliseconds to a timestamp column.
func (c *ColumnBuilder) UnixMilli(values ...int64) *ColumnBuilder {
	if c.check(schema.TypeTimestamp) {
		v := c.vec()
		for _, x := range values {
			v.AppendInt(x)
		}
	}
	return c
}

// Null appends n nulls.
func (c *ColumnBuilder) Null(n int) *ColumnBuilder {
	if c.isKnown {
		for i := 0; i < n; i++ {
			c.vec().AppendNull()
		}
	}
	return c
}

// Any appends a boxed value, converting it where that loses nothing.
func (c *ColumnBuilder) Any(value any) *ColumnBuilder {
	if c.isKnown {
		if err := c.vec().AppendAny(value); err != nil {
			c.b.setErr(fmt.Errorf("column %q: %w", c.col.Name, err))
		}
	}
	return c
}

// AppendRow appends one row given in schema order.
func (b *Batch) AppendRow(values ...any) error {
	if len(values) != len(b.vecs) {
		return fmt.Errorf("row has %d values, schema has %d columns", len(values), len(b.vecs))
	}
	if err := b.alignedLen(); err != nil {
		return err
	}
	n := b.vecs[0].N
	for i, v := range values {
		if err := b.vecs[i].AppendAny(v); err != nil {
			b.truncate(n)
			return fmt.Errorf("column %q: %w", b.schema.Columns[i].Name, err)
		}
	}
	return nil
}

// AppendRecord appends one row given as a map from column name to value.
// Missing columns are null; unknown names are an error.
func (b *Batch) AppendRecord(record map[string]any) error {
	for name := range record {
		if _, ok := b.schema.Lookup(name); !ok {
			return fmt.Errorf("%w: %q", ErrUnknownColumn, name)
		}
	}
	values := make([]any, len(b.schema.Columns))
	for i, c := range b.schema.Columns {
		values[i] = record[c.Name]
	}
	return b.AppendRow(values...)
}

func (b *Batch) alignedLen() error {
	if b.err != nil {
		return b.err
	}
	n := b.vecs[0].N
	for i, v := range b.vecs {
		if v.N != n {
			return fmt.Errorf("column %q has %d values, column %q has %d", b.schema.Columns[0].Name, n, b.schema.Columns[i].Name, v.N)
		}
	}
	return nil
}

// truncate drops a partially appended row so a failed AppendRow leaves the
// batch as it was.
func (b *Batch) truncate(n int) {
	for i, v := range b.vecs {
		if v.N > n {
			b.vecs[i] = cloneVector(v.Slice(0, n))
		}
	}
}

func cloneVector(v *vector.Vector) *vector.Vector {
	out := vector.New(v.Type, v.N)
	out.AppendVector(v)
	return out
}

// validate checks the batch against the schema before it is inserted.
func (b *Batch) validate() error {
	if err := b.alignedLen(); err != nil {
		return err
	}
	for i, c := range b.schema.Columns {
		if !c.Nullable && b.vecs[i].NullCount() > 0 {
			return fmt.Errorf("column %q is not nullable but has %d null(s)", c.Name, b.vecs[i].NullCount())
		}
	}
	return nil
}
