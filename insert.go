package columnardb

import (
	"errors"
	"fmt"
	"slices"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/wal"
)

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
// batch can be reset and reused afterwards. While automatic flushes fail,
// it refuses rows once four segments' worth are buffered, until a flush
// succeeds.
func (db *DB) InsertBatch(b *Batch) error {
	if err := b.validate(); err != nil {
		return fmt.Errorf("columnardb: %w", err)
	}
	if b.Len() == 0 {
		return nil
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkWritable(); err != nil {
		return err
	}
	if b.schema.Version != db.man.Schema.Version {
		return fmt.Errorf("columnardb: batch was built for schema version %d, the schema is now version %d", b.schema.Version, db.man.Schema.Version)
	}
	if !sameColumns(b.schema, db.man.Schema) {
		return errors.New("columnardb: batch was built for another datastore's columns")
	}
	if db.flushErr != nil && db.mem.rows >= maxBufferedSegments*db.opts.segmentRows {
		return fmt.Errorf("columnardb: %d rows await a flush that failed: %w", db.mem.rows, db.flushErr)
	}
	if db.opts.durability != DurabilityFlush {
		payload := wal.AppendBatch(nil, b.vecs)
		if err := db.log.Append(payload, db.opts.durability == DurabilitySync); err != nil {
			return fmt.Errorf("columnardb: %w", err)
		}
	}
	db.mem.append(b.vecs)
	if db.mem.rows >= max(db.opts.segmentRows, db.flushAt) {
		// The rows are inserted whatever happens here: an error would invite
		// a retry that inserts them twice. Flush and Close retry a failed
		// flush and report it; inserts retry after another segment's rows,
		// and stop once the buffer holds too many.
		if err := db.flushLocked(); err != nil {
			db.flushAt = db.mem.rows + db.opts.segmentRows
			db.flushErr = err
		}
	}
	return nil
}

// Flush writes buffered rows to segments and makes them durable.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkWritable(); err != nil {
		return err
	}
	return db.flushLocked()
}

// Sync makes every inserted row durable without writing a segment: it
// fsyncs the write-ahead log. With DurabilityFlush it flushes instead.
func (db *DB) Sync() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkWritable(); err != nil {
		return err
	}
	if db.opts.durability == DurabilityFlush {
		return db.flushLocked()
	}
	return db.log.Sync()
}

func sameColumns(a, b *schema.Schema) bool {
	return slices.EqualFunc(a.Columns, b.Columns, func(x, y schema.Column) bool {
		return x.Name == y.Name && x.Type == y.Type && x.Nullable == y.Nullable
	})
}
