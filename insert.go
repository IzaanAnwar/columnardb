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
	if db.flushErr != nil && db.mem.rows+b.Len() > maxBufferedSegments*db.opts.segmentRows {
		return fmt.Errorf("columnardb: %d rows await a flush that failed, %d more would exceed the buffer: %w", db.mem.rows, b.Len(), db.flushErr)
	}
	if db.opts.durability != DurabilityFlush {
		payload := wal.AppendBatch(nil, b.vecs)
		if len(payload) > wal.MaxRecord {
			return fmt.Errorf("columnardb: batch takes %d bytes in the log, more than the %d a record holds; insert it in parts", len(payload), wal.MaxRecord)
		}
		if err := db.log.Append(payload, db.opts.durability == DurabilitySync); err != nil {
			return db.breakLog(err)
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
// fsyncs the write-ahead log. With DurabilityFlush it flushes instead. If
// the log fails to sync, the error wraps ErrBroken: rows inserted since the
// last sync may or may not be durable, and the DB takes no more writes
// until reopened.
func (db *DB) Sync() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkWritable(); err != nil {
		return err
	}
	if db.opts.durability == DurabilityFlush {
		return db.flushLocked()
	}
	if err := db.log.Sync(); err != nil {
		return db.breakLog(err)
	}
	return nil
}

// breakLog stops a writer whose log failed a write or a sync. The log may
// or may not hold what was written, and after a failed sync a retry can
// succeed without having written it; only a reopen, which reads what the
// log holds, can continue from there.
func (db *DB) breakLog(err error) error {
	db.broken = fmt.Errorf("%w: the log failed, an insert may or may not be durable: %w", ErrBroken, err)
	return db.broken
}

func sameColumns(a, b *schema.Schema) bool {
	return slices.EqualFunc(a.Columns, b.Columns, func(x, y schema.Column) bool {
		return x.Name == y.Name && x.Type == y.Type && x.Nullable == y.Nullable
	})
}
