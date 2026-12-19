package engine

import (
	"fmt"

	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// AddColumn appends a nullable column to the schema. It is instant: no
// segment is rewritten, and rows written before it read as null.
func (db *DB) AddColumn(c schema.Column) error {
	if !c.Nullable {
		return fmt.Errorf("columnardb: added column %q must be nullable, since existing rows have no value for it", c.Name)
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkWritable(); err != nil {
		return err
	}
	// Buffered rows and the log were written with the old schema; flushing
	// them first keeps every log record decodable with one schema.
	if err := db.flushLocked(); err != nil {
		return err
	}
	m := db.man.Clone()
	m.Schema.Columns = append(m.Schema.Columns, c)
	m.Schema.Version++
	if err := schema.ValidateSchema(m.Schema); err != nil {
		return fmt.Errorf("columnardb: %w", err)
	}
	schema.InitializeSchema(m.Schema)
	if _, err := db.commitManifest(m, nil); err != nil {
		return err
	}
	db.mem.reset(m.Schema)
	return nil
}
