package columnardb

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/wal"
)

// recover brings a writer to the committed state after a crash: it removes
// files the manifest does not name (an interrupted flush or compaction)
// and replays write-ahead logs whose rows are not yet in segments.
func (db *DB) recover() error {
	// A crash may have left the manifest renamed into place but not yet
	// durable; cleaning up after it would then lose what the old one names.
	if err := fsutil.SyncDir(db.dir); err != nil {
		return fmt.Errorf("columnardb: %w", err)
	}
	if err := db.removeOrphans(); err != nil {
		return err
	}
	db.mem = newMemtable(db.man.Schema, db.opts.segmentRows)
	dir := filepath.Join(db.dir, walDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("columnardb: %w", err)
	}
	seqs, err := wal.List(dir)
	if err != nil {
		return fmt.Errorf("columnardb: %w", err)
	}
	types := columnTypes(db.man.Schema)
	var last uint64
	var lastValid int64
	for _, seq := range seqs {
		if seq <= db.man.WALFlushed {
			if err := os.Remove(wal.Path(dir, seq)); err != nil {
				return fmt.Errorf("columnardb: remove flushed log: %w", err)
			}
			continue
		}
		valid, err := wal.Replay(wal.Path(dir, seq), func(payload []byte) error {
			vecs, err := wal.DecodeBatch(payload, types)
			if err != nil {
				return err
			}
			db.mem.append(vecs)
			return nil
		})
		if err != nil {
			return fmt.Errorf("columnardb: replay log %d: %w", seq, err)
		}
		last, lastValid = seq, valid
	}
	if last == 0 {
		db.log, err = wal.Create(dir, db.man.WALFlushed+1)
	} else {
		db.log, err = wal.OpenAppend(dir, last, lastValid)
	}
	if err != nil {
		return fmt.Errorf("columnardb: %w", err)
	}
	return nil
}

func columnTypes(s *schema.Schema) []schema.ColumnType {
	types := make([]schema.ColumnType, len(s.Columns))
	for i, c := range s.Columns {
		types[i] = c.Type
	}
	return types
}

func (db *DB) removeOrphans() error {
	referenced := make(map[string]bool, 2*len(db.man.Segments))
	for _, s := range db.man.Segments {
		referenced[filepath.Base(s.File)] = true
		if s.DeleteFile != "" {
			referenced[filepath.Base(s.DeleteFile)] = true
		}
	}
	dir := filepath.Join(db.dir, segmentsDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("columnardb: read segments: %w", err)
	}
	for _, e := range entries {
		name := e.Name()
		isData := strings.HasSuffix(name, ".seg") || strings.HasSuffix(name, ".del") || strings.HasSuffix(name, ".tmp") || strings.Contains(name, ".tmp-")
		if isData && !referenced[name] {
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				return fmt.Errorf("columnardb: remove orphan %s: %w", name, err)
			}
		}
	}
	return nil
}
