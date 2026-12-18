// Package manifest records which segments make up a datastore. Replacing
// the manifest file is the single atomic step that commits every change:
// new segments, deletions, compactions and schema changes.
package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// FileName is the manifest's name inside the datastore directory.
const FileName = "manifest.json"

// CurrentFormat is the datastore format version.
const CurrentFormat = 1

// Segment is one committed segment.
type Segment struct {
	ID         uint64 `json:"id"`
	File       string `json:"file"`
	Rows       uint64 `json:"rows"`
	Bytes      int64  `json:"bytes"`
	Deleted    uint64 `json:"deleted,omitempty"`
	DeleteFile string `json:"delete_file,omitempty"`
}

// Manifest is the datastore's committed state.
type Manifest struct {
	Format        int            `json:"format"`
	Generation    uint64         `json:"generation"`
	Schema        *schema.Schema `json:"schema"`
	NextSegmentID uint64         `json:"next_segment_id"`
	// WALFlushed is the last write-ahead log whose rows are all in segments.
	WALFlushed uint64    `json:"wal_flushed"`
	Segments   []Segment `json:"segments"`
}

// ErrNotExist means the directory holds no datastore.
var ErrNotExist = errors.New("no datastore here")

// Load reads the manifest in dir.
func Load(dir string) (*Manifest, os.FileInfo, error) {
	path := filepath.Join(dir, FileName)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, ErrNotExist
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read manifest: %w", err)
	}
	st, err := os.Stat(path)
	if err != nil {
		return nil, nil, fmt.Errorf("stat manifest: %w", err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, nil, fmt.Errorf("parse manifest: %w", err)
	}
	if m.Format != CurrentFormat {
		return nil, nil, fmt.Errorf("unsupported datastore format %d", m.Format)
	}
	if m.Schema == nil {
		return nil, nil, fmt.Errorf("manifest has no schema")
	}
	if err := schema.ValidateSchema(m.Schema); err != nil {
		return nil, nil, fmt.Errorf("manifest schema: %w", err)
	}
	schema.InitializeSchema(m.Schema)
	return &m, st, nil
}

// Save atomically replaces the manifest in dir.
func Save(dir string, m *Manifest) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return fmt.Errorf("encode manifest: %w", err)
	}
	if err := fsutil.WriteFileAtomic(filepath.Join(dir, FileName), append(data, '\n')); err != nil {
		return fmt.Errorf("save manifest: %w", err)
	}
	return nil
}

// Clone returns a deep copy.
func (m *Manifest) Clone() *Manifest {
	c := *m
	c.Schema = m.Schema.Clone()
	schema.InitializeSchema(c.Schema)
	c.Segments = append([]Segment(nil), m.Segments...)
	return &c
}
