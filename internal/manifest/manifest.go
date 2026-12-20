// Package manifest records which segments make up a datastore. Replacing
// the manifest file is the single atomic step that commits every change:
// new segments, deletions, compactions and schema changes.
package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// FileName is the manifest's name inside the datastore directory.
const FileName = "manifest.json"

// CurrentFormat is the datastore format version Save writes. Format 2
// datastores may hold segments with version 2 footers, which releases that
// read only format 1 cannot open; format 3 ones may hold run-length encoded
// chunks, which releases that read only format 2 cannot; format 4 ones may
// hold block dictionary chunks, which releases that read only format 3
// cannot. Older datastores are still read, and become format 4 at their
// next commit.
const CurrentFormat = 4

// oldestFormat is the oldest datastore format Load reads.
const oldestFormat = 1

// SegmentsDir holds segment and deletion vector files.
const SegmentsDir = "segments"

// SegmentFile is the path of segment id, relative to the datastore.
func SegmentFile(id uint64) string { return fmt.Sprintf("%s/%012d.seg", SegmentsDir, id) }

// DeletesFile is the path of segment id's deletion vector written at a
// manifest generation, relative to the datastore.
func DeletesFile(id, generation uint64) string {
	return fmt.Sprintf("%s/%012d.%d.del", SegmentsDir, id, generation)
}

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

// ErrUnsupportedFormat means the manifest is in a format this release does
// not know, such as one a newer release wrote.
var ErrUnsupportedFormat = format.ErrUnsupportedFormat

// Load reads the manifest in dir.
func Load(dir string) (*Manifest, os.FileInfo, error) {
	// The identity and the bytes come from one open file: the writer
	// replaces the manifest by rename, so a path-based stat could describe
	// a newer file than the one read.
	f, err := fsutil.OpenShared(filepath.Join(dir, FileName))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, ErrNotExist
	}
	if err != nil {
		return nil, nil, fmt.Errorf("open manifest: %w", err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, nil, fmt.Errorf("stat manifest: %w", err)
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, nil, fmt.Errorf("read manifest: %w", err)
	}
	// The version comes first: another format may lay out the rest
	// differently.
	var header struct {
		Format int `json:"format"`
	}
	if err := json.Unmarshal(data, &header); err != nil {
		return nil, nil, fmt.Errorf("%w: parse manifest: %w", format.ErrCorrupt, err)
	}
	if header.Format == 0 {
		return nil, nil, fmt.Errorf("%w: manifest has no format version", format.ErrCorrupt)
	}
	if header.Format < oldestFormat || header.Format > CurrentFormat {
		return nil, nil, fmt.Errorf("%w %d", ErrUnsupportedFormat, header.Format)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, nil, fmt.Errorf("%w: parse manifest: %w", format.ErrCorrupt, err)
	}
	if err := m.validate(); err != nil {
		return nil, nil, fmt.Errorf("%w: %w", format.ErrCorrupt, err)
	}
	schema.InitializeSchema(m.Schema)
	return &m, st, nil
}

// validate holds a manifest to a valid schema and to the names and ids
// this package writes, so a damaged or hostile one can never point reads
// or deletes outside the datastore, or hand out an id that is already in
// use.
func (m *Manifest) validate() error {
	if m.Schema == nil {
		return fmt.Errorf("manifest has no schema")
	}
	if err := schema.ValidateSchema(m.Schema); err != nil {
		return fmt.Errorf("manifest schema: %w", err)
	}
	if m.NextSegmentID == 0 {
		return fmt.Errorf("manifest: next_segment_id is zero")
	}
	ids := make(map[uint64]bool, len(m.Segments))
	for _, s := range m.Segments {
		if s.ID == 0 || s.ID >= m.NextSegmentID || ids[s.ID] {
			return fmt.Errorf("manifest: segment id %d is zero, repeated or not below next_segment_id %d", s.ID, m.NextSegmentID)
		}
		ids[s.ID] = true
		if s.File != SegmentFile(s.ID) {
			return fmt.Errorf("manifest: segment %d has file %q, want %q", s.ID, s.File, SegmentFile(s.ID))
		}
		if s.Deleted > s.Rows || (s.Deleted == 0) != (s.DeleteFile == "") {
			return fmt.Errorf("manifest: segment %d has %d of %d rows deleted with deletion file %q", s.ID, s.Deleted, s.Rows, s.DeleteFile)
		}
		if s.DeleteFile != "" && !isDeletesFile(s.DeleteFile, s.ID) {
			return fmt.Errorf("manifest: segment %d has deletion file %q", s.ID, s.DeleteFile)
		}
	}
	return nil
}

func isDeletesFile(name string, id uint64) bool {
	gen, ok := strings.CutPrefix(name, fmt.Sprintf("%s/%012d.", SegmentsDir, id))
	if !ok {
		return false
	}
	gen, ok = strings.CutSuffix(gen, ".del")
	n, err := strconv.ParseUint(gen, 10, 64)
	return ok && err == nil && DeletesFile(id, n) == name
}

// Save atomically replaces the manifest in dir. It reports whether dir was
// synced, as fsutil.SyncDir does.
func Save(dir string, m *Manifest) (synced bool, err error) {
	current := *m
	current.Format = CurrentFormat
	data, err := json.MarshalIndent(&current, "", "  ")
	if err != nil {
		return false, fmt.Errorf("encode manifest: %w", err)
	}
	synced, err = fsutil.WriteFileAtomic(filepath.Join(dir, FileName), append(data, '\n'))
	if err != nil {
		return false, fmt.Errorf("save manifest: %w", err)
	}
	return synced, nil
}

// Clone returns a deep copy.
func (m *Manifest) Clone() *Manifest {
	c := *m
	c.Schema = m.Schema.Clone()
	schema.InitializeSchema(c.Schema)
	c.Segments = append([]Segment(nil), m.Segments...)
	return &c
}
