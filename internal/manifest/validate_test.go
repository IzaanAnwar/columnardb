package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

func TestLoad_RejectsSegmentsItDidNotName(t *testing.T) {
	t.Parallel()
	good := func() *Manifest {
		return &Manifest{
			Format:        CurrentFormat,
			Generation:    3,
			Schema:        &schema.Schema{Version: 1, Columns: []schema.Column{{Name: "id", Type: schema.TypeInt64}}},
			NextSegmentID: 3,
			Segments: []Segment{
				{ID: 1, File: "segments/000000000001.seg", Rows: 10},
				{ID: 2, File: "segments/000000000002.seg", Rows: 10, Deleted: 1, DeleteFile: "segments/000000000002.3.del"},
			},
		}
	}
	tests := []struct {
		name  string
		spoil func(m *Manifest)
	}{
		{name: "file outside the datastore", spoil: func(m *Manifest) { m.Segments[0].File = "../../etc/passwd" }},
		{name: "absolute file", spoil: func(m *Manifest) { m.Segments[0].File = "/tmp/x.seg" }},
		{name: "deletion file outside", spoil: func(m *Manifest) { m.Segments[1].DeleteFile = "../victim" }},
		{name: "deletion file of another segment", spoil: func(m *Manifest) { m.Segments[1].DeleteFile = "segments/000000000001.3.del" }},
		{name: "next id already in use", spoil: func(m *Manifest) { m.NextSegmentID = 2 }},
		{name: "next id zero without segments", spoil: func(m *Manifest) { m.NextSegmentID = 0; m.Segments = nil }},
		{name: "schema version zero", spoil: func(m *Manifest) { m.Schema.Version = 0 }},
		{name: "no schema", spoil: func(m *Manifest) { m.Schema = nil }},
		{name: "repeated id", spoil: func(m *Manifest) { m.Segments[1].ID = 1; m.Segments[1].File = m.Segments[0].File }},
		{name: "more deleted than rows", spoil: func(m *Manifest) { m.Segments[1].Deleted = 11 }},
	}
	write := func(t *testing.T, m *Manifest) string {
		dir := t.TempDir()
		data, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, FileName), data, 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	if _, _, err := Load(write(t, good())); err != nil {
		t.Fatalf("a valid manifest failed to load: %v", err)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := good()
			tt.spoil(m)
			if _, _, err := Load(write(t, m)); !errors.Is(err, format.ErrCorrupt) {
				t.Fatalf("Load = %v, want ErrCorrupt", err)
			}
		})
	}
}

// The format version is read first: without one the manifest is corrupt,
// and with one this release does not know it is unsupported, whatever the
// rest of the file holds.
func TestLoad_ReadsTheFormatFirst(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, data  string
		corrupt     bool
		unsupported bool
	}{
		{name: "null", data: "null", corrupt: true},
		{name: "missing format", data: `{"generation":1}`, corrupt: true},
		{name: "format zero", data: `{"format":0}`, corrupt: true},
		{name: "future layout", data: fmt.Sprintf(`{"format":%d,"schema":"future layout"}`, CurrentFormat+1), unsupported: true},
		{name: "negative format", data: `{"format":-1}`, unsupported: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, FileName), []byte(tt.data), 0o644); err != nil {
				t.Fatal(err)
			}
			_, _, err := Load(dir)
			if err == nil {
				t.Fatal("Load accepted it")
			}
			if errors.Is(err, format.ErrCorrupt) != tt.corrupt {
				t.Errorf("Load = %v; ErrCorrupt %v, want %v", err, !tt.corrupt, tt.corrupt)
			}
			if errors.Is(err, ErrUnsupportedFormat) != tt.unsupported {
				t.Errorf("Load = %v; unsupported format %v, want %v", err, !tt.unsupported, tt.unsupported)
			}
		})
	}
}

// A format 1 datastore loads, and its next commit makes it format 2: from
// then on it may hold footers releases reading format 1 cannot.
func TestSave_UpgradesFormatOne(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	old := `{"format":1,"generation":1,"schema":{"version":1,"columns":[{"name":"id","type":"int64"}]},"next_segment_id":1,"segments":[]}`
	if err := os.WriteFile(filepath.Join(dir, FileName), []byte(old), 0o644); err != nil {
		t.Fatal(err)
	}
	m, _, err := Load(dir)
	if err != nil {
		t.Fatalf("Load of a format 1 manifest: %v", err)
	}
	if _, err := Save(dir, m); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, FileName))
	if err != nil {
		t.Fatal(err)
	}
	var saved struct{ Format int }
	if err := json.Unmarshal(data, &saved); err != nil || saved.Format != CurrentFormat {
		t.Fatalf("saved format %d (%v), want %d", saved.Format, err, CurrentFormat)
	}
}
