package columnardb_test

import (
	"context"
	"flag"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/IzaanAnwar/columnardb"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
)

// testdata/golden-v2 is a format 2 datastore: version 2 footers, written by
// a release that stores no runs. Like golden-v1, only such a release can
// regenerate it.
var writeGoldenV2 = flag.Bool("write-golden-v2", false, "rewrite testdata/golden-v2 (needs a release that writes format 2 datastores)")

const (
	goldenV2Dir     = "testdata/golden-v2"
	goldenV2Answers = "testdata/golden-v2-answers.txt"
)

// The golden v2 columns add two whose values come in runs, which a release
// that stores runs encodes as such once it rewrites the segments.
var goldenV2Schema = &columnardb.Schema{Columns: append(slices.Clone(goldenSchema.Columns),
	columnardb.Column{Name: "batch", Type: columnardb.Int64},
	columnardb.Column{Name: "zone", Type: columnardb.String},
)}

func goldenV2Row(i int) []any {
	return append(goldenRow(i), int64(i/50), []string{"north", "east", "south", "west"}[i/80%4])
}

var goldenV2Queries = append(slices.Clone(goldenQueries),
	"SELECT zone, COUNT(*), SUM(batch), MIN(batch), MAX(batch) FROM t GROUP BY zone ORDER BY zone",
	"SELECT COUNT(*), SUM(id) FROM t WHERE batch BETWEEN 20 AND 85 AND zone IN ('east', 'west')",
	"SELECT batch, COUNT(*), MIN(id) FROM t WHERE batch >= 80 GROUP BY batch ORDER BY batch",
)

// hasEncoding reports whether any committed chunk's encoding name holds
// name.
func hasEncoding(t *testing.T, db *columnardb.DB, name string) bool {
	t.Helper()
	st, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range st.Columns {
		for enc := range c.Encodings {
			if strings.Contains(enc, name) {
				return true
			}
		}
	}
	return false
}

func manifestFormat(t *testing.T, dir string) int {
	t.Helper()
	m, _, err := manifest.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	return m.Format
}

func TestGoldenV2_Write(t *testing.T) {
	if !*writeGoldenV2 {
		t.Skip("run with -write-golden-v2")
	}
	tmp := t.TempDir()
	writeGolden(t, tmp, goldenV2Schema, goldenV2Row)
	if f := manifestFormat(t, tmp); f != 2 {
		t.Fatalf("this release writes format %d datastores; the golden one must come from one that writes format 2", f)
	}
	for _, v := range footerVersions(t, tmp) {
		if v != 2 {
			t.Fatalf("golden segments must have version 2 footers, not %d", v)
		}
	}
	db, err := columnardb.Open(tmp, goldenOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	answers := goldenAnswersOf(t, db, goldenV2Queries)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(goldenV2Dir); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(goldenV2Dir, os.DirFS(tmp)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(goldenV2Answers, []byte(answers), 0o644); err != nil {
		t.Fatal(err)
	}
}

// The format 2 datastore answers as the release that wrote it did: as it
// is, after compaction stores the segments it rewrites as runs and makes
// the datastore format 3, and after a reopen. A full segment with nothing
// deleted keeps its version 2 footer: compaction does not rewrite it just
// to store runs.
func TestGoldenV2_AnswersAcrossTheUpgrade(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(goldenV2Answers)
	if err != nil {
		t.Fatal(err)
	}
	want := strings.ReplaceAll(string(raw), "\r\n", "\n")
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(goldenV2Dir)); err != nil {
		t.Fatal(err)
	}
	if f := manifestFormat(t, dir); f != 2 {
		t.Fatalf("golden manifest format %d, want 2", f)
	}
	if vs := footerVersions(t, dir); !slices.Equal(vs, []uint32{2, 2, 2}) {
		t.Fatalf("golden footer versions %v, want three version 2 segments", vs)
	}
	db, err := columnardb.Open(dir, goldenOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	check := func(stage string) {
		t.Helper()
		if got := goldenAnswersOf(t, db, goldenV2Queries); got != want {
			t.Fatalf("%s: answers differ from the golden ones:\n%s", stage, got)
		}
	}
	check("format 2")
	if hasEncoding(t, db, "rle") {
		t.Fatal("the golden datastore already stores runs")
	}

	before := segmentFiles(t, dir)
	if _, err := db.Compact(context.Background()); err != nil {
		t.Fatal(err)
	}
	after := segmentFiles(t, dir)
	if len(after) != 2 || after[0] != before[0] {
		t.Fatalf("compaction turned segments %v into %v; want the full one kept and the small ones merged", before, after)
	}
	if !hasEncoding(t, db, "rle") {
		t.Fatal("the merged segment stores no runs")
	}
	if f := manifestFormat(t, dir); f < 3 {
		t.Fatalf("manifest format %d after compaction stored runs, want 3 or later", f)
	}
	check("compacted")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = columnardb.Open(dir, append(goldenOptions(), columnardb.ReadOnly())...)
	if err != nil {
		t.Fatal(err)
	}
	check("reopened")
}
