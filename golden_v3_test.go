package columnardb_test

import (
	"context"
	"flag"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/IzaanAnwar/columnardb"
)

// testdata/golden-v3 is a format 3 datastore: it stores runs, and no
// block dictionaries. Only a release that writes format 3 datastores can
// regenerate it.
var writeGoldenV3 = flag.Bool("write-golden-v3", false, "rewrite testdata/golden-v3 (needs a release that writes format 3 datastores)")

const (
	goldenV3Dir     = "testdata/golden-v3"
	goldenV3Answers = "testdata/golden-v3-answers.txt"
)

// The golden v3 columns add one of few wide values in no order, which a
// release that stores block dictionaries encodes as one once it rewrites
// the segments.
var goldenV3Schema = &columnardb.Schema{Columns: append(slices.Clone(goldenV2Schema.Columns),
	columnardb.Column{Name: "hash", Type: columnardb.Int64},
)}

func goldenV3Row(i int) []any {
	return append(goldenV2Row(i), int64(i*7%40)*(math.MaxInt64/40)-math.MaxInt64/2)
}

var goldenV3Queries = append(slices.Clone(goldenV2Queries),
	"SELECT hash, COUNT(*), MIN(id), MAX(batch) FROM t GROUP BY hash ORDER BY hash",
	"SELECT COUNT(*), SUM(id), MIN(hash), MAX(hash), AVG(hash) FROM t WHERE hash BETWEEN -2000000000000000000 AND 3000000000000000000",
	"SELECT COUNT(*), MIN(hash) FROM t WHERE hash IN (-4611686018427387903, -691752902764108188, 2075258708292324552, 7) AND id > 100",
	"SELECT zone, MIN(hash), MAX(hash) FROM t WHERE id > 4000 GROUP BY zone ORDER BY zone",
)

func TestGoldenV3_Write(t *testing.T) {
	if !*writeGoldenV3 {
		t.Skip("run with -write-golden-v3")
	}
	tmp := t.TempDir()
	writeGolden(t, tmp, goldenV3Schema, goldenV3Row)
	if f := manifestFormat(t, tmp); f != 3 {
		t.Fatalf("this release writes format %d datastores; the golden one must come from one that writes format 3", f)
	}
	db, err := columnardb.Open(tmp, goldenOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	if !hasEncoding(t, db, "rle") {
		t.Fatal("the golden datastore stores no runs")
	}
	answers := goldenAnswersOf(t, db, goldenV3Queries)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(goldenV3Dir); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(goldenV3Dir, os.DirFS(tmp)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(goldenV3Answers, []byte(answers), 0o644); err != nil {
		t.Fatal(err)
	}
}

// The format 3 datastore answers as the release that wrote it did: as it
// is, after compaction stores block dictionaries in the segments it
// rewrites and makes the datastore format 4, and after a reopen. A full
// segment with nothing deleted is kept as it is.
func TestGoldenV3_AnswersAcrossTheUpgrade(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(goldenV3Answers)
	if err != nil {
		t.Fatal(err)
	}
	want := strings.ReplaceAll(string(raw), "\r\n", "\n")
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(goldenV3Dir)); err != nil {
		t.Fatal(err)
	}
	if f := manifestFormat(t, dir); f != 3 {
		t.Fatalf("golden manifest format %d, want 3", f)
	}
	db, err := columnardb.Open(dir, goldenOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	check := func(stage string) {
		t.Helper()
		if got := goldenAnswersOf(t, db, goldenV3Queries); got != want {
			t.Fatalf("%s: answers differ from the golden ones:\n%s", stage, got)
		}
	}
	check("format 3")
	if !hasEncoding(t, db, "rle") || hasEncoding(t, db, "intdict") {
		t.Fatal("the golden datastore must store runs and no block dictionaries")
	}

	before := segmentFiles(t, dir)
	if _, err := db.Compact(context.Background()); err != nil {
		t.Fatal(err)
	}
	after := segmentFiles(t, dir)
	if len(after) != 2 || after[0] != before[0] {
		t.Fatalf("compaction turned segments %v into %v; want the full one kept and the small ones merged", before, after)
	}
	if !hasEncoding(t, db, "intdict") {
		t.Fatal("the merged segment stores no block dictionary")
	}
	if f := manifestFormat(t, dir); f < 4 {
		t.Fatalf("manifest format %d after compaction stored block dictionaries, want 4 or later", f)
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
