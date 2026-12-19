package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	columnardb "github.com/IzaanAnwar/columnardb"
)

func runCLI(t *testing.T, stdin string, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := run(context.Background(), args, strings.NewReader(stdin), &out)
	return out.String(), err
}

func mustRun(t *testing.T, args ...string) string {
	t.Helper()
	out, err := runCLI(t, "", args...)
	if err != nil {
		t.Fatalf("columnar %s: %v", strings.Join(args, " "), err)
	}
	return out
}

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// columnTypes lists a datastore's columns as "name:type".
func columnTypes(t *testing.T, dir string) string {
	t.Helper()
	db, err := columnardb.Open(dir, columnardb.ReadOnly())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var parts []string
	for _, c := range db.Schema().Columns {
		parts = append(parts, fmt.Sprintf("%s:%s", c.Name, c.Type))
	}
	return strings.Join(parts, " ")
}

func TestImport_InfersSchemaAndValues(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		file      string
		content   string
		args      []string
		wantTypes string
		query     string
		wantCSV   string
	}{
		{
			name: "csv kinds and empty as null",
			file: "kinds.csv",
			content: "id,price,ok,at,name,blank\n" +
				"1,1.5,true,2026-01-01T00:00:00Z,x,\n" +
				"-2,3,F,2026-01-02,,\n" +
				"3,,,2026-01-02 10:30:00.250,z,\n",
			wantTypes: "id:int64 price:float64 ok:bool at:timestamp name:string blank:string",
			query:     "SELECT id, price, ok, at, name, blank FROM t",
			wantCSV: "id,price,ok,at,name,blank\n" +
				"1,1.5,true,2026-01-01T00:00:00.000Z,x,\n" +
				"-2,3,false,2026-01-02T00:00:00.000Z,,\n" +
				"3,,,2026-01-02T10:30:00.250Z,z,\n",
		},
		{
			name:      "quoted commas, newlines and quotes",
			file:      "quoted.csv",
			content:   "id,note\n1,\"a, b\"\n2,\"line1\nline2\"\r\n3,\"say \"\"hi\"\"\"\n",
			wantTypes: "id:int64 note:string",
			query:     "SELECT note FROM t WHERE id >= 2",
			wantCSV:   "note\n\"line1\nline2\"\n\"say \"\"hi\"\"\"\n",
		},
		{
			name:      "bom, duplicate and odd headers",
			file:      "headers.csv",
			content:   "\ufeffid,id,First Name,1st,,\n1,2,3,4,5,6\n",
			wantTypes: "id:int64 id_2:int64 First_Name:int64 _1st:int64 col:int64 col_2:int64",
			query:     "SELECT id, id_2, col_2 FROM t",
			wantCSV:   "id,id_2,col_2\n1,2,6\n",
		},
		{
			name:      "a late value widens the type",
			file:      "late.csv",
			content:   "n\n1\n2\n2.5\n",
			wantTypes: "n:float64",
			query:     "SELECT sum(n) AS s FROM t",
			wantCSV:   "s\n5.5\n",
		},
		{
			name:      "sample infers from the first rows only",
			file:      "sample.csv",
			content:   "n,s\n1,a\n2,b\n",
			args:      []string{"-sample", "1"},
			wantTypes: "n:int64 s:string",
			query:     "SELECT count(*) AS c FROM t",
			wantCSV:   "c\n2\n",
		},
		{
			name:      "tsv",
			file:      "data.tsv",
			content:   "a\tb\n1\thello, world\n2\t\"quoted\ttab\"\n",
			wantTypes: "a:int64 b:string",
			query:     "SELECT b FROM t",
			wantCSV:   "b\n\"hello, world\"\nquoted\ttab\n",
		},
		{
			name: "jsonl kinds narrow types",
			file: "data.jsonl",
			content: `{"a": 1, "b": "true", "c": {"z": 1, "y": [1, 2]}, "d": true, "e": 1.5, "f": "2026-01-01"}` + "\n\n" +
				`{"a": 2, "b": "x", "e": 2, "g": null}` + "\n",
			wantTypes: "a:int64 b:string c:string d:bool e:float64 f:timestamp g:string",
			query:     "SELECT a, b, c, d, e FROM t",
			wantCSV:   "a,b,c,d,e\n1,true,\"{\"\"z\"\":1,\"\"y\"\":[1,2]}\",true,1.5\n2,x,,,2\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tmp := t.TempDir()
			dir := filepath.Join(tmp, "db")
			src := writeFile(t, tmp, tt.file, tt.content)
			out := mustRun(t, append([]string{"import", dir, src}, tt.args...)...)
			if !strings.HasPrefix(out, "imported ") {
				t.Fatalf("import printed %q", out)
			}
			if got := columnTypes(t, dir); got != tt.wantTypes {
				t.Fatalf("schema %s, want %s", got, tt.wantTypes)
			}
			if got := mustRun(t, "query", dir, tt.query, "-o", "csv"); got != tt.wantCSV {
				t.Fatalf("query output:\n%s\nwant:\n%s", got, tt.wantCSV)
			}
		})
	}
}

// A file spanning many chunks must land in file order, and the first bad
// value in file order must be the one reported.
func TestImport_LargeFileKeepsOrder(t *testing.T) {
	t.Parallel()
	const rows = 3*chunkRows + 123
	var b strings.Builder
	b.WriteString("id,note\n")
	for i := range rows {
		if i%1000 == 0 {
			fmt.Fprintf(&b, "%d,\"multi\nline %d\"\n", i, i)
		} else {
			fmt.Fprintf(&b, "%d,n%d\n", i, i%7)
		}
	}
	tmp := t.TempDir()
	dir := filepath.Join(tmp, "db")
	mustRun(t, "import", dir, writeFile(t, tmp, "big.csv", b.String()))
	out := mustRun(t, "query", dir, "SELECT id FROM t", "-o", "csv")
	ids := strings.Split(strings.TrimSpace(out), "\n")[1:]
	if len(ids) != rows {
		t.Fatalf("got %d rows, want %d", len(ids), rows)
	}
	for i, id := range ids {
		if id != fmt.Sprint(i) {
			t.Fatalf("row %d holds id %s", i, id)
		}
	}

	bad := strings.Replace(b.String(), "\n40000,", "\n40000x,", 1)
	bad = strings.Replace(bad, "\n45000,", "\n45000x,", 1)
	_, err := runCLI(t, "", "import", dir, writeFile(t, tmp, "bad.csv", bad))
	// Rows 0 to 39999 sit on lines 2 onward, plus one extra line for each
	// of the 40 multi-line notes before row 40000.
	want := `bad.csv: line 40042, column "id": "40000x" is not an integer`
	if err == nil || !strings.HasSuffix(err.Error(), want) {
		t.Fatalf("got error %v, want one ending %q", err, want)
	}
}

func TestImport_Errors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		first   string
		second  string
		args    []string
		wantErr string
	}{
		{
			name:    "type mismatch names the line",
			first:   "n,s\n1,a\n",
			second:  "n,s\n2,b\n\nabc,c\n",
			wantErr: `second.csv: line 4, column "n": "abc" is not an integer`,
		},
		{
			name:    "unknown column",
			first:   "n\n1\n",
			second:  "n,extra\n2,3\n",
			wantErr: `second.csv: column "extra" is not in the schema`,
		},
		{
			name:    "wrong field count",
			first:   "n,s\n1,a\n",
			second:  "n,s\n2,b\n3\n",
			wantErr: "second.csv: line 3: 1 fields, but the header has 2",
		},
		{
			name:    "bad quoting",
			first:   "n,s\n1,a\n",
			second:  "n,s\n2,b\"c\n",
			wantErr: `second.csv: line 2, column 4: bare " in a field that is not quoted`,
		},
		{
			name:    "sort-by on an existing datastore",
			first:   "n\n1\n",
			second:  "n\n2\n",
			args:    []string{"-sort-by", "n"},
			wantErr: "-sort-by applies only when creating a datastore",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tmp := t.TempDir()
			dir := filepath.Join(tmp, "db")
			mustRun(t, "import", dir, writeFile(t, tmp, "first.csv", tt.first))
			args := append([]string{"import", dir, writeFile(t, tmp, "second.csv", tt.second)}, tt.args...)
			_, err := runCLI(t, "", args...)
			if err == nil || !strings.HasSuffix(err.Error(), tt.wantErr) {
				t.Fatalf("got error %v, want one ending %q", err, tt.wantErr)
			}
		})
	}
}

func TestImport_IntoExistingAndFromStdin(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	dir := filepath.Join(tmp, "db")
	mustRun(t, "import", dir, writeFile(t, tmp, "a.csv", "id,v\n1,1.5\n2,2.5\n"))
	// Columns may come in another order, and missing ones become null.
	mustRun(t, "import", dir, writeFile(t, tmp, "b.csv", "v,id\n10,3\n"), writeFile(t, tmp, "c.csv", "id\n4\n"))
	if _, err := runCLI(t, "id,v\n5,1\n", "import", dir, "-", "-format", "csv"); err != nil {
		t.Fatal(err)
	}
	got := mustRun(t, "query", dir, "SELECT id, v FROM t", "-o", "csv")
	want := "id,v\n1,1.5\n2,2.5\n3,10\n4,\n5,1\n"
	if got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
	if _, err := runCLI(t, "id\n1\n", "import", dir, "-"); err == nil || !strings.Contains(err.Error(), "needs -format") {
		t.Fatalf("stdin without -format: got %v", err)
	}
}

// Importing standard input into a datastore that exists needs no type
// inference, so the input streams straight into the load: nothing is
// written to the temporary directory, which here does not exist.
func TestImport_StdinIntoExistingStreams(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	mustRun(t, "import", dir, writeFile(t, filepath.Dir(dir), "a.csv", "id,v\n1,1.5\n"))
	missing := filepath.Join(t.TempDir(), "missing")
	for _, env := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(env, missing)
	}
	if _, err := runCLI(t, "id,v\n2,2.5\n3,\n", "import", dir, "-", "-format", "csv"); err != nil {
		t.Fatal(err)
	}
	if got, want := mustRun(t, "query", dir, "SELECT id, v FROM t", "-o", "csv"), "id,v\n1,1.5\n2,2.5\n3,\n"; got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

// newStore imports a small fixed table and returns its directory.
func newStore(t *testing.T) string {
	t.Helper()
	tmp := t.TempDir()
	dir := filepath.Join(tmp, "db")
	src := writeFile(t, tmp, "t.csv", "id,city,amount\n1,Oslo,5682153.71\n2,Lima,\n3,Oslo,2.5\n")
	mustRun(t, "import", dir, src)
	return dir
}

func TestQuery_OutputModes(t *testing.T) {
	t.Parallel()
	dir := newStore(t)
	const sql = "SELECT id, city, amount FROM t WHERE id <= 2"
	tests := []struct {
		mode string
		want string
	}{
		{"table", "" +
			"id │ city │ amount\n" +
			"───┼──────┼───────────\n" +
			" 1 │ Oslo │ 5682153.71\n" +
			" 2 │ Lima │       NULL\n" +
			"(2 rows)\n"},
		{"csv", "id,city,amount\n1,Oslo,5682153.71\n2,Lima,\n"},
		{"jsonl", `{"amount":5682153.71,"city":"Oslo","id":1}` + "\n" + `{"amount":null,"city":"Lima","id":2}` + "\n"},
	}
	for _, tt := range tests {
		t.Run(tt.mode, func(t *testing.T) {
			t.Parallel()
			if got := mustRun(t, "query", dir, sql, "-o", tt.mode); got != tt.want {
				t.Fatalf("got\n%s\nwant\n%s", got, tt.want)
			}
		})
	}
	if _, err := runCLI(t, "", "query", dir, sql, "-o", "xml"); err == nil {
		t.Fatal("an unknown output mode was accepted")
	}
}

// TestQuery_DuplicateOutputNames checks that JSONL, whose objects cannot
// hold a key twice, refuses outputs sharing a name before writing a row,
// while CSV and table output keep every column.
func TestQuery_DuplicateOutputNames(t *testing.T) {
	t.Parallel()
	dir := newStore(t)
	const sql = "SELECT COUNT(*), COUNT(*) FROM t WHERE id <= 2"
	out, err := runCLI(t, "", "query", dir, sql, "-o", "jsonl")
	want := `output column "count(*)" appears twice; give one an alias with AS`
	if err == nil || !strings.Contains(err.Error(), want) || out != "" {
		t.Fatalf("jsonl: out %q, err %v, want no output and %q", out, err, want)
	}
	if got := mustRun(t, "query", dir, sql, "-o", "csv"); got != "count(*),count(*)\n2,2\n" {
		t.Fatalf("csv: got %q", got)
	}
	if got := mustRun(t, "query", dir, "SELECT COUNT(*) AS n, COUNT(*) AS m FROM t WHERE id <= 2", "-o", "jsonl"); got != `{"m":2,"n":2}`+"\n" {
		t.Fatalf("aliased jsonl: got %q", got)
	}
}

func TestAdminCommands(t *testing.T) {
	t.Parallel()
	dir := newStore(t)
	steps := []struct {
		args []string
		want []string
	}{
		{[]string{"schema", dir}, []string{"id      int64\n", "city    string\n", "amount  float64\n"}},
		{[]string{"stats", dir}, []string{"rows      3\n", "segments  1\n", "city "}},
		{[]string{"verify", dir}, []string{"ok: every checksum matches"}},
		{[]string{"delete", dir, "city", "=", "'Oslo'"}, []string{"deleted 2 rows\n"}},
		{[]string{"stats", dir}, []string{"deleted   2 (run compact to reclaim)\n"}},
		{[]string{"compact", dir}, []string{"2 deleted rows dropped\n"}},
		{[]string{"query", dir, "SELECT count(*) AS n FROM t", "-o", "csv"}, []string{"n\n1\n"}},
		{[]string{"verify", dir}, []string{"ok: every checksum matches"}},
	}
	for _, s := range steps {
		out := mustRun(t, s.args...)
		for _, w := range s.want {
			if !strings.Contains(out, w) {
				t.Fatalf("columnar %s printed\n%s\nwant it to contain %q", strings.Join(s.args, " "), out, w)
			}
		}
	}
}

func TestShell(t *testing.T) {
	t.Parallel()
	dir := newStore(t)
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{"multi-line statement", ".mode csv\nSELECT count(*) AS n\nFROM t;\n", "n\n3\n"},
		{"statement without a semicolon", ".mode csv\nSELECT max(id) AS m FROM t", "m\n3\n"},
		{"error keeps the shell going", ".mode csv\nSELECT nope FROM t;\nSELECT min(id) AS m FROM t;\n", "unknown column"},
		{"quit stops reading", ".mode csv\n.quit\nSELECT 1 AS x FROM t;\n", ""},
		{"unknown command", ".bogus\n", "unknown command .bogus"},
		{"bad mode", ".mode xml\n", "usage: .mode table|csv|jsonl"},
		{"schema", ".schema\n", "city    string\n"},
		{"stats", ".stats\n", "rows      3\n"},
		{"timer", ".timer on\n.mode csv\nSELECT count(*) AS n FROM t;\n", "1 rows in "},
		{"help", ".help\n", "statements end with"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			out, err := runCLI(t, tt.input, "shell", dir)
			if err != nil {
				t.Fatal(err)
			}
			if tt.want == "" && out != "" || !strings.Contains(out, tt.want) {
				t.Fatalf("shell printed\n%s\nwant it to contain %q", out, tt.want)
			}
		})
	}
}

func TestRun_UsageErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"unknown command", []string{"frobnicate"}, `unknown command "frobnicate"`},
		{"missing arguments", []string{"query", "dir"}, "query needs 2 argument(s)"},
		{"unknown format", []string{"import", "dir", "data.xml"}, `unknown format ""`},
		{"missing datastore", []string{"stats", "/nonexistent/columnar/db"}, "no datastore"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := runCLI(t, "", tt.args...)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got error %v, want it to contain %q", err, tt.want)
			}
		})
	}
	if out := mustRun(t, "help"); !strings.Contains(out, "usage:") {
		t.Fatalf("help printed %q", out)
	}
}

// Each file fills only its own columns; the rest of the inferred schema
// must come out null rather than leave the batches ragged.
func TestImport_FilesWithDifferentHeaders(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	dir := filepath.Join(tmp, "db")
	mustRun(t, "import", dir, writeFile(t, tmp, "x.csv", "x\n1\n"), writeFile(t, tmp, "y.csv", "y\n2\n"), writeFile(t, tmp, "z.jsonl", `{"z":"a"}`+"\n"))
	got := mustRun(t, "query", dir, "SELECT x, y, z FROM t", "-o", "csv")
	if want := "x,y,z\n1,,\n,2,\n,,a\n"; got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

func TestImport_MissingRequiredColumn(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		file    string
		content string
		wantErr string
	}{
		{"csv header without it", "a.csv", "v\n1\n", `a.csv: column "id" is not nullable but the input has no such column`},
		{"csv empty value", "b.csv", "id,v\n1,2\n,3\n", `b.csv: line 3, column "id": no value, but the column is not nullable`},
		{"jsonl row without it", "c.jsonl", `{"v":1,"id":1}` + "\n" + `{"v":2}` + "\n", `c.jsonl: line 2, column "id": no value, but the column is not nullable`},
		{"jsonl column never seen", "e.jsonl", `{"v":1}` + "\n", `e.jsonl: line 1, column "id": no value, but the column is not nullable`},
		{"jsonl explicit null", "d.jsonl", `{"id":null}` + "\n", `d.jsonl: line 1, column "id": no value, but the column is not nullable`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tmp := t.TempDir()
			dir := filepath.Join(tmp, "db")
			schema := writeFile(t, tmp, "schema.json", `{"version":1,"columns":[{"name":"id","type":"int64","nullable":false},{"name":"v","type":"int64","nullable":true}]}`)
			mustRun(t, "create", dir, schema)
			_, err := runCLI(t, "", "import", dir, writeFile(t, tmp, tt.file, tt.content))
			if err == nil || !strings.HasSuffix(err.Error(), tt.wantErr) {
				t.Fatalf("got error %v, want one ending %q", err, tt.wantErr)
			}
		})
	}
}

func TestImport_JSONLRejectsAmbiguousLines(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		content string
		wantErr string
	}{
		{"two objects on a line", `{"x":1} {"x":2}` + "\n", "line 1: invalid character '{' after top-level value"},
		{"null line", `{"x":1}` + "\nnull\n", "line 2: not a JSON object"},
		{"keys that sanitize alike", `{"a-b":1,"a_b":2}` + "\n", `line 1: keys "a-b" and "a_b" both become column "a_b"`},
		{"repeated key", `{"a":1,"a":2}` + "\n", `line 1: key "a" appears twice`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tmp := t.TempDir()
			_, err := runCLI(t, "", "import", filepath.Join(tmp, "db"), writeFile(t, tmp, "in.jsonl", tt.content))
			if err == nil || !strings.HasSuffix(err.Error(), tt.wantErr) {
				t.Fatalf("got error %v, want one ending %q", err, tt.wantErr)
			}
		})
	}
}

// Data must not drive the terminal: control characters print escaped.
func TestQuery_TableEscapesControlCharacters(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	dir := filepath.Join(tmp, "db")
	mustRun(t, "import", dir, writeFile(t, tmp, "in.jsonl", `{"s":"a\u001b[2Jb\tc\nd\u0085e"}`+"\n"))
	got := mustRun(t, "query", dir, "SELECT s FROM t")
	want := "s\n──────────────────────\n" + `a\x1b[2Jb\tc\nd\u0085e` + "\n(1 row)\n"
	if got != want {
		t.Fatalf("got\n%q\nwant\n%q", got, want)
	}
}

// The library makes only the datastore's own directory; the CLI makes the
// missing ones above it.
func TestCreateAndImport_MakeMissingParents(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	schemaPath := writeFile(t, base, "schema.json", `{"version":1,"columns":[{"name":"id","type":"int64"}]}`)
	created := filepath.Join(base, "a", "b", "created")
	mustRun(t, "create", created, schemaPath)
	data := writeFile(t, base, "rows.csv", "id\n1\n2\n")
	imported := filepath.Join(base, "c", "d", "imported")
	mustRun(t, "import", imported, data)
	for _, dir := range []string{created, imported} {
		if got := columnTypes(t, dir); got != "id:int64" {
			t.Fatalf("%s has columns %q, want id:int64", dir, got)
		}
	}
}
