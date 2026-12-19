package main

import (
	"bytes"
	"encoding/csv"
	"errors"
	"io"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

// splitCSV cuts input into chunks of want records, reading through r, and
// parses every chunk on its own, the way an import does.
func splitCSV(r io.Reader, comma byte, want int) ([][]string, error) {
	c := newChunker(r, newCSVScanner(comma))
	var out [][]string
	for {
		ch, err := c.next(want)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		p := csvParser{comma: comma, lenient: comma != ',', line: ch.line}
		text := string(ch.data)
		rows := 0
		for pos := 0; ; {
			next, ok, err := p.record(text, pos)
			if err != nil {
				return nil, err
			}
			if !ok {
				break
			}
			out = append(out, slices.Clone(p.fields))
			rows++
			pos = next
		}
		if rows != ch.rows {
			return nil, errors.New("chunk record count disagrees with its parse")
		}
	}
}

// lfOnly rewrites CRLF to LF in every field, as encoding/csv does inside
// quoted fields, so records can be compared with its for their structure.
func lfOnly(recs [][]string) [][]string {
	out := make([][]string, len(recs))
	for i, r := range recs {
		out[i] = make([]string, len(r))
		for j, f := range r {
			out[i][j] = strings.ReplaceAll(f, "\r\n", "\n")
		}
	}
	return out
}

func readStdlib(input string, comma byte) ([][]string, error) {
	r := csv.NewReader(strings.NewReader(input))
	r.Comma = rune(comma)
	r.FieldsPerRecord = -1
	r.LazyQuotes = comma != ','
	return r.ReadAll()
}

func TestCSVParser_MatchesEncodingCSV(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		in    string
		comma byte
	}{
		{"plain", "a,b\n1,2\n", ','},
		{"crlf", "a,b\r\n1,2\r\n", ','},
		{"blank lines", "a,b\n\n1,2\n\r\n\n3,4\n", ','},
		{"no final newline", "a,b\n1,2", ','},
		{"carriage return at eof", "a,b\n1,2\r", ','},
		{"quoted comma", "a,b\n\"x,y\",z\n", ','},
		{"quoted newline", "a,b\n\"line1\nline2\",2\n3,4\n", ','},
		{"quoted crlf", "a,b\r\n\"line1\r\nline2\",2\r\n", ','},
		{"escaped quotes", "a\n\"he said \"\"hi\"\"\"\n", ','},
		{"empty quoted", "\"\",x\n", ','},
		{"trailing comma", "a,\n,\n", ','},
		{"quoted then crlf", "\"a\"\r\n\"b\"\r\n", ','},
		{"utf8", "név,城市\nÅsa,東京\n", ','},
		{"bare quote", "a\"b,c\n", ','},
		{"space before quote", " \"a\",b\n", ','},
		{"unterminated quote", "\"abc\n", ','},
		{"text after quote", "\"abc\"d,e\n", ','},
		{"tsv", "a\tb\n1\t2\n", '\t'},
		{"tsv stray quotes", "a\"b\tc\n\"a\"b\"\td\n", '\t'},
		{"tsv quoted tab", "\"a\tb\"\tc\n", '\t'},
		{"tsv unterminated", "\"abc\td\n", '\t'},
		{"tsv cr after quote", "\"a\"\rb\nc\"\n7\n", '\t'},
		{"lone cr at eof", "n\n1\n\r", ','},
		{"tsv open quote then cr at eof", "v\n\"\r", '\t'},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			want, wantErr := readStdlib(tt.in, tt.comma)
			for _, chunkRows := range []int{1, 2, 1000} {
				got, err := splitCSV(iotest.OneByteReader(strings.NewReader(tt.in)), tt.comma, chunkRows)
				if (err != nil) != (wantErr != nil) {
					t.Fatalf("chunks of %d: error %v, encoding/csv error %v", chunkRows, err, wantErr)
				}
				if err == nil && !slices.EqualFunc(lfOnly(got), want, slices.Equal) {
					t.Fatalf("chunks of %d: got %q, encoding/csv gives %q", chunkRows, got, want)
				}
			}
		})
	}
}

// Random fields full of delimiters, quotes and line breaks, written by
// encoding/csv, must come back the same however the input is chunked.
func TestCSVParser_RandomRoundTrip(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(3, 4))
	alphabet := []string{"a", "b", ",", "\"", "\n", "\r\n", " ", "é", "\t"}
	for _, comma := range []byte{',', '\t'} {
		var buf bytes.Buffer
		w := csv.NewWriter(&buf)
		w.Comma = rune(comma)
		w.UseCRLF = comma == '\t'
		var want [][]string
		for range 2000 {
			row := make([]string, 4)
			for i := range row {
				var b strings.Builder
				for range rng.IntN(6) {
					b.WriteString(alphabet[rng.IntN(len(alphabet))])
				}
				row[i] = b.String()
			}
			if strings.Join(row, "") == "" {
				row[0] = "x"
			}
			want = append(want, row)
		}
		if err := w.WriteAll(want); err != nil {
			t.Fatal(err)
		}
		expected, err := readStdlib(buf.String(), comma)
		if err != nil {
			t.Fatal(err)
		}
		for _, chunkRows := range []int{1, 7, 500} {
			got, err := splitCSV(iotest.HalfReader(bytes.NewReader(buf.Bytes())), comma, chunkRows)
			if err != nil {
				t.Fatalf("comma %q, chunks of %d: %v", comma, chunkRows, err)
			}
			if !slices.EqualFunc(lfOnly(got), expected, slices.Equal) {
				t.Fatalf("comma %q, chunks of %d: records differ from encoding/csv", comma, chunkRows)
			}
			if comma == ',' && !slices.EqualFunc(got, want, slices.Equal) {
				t.Fatalf("chunks of %d: records differ from the ones written", chunkRows)
			}
		}
	}
}

// Quote errors are reported where encoding/csv reports them: on the line
// the bad quote is on, and an unterminated quote at the end of the line
// its field ends on.
// Errors are placed where encoding/csv places them, whatever line breaks
// end the input and wherever reads split them.
func TestCSVParser_ErrorPositionMatchesEncodingCSV(t *testing.T) {
	t.Parallel()
	prefixes := []string{"", "h\n", "h\r\n", "h\n\n"}
	bodies := []string{`"abc`, `x"y`, `"ab"c`, "\"a\nb\"c", "\"a\r\nb", `"`}
	endings := []string{"", "\n", "\r\n", "\r", "\n\r", "\r\n\r", "\n\n", "\r\r", "\n\r\n"}
	readers := map[string]func(string) io.Reader{
		"whole":    func(s string) io.Reader { return strings.NewReader(s) },
		"one byte": func(s string) io.Reader { return iotest.OneByteReader(strings.NewReader(s)) },
	}
	for _, prefix := range prefixes {
		for _, body := range bodies {
			for _, ending := range endings {
				in := prefix + body + ending
				_, stdErr := readStdlib(in, ',')
				var want *csv.ParseError
				if !errors.As(stdErr, &want) {
					t.Fatalf("%q: encoding/csv gives %v, want a parse error", in, stdErr)
				}
				for name, reader := range readers {
					_, err := splitCSV(reader(in), ',', chunkRows)
					var got *parseError
					if !errors.As(err, &got) {
						t.Fatalf("%q read %s: got %v, want %v", in, name, err, want)
					}
					if got.start != want.StartLine || got.line != want.Line || got.column != want.Column {
						t.Errorf("%q read %s: got record line %d, line %d, column %d; encoding/csv gives %d, %d, %d",
							in, name, got.start, got.line, got.column, want.StartLine, want.Line, want.Column)
					}
				}
			}
		}
	}
}

func TestImport_QuoteErrorPosition(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"bad quote on a later line", "a,b\n\"one\ntwo\"oops,3\n", `line 3, column 4 (record from line 2): extraneous or missing " in a quoted field`},
		{"unterminated at eof", "a\n\"abc\n", `line 2, column 6: extraneous or missing " in a quoted field`},
		{"unterminated at eof after crlf", "a\r\n\"abc\r\n", `line 2, column 6: extraneous or missing " in a quoted field`},
		{"unterminated before a lone cr at eof", "a\n\"abc\n\r", `line 2, column 6: extraneous or missing " in a quoted field`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tmp := t.TempDir()
			_, err := runCLI(t, "", "import", filepath.Join(tmp, "db"), writeFile(t, tmp, "in.csv", tt.in))
			if err == nil || !strings.HasSuffix(err.Error(), "in.csv: "+tt.want) {
				t.Fatalf("got error %v, want one ending %q", err, tt.want)
			}
		})
	}
}

// Input with no header, whatever it holds instead, is reported as empty.
func TestImport_EmptyInput(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, in string }{
		{"no bytes", ""},
		{"blank lines", "\n\n"},
		{"crlf blank lines", "\r\n\r\n"},
		{"only a byte order mark", "\ufeff"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tmp := t.TempDir()
			_, err := runCLI(t, "", "import", filepath.Join(tmp, "db"), writeFile(t, tmp, "in.csv", tt.in))
			if err == nil || !strings.HasSuffix(err.Error(), "in.csv: the input is empty") {
				t.Fatalf("got %v, want an error ending in.csv: the input is empty", err)
			}
		})
	}
}

// The eight-bytes-at-a-time field scan stops where a byte-by-byte scan
// does, for every stop byte at every offset and in both modes.
func TestCSVParser_FieldEndMatchesByteScan(t *testing.T) {
	t.Parallel()
	for _, comma := range []byte{',', '\t'} {
		for _, lenient := range []bool{false, true} {
			p := csvParser{comma: comma, lenient: lenient}
			for _, stop := range []byte{comma, '\n', '"', '\r', 0x80, 0xff, 0} {
				for n := range 40 {
					for at := range n + 1 {
						b := []byte(strings.Repeat("x", n))
						if at < n {
							b[at] = stop
						}
						s := string(b)
						for pos := range min(n, 9) + 1 {
							want := pos
							for want < len(s) && s[want] != comma && s[want] != '\n' && (lenient || s[want] != '"') {
								want++
							}
							if got := p.fieldEnd(s, pos); got != want {
								t.Fatalf("comma %q lenient %v: fieldEnd(%q, %d) = %d, want %d", comma, lenient, s, pos, got, want)
							}
						}
					}
				}
			}
		}
	}
}

// Many short quoted fields ahead of one long field on the same line must
// not search the long field for a newline once per short field. The long
// field is sized so that searching it once per short field costs over a
// thousand times the linear scan, which puts the time bound far from both
// on a loaded machine under -race.
func TestCSVScanner_WideQuotedLineIsLinear(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	for range 8192 {
		b.WriteString(`"x",`)
	}
	b.WriteString(`"` + strings.Repeat("y", 16<<20) + "\"\n")
	buf := []byte(b.String())
	start := time.Now()
	end, isRecord, ok := newCSVScanner(',').next(buf, false)
	if !ok || !isRecord || end != len(buf) {
		t.Fatalf("got end %d, record %v, ok %v; want the whole %d-byte line", end, isRecord, ok, len(buf))
	}
	if d := time.Since(start); d > 150*time.Millisecond {
		t.Fatalf("scanning one %d-byte line took %s", len(buf), d)
	}
}

// A quoted empty field is an empty string; only an unquoted one is no value.
func TestImport_QuotedEmptyFieldIsAnEmptyString(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	dir := filepath.Join(tmp, "db")
	if _, err := runCLI(t, "", "import", dir, writeFile(t, tmp, "in.csv", "id,s\n1,\"\"\n2,\n3,x\n")); err != nil {
		t.Fatal(err)
	}
	out, err := runCLI(t, "", "query", dir, "SELECT COUNT(*) FROM t WHERE s IS NULL", "-o", "csv")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(out); !strings.HasSuffix(got, "\n1") {
		t.Fatalf("rows with no value:\n%s\nwant 1 (only the unquoted empty field)", got)
	}
}

// A quoted empty field in a column that is not text is no value, as tools
// that quote every field write a missing number.
func TestImport_QuotedEmptyNumberIsNoValue(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	dir := filepath.Join(tmp, "db")
	if _, err := runCLI(t, "", "import", dir, writeFile(t, tmp, "in.csv", "\"id\",\"n\"\n\"1\",\"\"\n\"2\",\"5\"\n")); err != nil {
		t.Fatal(err)
	}
	out, err := runCLI(t, "", "query", dir, "SELECT COUNT(*), SUM(n) FROM t WHERE n IS NULL OR n = 5", "-o", "csv")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(out); !strings.HasSuffix(got, "\n2,5") {
		t.Fatalf("got\n%s\nwant n inferred as a number with one missing value: 2,5", got)
	}
}

// Only CSV has quoting: in TSV "" is still no value, and a JSONL "" string
// is a value that inference and loading keep.
func TestImport_EmptyFieldsOutsideCSVKeepTheirMeaning(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, file, in, query, want string }{
		{"tsv quoted empty", "a.tsv", "id\ts\n1\t\"\"\n2\t\n3\tx\n", "SELECT COUNT(*) FROM t WHERE s IS NULL", "\n2"},
		{"jsonl empty string beside a number", "b.jsonl", `{"n":""}` + "\n" + `{"n":5}` + "\n", "SELECT COUNT(*) FROM t WHERE n = ''", "\n1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tmp := t.TempDir()
			dir := filepath.Join(tmp, "db")
			if _, err := runCLI(t, "", "import", dir, writeFile(t, tmp, tt.file, tt.in)); err != nil {
				t.Fatal(err)
			}
			out, err := runCLI(t, "", "query", dir, tt.query, "-o", "csv")
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.TrimSpace(out); !strings.HasSuffix(got, tt.want) {
				t.Fatalf("got\n%s\nwant it to end %q", got, tt.want)
			}
		})
	}
}

// The bytes between a field's quotes are its value: a CRLF inside one is
// kept, as RFC 4180 has it, not rewritten to LF as encoding/csv does.
func TestImport_QuotedCRLFIsKept(t *testing.T) {
	t.Parallel()
	for _, in := range []struct{ file, text string }{
		{"in.csv", "id,s\r\n1,\"a\r\nb\"\r\n2,\"c\nd\"\r\n"},
		{"in.tsv", "id\ts\r\n1\t\"a\r\nb\"\r\n2\t\"c\nd\"\r\n"},
	} {
		t.Run(in.file, func(t *testing.T) {
			t.Parallel()
			tmp := t.TempDir()
			dir := filepath.Join(tmp, "db")
			if _, err := runCLI(t, "", "import", dir, writeFile(t, tmp, in.file, in.text)); err != nil {
				t.Fatal(err)
			}
			out, err := runCLI(t, "", "query", dir, "SELECT COUNT(*) FROM t WHERE s = 'a\r\nb' OR s = 'c\nd'", "-o", "csv")
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.TrimSpace(out); !strings.HasSuffix(got, "\n2") {
				t.Fatalf("got\n%s\nwant both rows found by their own line breaks", got)
			}
		})
	}
}
