package main

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	columnardb "github.com/IzaanAnwar/columnardb"
)

func validMode(m string) bool { return m == "table" || m == "csv" || m == "jsonl" }

func writeResult(out io.Writer, res *columnardb.Result, mode string) error {
	w := bufio.NewWriterSize(out, 64<<10)
	var err error
	switch mode {
	case "csv":
		err = writeCSV(w, res)
	case "jsonl":
		err = writeJSONL(w, res)
	default:
		writeTable(w, res)
	}
	if err != nil {
		return err
	}
	return w.Flush()
}

func formatValue(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case float64:
		return formatFloat(x)
	case time.Time:
		return x.Format("2006-01-02T15:04:05.000Z07:00")
	}
	return fmt.Sprint(v)
}

// formatFloat prints plain decimals for the magnitudes people read as
// amounts and exponents only for the very large or very small.
func formatFloat(x float64) string {
	if a := math.Abs(x); a == 0 || a >= 1e-6 && a < 1e15 {
		return strconv.FormatFloat(x, 'f', -1, 64)
	}
	return strconv.FormatFloat(x, 'g', -1, 64)
}

func isNumeric(t columnardb.ColumnType) bool {
	return t == columnardb.Int64 || t == columnardb.Float64
}

func writeTable(w io.Writer, res *columnardb.Result) {
	widths := make([]int, len(res.Columns))
	cells := make([][]string, res.Len())
	for c, col := range res.Columns {
		widths[c] = utf8.RuneCountInString(escapeControls(col.Name))
	}
	for r := range cells {
		row := make([]string, len(res.Columns))
		for c := range res.Columns {
			row[c] = escapeControls(formatValue(res.Value(r, c)))
			widths[c] = max(widths[c], utf8.RuneCountInString(row[c]))
		}
		cells[r] = row
	}
	line := func(vals []string, alignRight func(int) bool) {
		for c, v := range vals {
			pad := strings.Repeat(" ", widths[c]-utf8.RuneCountInString(v))
			if c > 0 {
				io.WriteString(w, " │ ")
			}
			if alignRight(c) {
				io.WriteString(w, pad+v)
			} else if c == len(vals)-1 {
				io.WriteString(w, v)
			} else {
				io.WriteString(w, v+pad)
			}
		}
		io.WriteString(w, "\n")
	}
	names := make([]string, len(res.Columns))
	rule := make([]string, len(res.Columns))
	for c, col := range res.Columns {
		names[c] = escapeControls(col.Name)
		rule[c] = strings.Repeat("─", widths[c])
	}
	never := func(int) bool { return false }
	line(names, never)
	io.WriteString(w, strings.Join(rule, "─┼─")+"\n")
	for _, row := range cells {
		line(row, func(c int) bool { return isNumeric(res.Columns[c].Type) })
	}
	fmt.Fprintf(w, "(%d row%s)\n", res.Len(), plural(res.Len()))
}

// escapeControls makes control characters and invalid UTF-8 visible, so
// data cannot move the cursor, clear the screen or break the table's rows.
func escapeControls(s string) string {
	if utf8.ValidString(s) && !strings.ContainsFunc(s, unicode.IsControl) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\t':
			b.WriteString(`\t`)
		case r == '\r':
			b.WriteString(`\r`)
		case r == utf8.RuneError && size == 1, r < utf8.RuneSelf && unicode.IsControl(r):
			fmt.Fprintf(&b, `\x%02x`, s[i])
		case unicode.IsControl(r):
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

func writeCSV(w io.Writer, res *columnardb.Result) error {
	cw := csv.NewWriter(w)
	row := make([]string, len(res.Columns))
	for c, col := range res.Columns {
		row[c] = col.Name
	}
	if err := cw.Write(row); err != nil {
		return err
	}
	for r := 0; r < res.Len(); r++ {
		for c := range res.Columns {
			if res.IsNull(r, c) {
				row[c] = ""
			} else {
				row[c] = formatValue(res.Value(r, c))
			}
		}
		if err := cw.Write(row); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

// writeJSONL writes a JSON object per row. An object cannot hold a key
// twice, so outputs sharing a name are refused rather than one dropped.
func writeJSONL(w io.Writer, res *columnardb.Result) error {
	seen := make(map[string]bool, len(res.Columns))
	for _, c := range res.Columns {
		if seen[c.Name] {
			return fmt.Errorf("output column %q appears twice; give one an alias with AS", c.Name)
		}
		seen[c.Name] = true
	}
	enc := json.NewEncoder(w)
	for r := 0; r < res.Len(); r++ {
		if err := enc.Encode(res.Map(r)); err != nil {
			return err
		}
	}
	return nil
}
