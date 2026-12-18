package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	columnardb "github.com/IzaanAnwar/columnardb"
)

const importBatchRows = 1 << 16

func importCmd(fs *flag.FlagSet, out io.Writer) func(context.Context, []string) error {
	formatName := fs.String("format", "", "csv, tsv or jsonl (default: from the file extension)")
	sortBy := fs.String("sort-by", "", "comma-separated columns to sort each segment by, when creating")
	sample := fs.Int("sample", 0, "infer types from the first n rows only (default: every row)")
	return func(ctx context.Context, args []string) error {
		dir, files := args[0], args[1:]
		start := time.Now()
		srcs, cleanup, err := openSources(files, *formatName)
		if err != nil {
			return err
		}
		defer cleanup()
		db, err := openOrCreate(ctx, dir, srcs, splitList(*sortBy), *sample)
		if err != nil {
			return err
		}
		var rows int64
		for _, src := range srcs {
			n, err := load(ctx, db, src)
			rows += n
			if err != nil {
				_ = db.Close()
				return fmt.Errorf("%s: %w", src.name, err)
			}
		}
		if err := db.Close(); err != nil {
			return err
		}
		elapsed := time.Since(start)
		fmt.Fprintf(out, "imported %d rows in %s (%.0f rows/s)\n", rows, elapsed.Round(time.Millisecond), float64(rows)/elapsed.Seconds())
		return nil
	}
}

type source struct {
	name   string
	path   string
	format string
}

func (s source) open() (rowReader, io.Closer, error) {
	f, err := os.Open(s.path)
	if err != nil {
		return nil, nil, err
	}
	switch s.format {
	case "csv":
		r, err := newDelimitedReader(f, ',')
		return r, f, err
	case "tsv":
		r, err := newDelimitedReader(f, '\t')
		return r, f, err
	}
	return newJSONLReader(f), f, nil
}

// openSources resolves the inputs. Standard input is spooled to a
// temporary file, because type inference reads the input twice.
func openSources(files []string, formatName string) ([]source, func(), error) {
	var srcs []source
	var temps []string
	cleanup := func() {
		for _, t := range temps {
			_ = os.Remove(t)
		}
	}
	for _, f := range files {
		src := source{name: f, path: f, format: formatName}
		if f == "-" {
			if formatName == "" {
				cleanup()
				return nil, nil, fmt.Errorf("reading standard input needs -format")
			}
			tmp, err := spool(os.Stdin)
			if err != nil {
				cleanup()
				return nil, nil, err
			}
			temps = append(temps, tmp)
			src.name, src.path = "stdin", tmp
		}
		if src.format == "" {
			src.format = formatFromExt(f)
		}
		switch src.format {
		case "csv", "tsv", "jsonl":
		default:
			cleanup()
			return nil, nil, fmt.Errorf("%s: unknown format %q; pass -format csv, tsv or jsonl", f, src.format)
		}
		srcs = append(srcs, src)
	}
	return srcs, cleanup, nil
}

func formatFromExt(name string) string {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".csv":
		return "csv"
	case ".tsv", ".tab":
		return "tsv"
	case ".jsonl", ".ndjson", ".json":
		return "jsonl"
	}
	return ""
}

func spool(r io.Reader) (string, error) {
	f, err := os.CreateTemp("", "columnar-import-*")
	if err != nil {
		return "", err
	}
	if _, err := io.Copy(f, r); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return "", err
	}
	return f.Name(), f.Close()
}

func openOrCreate(ctx context.Context, dir string, srcs []source, sortBy []string, sample int) (*columnardb.DB, error) {
	opts := []columnardb.Option{columnardb.WithDurability(columnardb.DurabilityFlush)}
	db, err := columnardb.Open(dir, opts...)
	if err == nil {
		if len(sortBy) > 0 {
			_ = db.Close()
			return nil, fmt.Errorf("-sort-by applies only when creating a datastore")
		}
		return db, nil
	}
	if !errors.Is(err, columnardb.ErrNotFound) {
		return nil, err
	}
	s, err := inferSchema(ctx, srcs, sample)
	if err != nil {
		return nil, err
	}
	s.SortBy = sortBy
	return columnardb.Create(dir, s, opts...)
}

func load(ctx context.Context, db *columnardb.DB, src source) (int64, error) {
	r, closer, err := src.open()
	if err != nil {
		return 0, err
	}
	defer closer.Close()
	s := db.Schema()
	header := r.header()
	if jr, ok := r.(*jsonlReader); ok {
		for _, c := range s.Columns {
			header = append(header, c.Name)
		}
		jr.setColumns(header)
	}
	targets := make([]*columnardb.ColumnBuilder, len(header))
	types := make([]columnardb.ColumnType, len(header))
	batch := db.NewBatch()
	for i, h := range header {
		c, ok := s.Lookup(h)
		if !ok {
			return 0, fmt.Errorf("column %q is not in the schema", h)
		}
		targets[i], types[i] = batch.Column(c.Name), c.Type
	}
	var rows int64
	commit := func() error {
		if batch.Len() == 0 {
			return nil
		}
		if err := db.InsertBatch(batch); err != nil {
			return err
		}
		rows += int64(batch.Len())
		batch.Reset()
		return nil
	}
	pending := 0
	for {
		cells, err := r.next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return rows, err
		}
		for i, c := range cells {
			if err := appendCell(targets[i], types[i], c); err != nil {
				return rows, fmt.Errorf("line %d, column %q: %w", r.line(), header[i], err)
			}
		}
		for i := len(cells); i < len(targets); i++ {
			targets[i].Null(1)
		}
		if pending++; pending == importBatchRows {
			if err := ctx.Err(); err != nil {
				return rows, err
			}
			if err := commit(); err != nil {
				return rows, err
			}
			pending = 0
		}
	}
	return rows, commit()
}

func appendCell(b *columnardb.ColumnBuilder, t columnardb.ColumnType, c cell) error {
	if c.isNull {
		b.Null(1)
		return nil
	}
	switch t {
	case columnardb.Int64:
		v, err := strconv.ParseInt(c.text, 10, 64)
		if err != nil {
			return fmt.Errorf("%q is not an integer", c.text)
		}
		b.Int64(v)
	case columnardb.Float64:
		v, err := parseFloat(c.text)
		if err != nil {
			return err
		}
		b.Float64(v)
	case columnardb.Bool:
		v, ok := parseBool(c.text)
		if !ok {
			return fmt.Errorf("%q is not a bool", c.text)
		}
		b.Bool(v)
	case columnardb.Timestamp:
		v, err := columnardb.ParseTime(c.text)
		if err != nil {
			return err
		}
		b.Time(v)
	default:
		b.String(c.text)
	}
	return nil
}
