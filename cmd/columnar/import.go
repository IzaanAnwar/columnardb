package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	columnardb "github.com/IzaanAnwar/columnardb"
)

func importCmd(fs *flag.FlagSet, in io.Reader, out io.Writer) func(context.Context, []string) error {
	formatName := fs.String("format", "", "csv, tsv or jsonl (default: from the file extension)")
	sortBy := fs.String("sort-by", "", "comma-separated columns to sort each segment by, when creating")
	sample := fs.Int("sample", 0, "infer types from the first n rows only (default: every row)")
	return func(ctx context.Context, args []string) error {
		dir, files := args[0], args[1:]
		start := time.Now()
		srcs, cleanup, err := openSources(files, *formatName, in)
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

// input is an open source, ready to be cut into chunks.
type input struct {
	chunks *chunker
	header []string // nil for JSONL, whose columns come from its keys
	format string
	file   *os.File
}

func (s source) open() (*input, error) {
	f, err := os.Open(s.path)
	if err != nil {
		return nil, err
	}
	in := &input{format: s.format, file: f}
	if s.format == "jsonl" {
		in.chunks = newChunker(f, &lineScanner{})
		return in, nil
	}
	comma := in.comma()
	in.chunks = newChunker(f, newCSVScanner(comma))
	if in.header, err = readHeader(in.chunks, comma); err != nil {
		_ = f.Close()
		return nil, err
	}
	return in, nil
}

func (in *input) comma() byte {
	if in.format == "tsv" {
		return '\t'
	}
	return ','
}

func (in *input) records(c chunk) recordIter {
	if in.header == nil {
		return newJSONLIter(c)
	}
	return newCSVIter(c, in.header, in.comma())
}

func (in *input) close() { _ = in.file.Close() }

// openSources resolves the inputs. Standard input is spooled to a
// temporary file, because type inference reads the input twice.
func openSources(files []string, formatName string, stdin io.Reader) ([]source, func(), error) {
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
			tmp, err := spool(stdin)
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
	return create(dir, s, opts...)
}

// create makes the missing directories above dir, which columnardb.Create
// leaves to its caller, then creates the datastore.
func create(dir string, s *columnardb.Schema, opts ...columnardb.Option) (*columnardb.DB, error) {
	if err := os.MkdirAll(filepath.Dir(filepath.Clean(dir)), 0o755); err != nil {
		return nil, err
	}
	return columnardb.Create(dir, s, opts...)
}
