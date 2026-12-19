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
		db, err := openExisting(dir, *sortBy != "")
		if err != nil {
			return err
		}
		// Only a new datastore infers its schema, which reads the input
		// twice; otherwise standard input streams straight into the load.
		srcs, cleanup, err := openSources(files, *formatName, in, db == nil)
		if err != nil {
			if db != nil {
				_ = db.Close()
			}
			return err
		}
		defer cleanup()
		if db == nil {
			if db, err = createInferred(ctx, dir, srcs, splitList(*sortBy), *sample); err != nil {
				return err
			}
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
	stdin  io.Reader // read instead of path when the input is not spooled
}

// input is an open source, ready to be cut into chunks.
type input struct {
	chunks *chunker
	header []string // nil for JSONL, whose columns come from its keys
	format string
	file   *os.File
}

func (s source) open() (*input, error) {
	in := &input{format: s.format}
	r := s.stdin
	if r == nil {
		f, err := os.Open(s.path)
		if err != nil {
			return nil, err
		}
		in.file, r = f, f
	}
	if s.format == "jsonl" {
		in.chunks = newChunker(r, &lineScanner{})
		return in, nil
	}
	comma := in.comma()
	in.chunks = newChunker(r, newCSVScanner(comma))
	var err error
	if in.header, err = readHeader(in.chunks, comma); err != nil {
		in.close()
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

func (in *input) close() {
	if in.file != nil {
		_ = in.file.Close()
	}
}

// openSources resolves the inputs. With spoolStdin, standard input is
// copied to a temporary file, because type inference reads the input twice.
func openSources(files []string, formatName string, stdin io.Reader, spoolStdin bool) ([]source, func(), error) {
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
			src.name, src.stdin = "stdin", stdin
			if spoolStdin {
				tmp, err := spool(stdin)
				if err != nil {
					cleanup()
					return nil, nil, err
				}
				temps = append(temps, tmp)
				src.path, src.stdin = tmp, nil
			}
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

var importOptions = []columnardb.Option{columnardb.WithDurability(columnardb.DurabilityFlush)}

// openExisting opens the datastore at dir, or returns nil when there is none.
func openExisting(dir string, sorted bool) (*columnardb.DB, error) {
	db, err := columnardb.Open(dir, importOptions...)
	if errors.Is(err, columnardb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if sorted {
		_ = db.Close()
		return nil, fmt.Errorf("-sort-by applies only when creating a datastore")
	}
	return db, nil
}

func createInferred(ctx context.Context, dir string, srcs []source, sortBy []string, sample int) (*columnardb.DB, error) {
	s, err := inferSchema(ctx, srcs, sample)
	if err != nil {
		return nil, err
	}
	s.SortBy = sortBy
	return create(dir, s, importOptions...)
}

// create makes the missing directories above dir, which columnardb.Create
// leaves to its caller, then creates the datastore.
func create(dir string, s *columnardb.Schema, opts ...columnardb.Option) (*columnardb.DB, error) {
	if err := os.MkdirAll(filepath.Dir(filepath.Clean(dir)), 0o755); err != nil {
		return nil, err
	}
	return columnardb.Create(dir, s, opts...)
}
