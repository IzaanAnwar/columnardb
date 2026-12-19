package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	columnardb "github.com/IzaanAnwar/columnardb"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

func createCmd(fs *flag.FlagSet, in io.Reader, out io.Writer) func(context.Context, []string) error {
	return func(_ context.Context, args []string) error {
		s, err := schema.LoadSchema(args[1])
		if err != nil {
			return err
		}
		db, err := columnardb.Create(args[0], s)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "created %s with %d columns\n", args[0], len(s.Columns))
		return db.Close()
	}
}

func schemaCmd(fs *flag.FlagSet, in io.Reader, out io.Writer) func(context.Context, []string) error {
	return func(_ context.Context, args []string) error {
		db, err := columnardb.Open(args[0], columnardb.ReadOnly())
		if err != nil {
			return err
		}
		defer db.Close()
		printSchema(out, db.Schema())
		return nil
	}
}

func printSchema(out io.Writer, s *columnardb.Schema) {
	width := 0
	for _, c := range s.Columns {
		width = max(width, len(c.Name))
	}
	for _, c := range s.Columns {
		null := ""
		if !c.Nullable {
			null = " not null"
		}
		fmt.Fprintf(out, "%-*s  %s%s\n", width, c.Name, c.Type, null)
	}
	if len(s.SortBy) > 0 {
		fmt.Fprintf(out, "sorted by %s\n", strings.Join(s.SortBy, ", "))
	}
}

func statsCmd(fs *flag.FlagSet, in io.Reader, out io.Writer) func(context.Context, []string) error {
	return func(_ context.Context, args []string) error {
		db, err := columnardb.Open(args[0], columnardb.ReadOnly())
		if err != nil {
			return err
		}
		defer db.Close()
		return printStats(out, db)
	}
}

func printStats(out io.Writer, db *columnardb.DB) error {
	st, err := db.Stats()
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "rows      %d\n", st.Rows)
	if st.DeletedRows > 0 {
		fmt.Fprintf(out, "deleted   %d (run compact to reclaim)\n", st.DeletedRows)
	}
	if st.BufferedRows > 0 {
		fmt.Fprintf(out, "buffered  %d\n", st.BufferedRows)
	}
	fmt.Fprintf(out, "segments  %d\n", len(st.Segments))
	fmt.Fprintf(out, "size      %s\n\n", humanBytes(st.Bytes))
	width := len("column")
	for _, c := range st.Columns {
		width = max(width, len(c.Name))
	}
	fmt.Fprintf(out, "%-*s  %-9s  %10s  %10s  %6s  %s\n", width, "column", "type", "nulls", "size", "ratio", "encodings (blocks)")
	for _, c := range st.Columns {
		encs := slices.Sorted(maps.Keys(c.Encodings))
		parts := make([]string, len(encs))
		for i, e := range encs {
			parts[i] = fmt.Sprintf("%s:%d", e, c.Encodings[e])
		}
		fmt.Fprintf(out, "%-*s  %-9s  %10d  %10s  %5.1fx  %s\n", width, c.Name, c.Type, c.Nulls, humanBytes(c.Bytes), c.Ratio(), strings.Join(parts, " "))
	}
	return nil
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

func verifyCmd(fs *flag.FlagSet, in io.Reader, out io.Writer) func(context.Context, []string) error {
	return func(ctx context.Context, args []string) error {
		db, err := columnardb.Open(args[0], columnardb.ReadOnly())
		if err != nil {
			return err
		}
		defer db.Close()
		start := time.Now()
		if err := db.Verify(ctx); err != nil {
			return err
		}
		fmt.Fprintf(out, "ok: every checksum matches (%s)\n", time.Since(start).Round(time.Millisecond))
		return nil
	}
}

func compactCmd(fs *flag.FlagSet, in io.Reader, out io.Writer) func(context.Context, []string) error {
	return func(ctx context.Context, args []string) error {
		db, err := columnardb.Open(args[0])
		if err != nil {
			return err
		}
		st, err := db.Compact(ctx)
		if cerr := db.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "segments %d -> %d, %d deleted rows dropped\n", st.SegmentsBefore, st.SegmentsAfter, st.RowsDropped)
		return nil
	}
}

func deleteCmd(fs *flag.FlagSet, in io.Reader, out io.Writer) func(context.Context, []string) error {
	return func(ctx context.Context, args []string) error {
		filter, err := columnardb.ParseFilter(strings.Join(args[1:], " "))
		if err != nil {
			return err
		}
		db, err := columnardb.Open(args[0])
		if err != nil {
			return err
		}
		n, err := db.Delete(ctx, filter)
		if cerr := db.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "deleted %d rows\n", n)
		return nil
	}
}
