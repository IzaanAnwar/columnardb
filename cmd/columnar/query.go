package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	columnardb "github.com/IzaanAnwar/columnardb"
)

func queryCmd(fs *flag.FlagSet, in io.Reader, out io.Writer) func(context.Context, []string) error {
	mode := fs.String("o", "table", "output: table, csv or jsonl")
	timed := fs.Bool("time", false, "print the query time to standard error")
	return func(ctx context.Context, args []string) error {
		if !validMode(*mode) {
			return fmt.Errorf("unknown output %q", *mode)
		}
		db, err := columnardb.Open(args[0], columnardb.ReadOnly())
		if err != nil {
			return err
		}
		defer db.Close()
		start := time.Now()
		res, err := db.SQL(ctx, strings.Join(args[1:], " "))
		if err != nil {
			return err
		}
		elapsed := time.Since(start)
		if err := writeResult(out, res, *mode); err != nil {
			return err
		}
		if *timed {
			fmt.Fprintf(os.Stderr, "%d rows in %s\n", res.Len(), elapsed)
		}
		return nil
	}
}

// shellCmd reads statements ending in ";" from in. It opens
// the datastore read-only, so it can run next to a process that writes.
func shellCmd(fs *flag.FlagSet, in io.Reader, out io.Writer) func(context.Context, []string) error {
	return func(ctx context.Context, args []string) error {
		db, err := columnardb.Open(args[0], columnardb.ReadOnly())
		if err != nil {
			return err
		}
		defer db.Close()
		sh := &shell{db: db, out: out, mode: "table", isTerminal: isTerminal(in)}
		return sh.run(ctx, in)
	}
}

type shell struct {
	db         *columnardb.DB
	out        io.Writer
	mode       string
	isTimed    bool
	isTerminal bool
}

const shellHelp = `statements end with ";". commands:
  .schema            show the columns
  .stats             show storage statistics
  .mode table|csv|jsonl
  .timer on|off
  .quit
`

func (sh *shell) run(ctx context.Context, in io.Reader) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	var stmt strings.Builder
	if sh.isTerminal {
		fmt.Fprint(sh.out, "columnar shell; .help for commands\ncolumnar> ")
	}
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		switch {
		case stmt.Len() == 0 && strings.HasPrefix(line, "."):
			if quit := sh.command(line); quit {
				return nil
			}
		case line != "":
			stmt.WriteString(line)
			stmt.WriteByte(' ')
			if strings.HasSuffix(line, ";") {
				sh.execute(ctx, stmt.String())
				stmt.Reset()
			}
		}
		if sh.isTerminal {
			if stmt.Len() > 0 {
				fmt.Fprint(sh.out, "      ...> ")
			} else {
				fmt.Fprint(sh.out, "columnar> ")
			}
		}
	}
	if s := strings.TrimSpace(stmt.String()); s != "" {
		sh.execute(ctx, s)
	}
	return sc.Err()
}

func (sh *shell) execute(ctx context.Context, sql string) {
	start := time.Now()
	res, err := sh.db.SQL(ctx, sql)
	if err != nil {
		fmt.Fprintln(sh.out, "error:", err)
		return
	}
	elapsed := time.Since(start)
	if err := writeResult(sh.out, res, sh.mode); err != nil {
		fmt.Fprintln(sh.out, "error:", err)
	}
	if sh.isTimed {
		fmt.Fprintf(sh.out, "%d rows in %s\n", res.Len(), elapsed)
	}
}

func (sh *shell) command(line string) (quit bool) {
	fields := strings.Fields(line)
	switch fields[0] {
	case ".quit", ".exit":
		return true
	case ".help":
		fmt.Fprint(sh.out, shellHelp)
	case ".schema":
		printSchema(sh.out, sh.db.Schema())
	case ".stats":
		if err := printStats(sh.out, sh.db); err != nil {
			fmt.Fprintln(sh.out, "error:", err)
		}
	case ".mode":
		if len(fields) != 2 || !validMode(fields[1]) {
			fmt.Fprintln(sh.out, "usage: .mode table|csv|jsonl")
			break
		}
		sh.mode = fields[1]
	case ".timer":
		sh.isTimed = len(fields) == 2 && fields[1] == "on"
	default:
		fmt.Fprintf(sh.out, "unknown command %s; .help lists them\n", fields[0])
	}
	return false
}

func isTerminal(in io.Reader) bool {
	f, ok := in.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}
