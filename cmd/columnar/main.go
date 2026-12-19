// Command columnar creates, loads, queries and inspects columnardb
// datastores.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
)

const usage = `columnar: an embedded columnar store

usage:
  columnar create  <dir> <schema.json>
  columnar import  <dir> <file>... [-format csv|tsv|jsonl] [-sort-by col,...] [-sample n]
  columnar query   <dir> <sql> [-o table|csv|json] [-time]
  columnar shell   <dir>
  columnar stats   <dir>
  columnar verify  <dir>
  columnar compact <dir>
  columnar delete  <dir> <filter>
  columnar schema  <dir>

import creates the datastore when it does not exist, inferring column types
from the whole input, so a value late in a file cannot break the guess.
Use "-" as the file to read standard input; it streams into a datastore
that exists, and is spooled to a temporary file only when a new one needs
its types inferred. create and import make any missing directories above
<dir>.
`

// A command declares its flags on fs and returns the function that runs
// it once flags and arguments are parsed.
type command struct {
	setup func(fs *flag.FlagSet, in io.Reader, out io.Writer) func(ctx context.Context, args []string) error
	args  int
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "columnar:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	commands := map[string]command{
		"create":  {createCmd, 2},
		"import":  {importCmd, 2},
		"query":   {queryCmd, 2},
		"shell":   {shellCmd, 1},
		"stats":   {statsCmd, 1},
		"verify":  {verifyCmd, 1},
		"compact": {compactCmd, 1},
		"delete":  {deleteCmd, 2},
		"schema":  {schemaCmd, 1},
	}
	if len(args) == 0 || args[0] == "-h" || args[0] == "help" || args[0] == "--help" {
		fmt.Fprint(out, usage)
		return nil
	}
	cmd, ok := commands[args[0]]
	if !ok {
		return fmt.Errorf("unknown command %q\n\n%s", args[0], usage)
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	runCmd := cmd.setup(fs, in, out)
	positional, err := parseInterspersed(fs, args[1:])
	if err != nil {
		return err
	}
	if len(positional) < cmd.args {
		return fmt.Errorf("%s needs %d argument(s)\n\n%s", args[0], cmd.args, usage)
	}
	return runCmd(ctx, positional)
}

// parseInterspersed lets flags appear before or after positional
// arguments, which the flag package alone does not allow.
func parseInterspersed(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for len(args) > 0 {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, fmt.Errorf("%s", usage)
			}
			return nil, err
		}
		args = fs.Args()
		if len(args) == 0 {
			break
		}
		positional = append(positional, args[0])
		args = args[1:]
	}
	return positional, nil
}

func splitList(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}
