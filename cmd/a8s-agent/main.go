// Command a8s-agent works with local Agent Package v2 content and OCI layouts.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"

	"github.com/jingyugao/a8s/agentpkg"
)

const usage = `Usage:
  a8s-agent validate [--source DIR]
  a8s-agent build [--source DIR] --output DIR
  a8s-agent inspect [--source DIR | --layout DIR [--digest SHA256]]
  a8s-agent materialize --layout DIR --digest SHA256 --output DIR

Build and materialize require a new output directory with an existing parent.
All commands are local and return JSON on success.`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" || args[0] == "help" {
		_, err := fmt.Fprintln(stdout, usage)
		return err
	}
	command := args[0]
	switch command {
	case "validate", "build", "inspect", "materialize":
	default:
		return fmt.Errorf("unknown command %q; see a8s-agent --help", command)
	}
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(stderr)
	var source, output, layout, fixedDigest string
	if command != "materialize" {
		flags.StringVar(&source, "source", ".", "Agent Package source directory")
	}
	if command == "build" || command == "materialize" {
		flags.StringVar(&output, "output", "", "new destination directory")
	}
	if command == "inspect" || command == "materialize" {
		flags.StringVar(&layout, "layout", "", "local OCI image layout directory")
		flags.StringVar(&fixedDigest, "digest", "", "fixed SHA-256 OCI image manifest digest")
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments; see a8s-agent --help")
	}
	var hasSource, hasLayout, hasDigest bool
	flags.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "source":
			hasSource = true
		case "layout":
			hasLayout = true
		case "digest":
			hasDigest = true
		}
	})
	var result any
	var err error
	switch command {
	case "validate":
		err = agentpkg.Validate(ctx, source)
		result = struct {
			Valid bool `json:"valid"`
		}{true}
	case "build":
		result, err = agentpkg.Build(ctx, source, output)
	case "inspect":
		if (hasSource && hasLayout) || (hasLayout && layout == "") || (hasDigest && (!hasLayout || fixedDigest == "")) {
			return errors.New("use either --source or --layout with an optional --digest")
		}
		if hasLayout {
			result, err = agentpkg.InspectLayout(ctx, layout, fixedDigest)
		} else {
			result, err = agentpkg.Inspect(ctx, source)
		}
	case "materialize":
		if layout == "" || fixedDigest == "" || output == "" {
			return errors.New("--layout, --digest and --output are required")
		}
		result, err = agentpkg.MaterializeLayout(ctx, layout, fixedDigest, output)
	}
	if err != nil {
		return err
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(result)
}
