// Command clidoc renders the wiki page SDK-CLI-Reference from the command tree
// of the ledgerdb CLI, so the page lists exactly the commands, flags and
// defaults of the version it is rendered from:
//
//	go run ./internal/tools/clidoc -version v0.3.2 -o SDK-CLI-Reference.md
//
// The release workflow renders the page for every release and publishes it to
// the wiki. To change the page, edit the command help in internal/cli or the
// template reference.md.tmpl, never the wiki page.
//
// Errors: a wrong flag, a version that is not a release and a page that
// cannot be written end the command with status 1, after "clidoc: <error>"
// on standard error.
// Concurrency: one goroutine; the command clears the LEDGERDB_* variables
// of its own process (see commandTree).
// Why a tool outside the layering (internal/archtest leaves internal/tools
// out): it reads the command tree of the CLI as a user sees it, and is no
// part of LedgerDB.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

// main runs the command with the arguments of the process and exits with
// status 1 when it fails.
func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "clidoc:", err)
		os.Exit(1)
	}
}

// versionPattern accepts the release versions the release workflow tags.
// Read-only.
var versionPattern = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`)

// run renders the page for the version args name and writes it to stdout,
// or to the file -o names.
//
// Errors, in this order: the flag package's for a flag it does not know;
// one that lists the arguments left after the flags; one for a -version
// that is not a release version (versionPattern); render's; the error of
// the write, as it is.
// Concurrency: see the package comment.
//
// Time: O(P) | Space: O(P), plus render's, where P is the size of the page.
func run(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("clidoc", flag.ContinueOnError)
	version := fs.String("version", "", "the release the page documents, such as v0.3.2 (required)")
	output := fs.String("o", "-", "file to write, or - for stdout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}
	if !versionPattern.MatchString(*version) {
		return errors.New("-version must be a release version such as v0.3.2")
	}

	var page bytes.Buffer
	if err := render(&page, commandTree(), *version); err != nil {
		return err
	}
	if *output == "-" {
		_, err := stdout.Write(page.Bytes())
		return err
	}
	return os.WriteFile(*output, page.Bytes(), 0o644)
}
