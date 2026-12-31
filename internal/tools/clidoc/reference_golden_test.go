package main

import (
	"bytes"
	"flag"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// updateGolden rewrites the golden copy of the CLI reference:
//
//	go test ./internal/tools/clidoc -run TestReferencePageGolden -update
//
// It is a package variable because the flag package registers flags before
// the tests run; nothing but the flag package writes it.
var updateGolden = flag.Bool("update", false, "rewrite testdata/SDK-CLI-Reference.golden.md")

// referenceGolden is the golden copy of the CLI reference, relative to the
// package directory the test runs in.
const referenceGolden = "testdata/SDK-CLI-Reference.golden.md"

// TestReferencePageGolden compares the whole generated CLI reference, for a
// fixed version, with a golden copy.
//
// The page is rendered from the command tree of the CLI, so the copy pins, in
// one file, every command and its place in the tree, every flag with its
// shorthand, value name and default, the flags marked as required, the
// environment variable of each global flag, the exit codes and error kinds,
// and every help text. The other tests of this package check that the page
// is complete and well formed; none would notice a default that changed, a
// flag that moved to another command or a help text that lost a sentence.
//
// The CLI builds its tree from one table of commands (CommandTree) with its
// dependencies handed in (cli.Deps); a change to how commands are registered
// or built must not change what the CLI offers: any difference here is a
// change a user sees in "ledgerdb --help". After an intentional change of
// the CLI or of the page template, regenerate the copy with -update and
// review the diff.
func TestReferencePageGolden(t *testing.T) {
	page, _ := renderPage(t)

	// The command writes the same page to stdout and to a file.
	var stdout bytes.Buffer
	if err := run([]string{"-version", testVersion}, &stdout); err != nil {
		t.Fatalf("clidoc -version %s: %v", testVersion, err)
	}
	if stdout.String() != page {
		t.Fatalf("clidoc -version %s wrote a page that differs from the one render returns", testVersion)
	}

	// A checkout may convert line endings (git autocrlf on Windows), of the
	// golden copy and of the template the page is rendered from.
	got := strings.ReplaceAll(page, "\r\n", "\n")
	want, same := testutil.CheckGolden(t, referenceGolden, got, *updateGolden)
	if same {
		return
	}
	t.Errorf("the CLI reference rendered for %s differs from %s.\n%s\n"+
		"Every difference is a change of the commands, flags, defaults or help texts of the CLI.\n"+
		"If it is intended, regenerate with: go test ./internal/tools/clidoc -run TestReferencePageGolden -update",
		testVersion, referenceGolden, testutil.Diff(want, got, func(line string) bool { return strings.HasPrefix(line, "#") }))
}
