package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
// The CLI builds its tree from one table of commands (newRootCmd) with its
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

	if *updateGolden {
		if err := os.MkdirAll(filepath.Dir(referenceGolden), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(referenceGolden, []byte(page), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	golden, err := os.ReadFile(referenceGolden)
	if err != nil {
		t.Fatalf("read the golden copy (create it with -update): %v", err)
	}
	// A checkout may convert line endings (git autocrlf on Windows), of the
	// golden copy and of the template the page is rendered from.
	want := strings.ReplaceAll(string(golden), "\r\n", "\n")
	got := strings.ReplaceAll(page, "\r\n", "\n")
	if got == want {
		return
	}
	t.Errorf("the CLI reference rendered for %s differs from %s.\n%s\n"+
		"Every difference is a change of the commands, flags, defaults or help texts of the CLI.\n"+
		"If it is intended, regenerate with: go test ./internal/tools/clidoc -run TestReferencePageGolden -update",
		testVersion, referenceGolden, firstDifference(want, got))
}

// firstDifference shows the lines where two pages differ, without the lines
// they share at the start and at the end, under the heading of the section
// the first difference is in; each side shows at most 30 lines.
//
// Time: O(w + g) | Space: O(w + g), where w and g are the lengths of want
// and got.
func firstDifference(want, got string) string {
	wantLines := strings.Split(want, "\n")
	gotLines := strings.Split(got, "\n")
	start := 0
	for start < len(wantLines) && start < len(gotLines) && wantLines[start] == gotLines[start] {
		start++
	}
	endWant, endGot := len(wantLines), len(gotLines)
	for endWant > start && endGot > start && wantLines[endWant-1] == gotLines[endGot-1] {
		endWant--
		endGot--
	}
	// The section the first difference is in.
	heading := ""
	for i := min(start, len(wantLines)-1); i >= 0; i-- {
		if strings.HasPrefix(wantLines[i], "#") {
			heading = wantLines[i]
			break
		}
	}
	const limit = 30
	section := func(lines []string, from, to int) string {
		var b strings.Builder
		for i := from; i < to && i < from+limit; i++ {
			fmt.Fprintf(&b, "    %5d  %s\n", i+1, lines[i])
		}
		if to-from > limit {
			fmt.Fprintf(&b, "           ... %d more line(s)\n", to-from-limit)
		}
		if to == from {
			b.WriteString("           (nothing)\n")
		}
		return b.String()
	}
	return fmt.Sprintf("first difference at line %d (under %q)\n  golden copy:\n%s  rendered now:\n%s",
		start+1, heading, section(wantLines, start, endWant), section(gotLines, start, endGot))
}
