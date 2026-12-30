package gitexec

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The helpers of the tests of this package. Its tests moved here from
// package gitrepo with the runner they test, and keep their text: fakeGit
// and gitSetenv have the names and the use of gitrepo's, and hand around a
// testGit, a git held in a field named git, where those hand around a
// runtime; charEqualStrings is a copy, word for word.

// charEqualStrings fails the test when got and want differ, showing both one
// item per line under what. A nil list equals an empty one.
//
// Time: O(n) | Space: O(1) when they match, where n is len(want).
func charEqualStrings(t *testing.T, what string, got, want []string) {
	t.Helper()
	if len(got) == len(want) {
		same := true
		for i := range got {
			if got[i] != want[i] {
				same = false
				break
			}
		}
		if same {
			return
		}
	}
	t.Fatalf("%s:\n got:\n  %s\nwant:\n  %s", what, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
}

// testGit is the git a test of the runner starts, held as the runtime of
// the adapter holds its own (in a field named git), so that the tests read
// as they did when they reached the runner through a runtime.
type testGit struct {
	git Program
}

// fakeGit writes a shell script that stands for git and returns a testGit
// that starts it, in the environment of the test process: the script
// records its arguments, one per line, in the file returned, then runs
// body. Skips the test on Windows.
func fakeGit(t *testing.T, body string) (*testGit, string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell-script fake git is unix only")
	}
	dir := t.TempDir()
	record := filepath.Join(dir, "args")
	script := "#!/bin/sh\nfor arg in \"$@\"; do printf '%s\\n' \"$arg\"; done > '" + record + "'\n" + body + "\n"
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return &testGit{git: Program{Bin: filepath.Join(dir, "git"), Env: os.Environ}}, record
}

// gitSetenv sets env ("NAME=value") over the environment the git of rt
// starts from, after what it already sets.
//
// Requires: rt came from fakeGit, and runs no git meanwhile.
//
// Time: O(1) | Space: O(1).
func gitSetenv(rt *testGit, env ...string) {
	base := rt.git.Env
	rt.git.Env = func() []string { return append(base(), env...) }
}
