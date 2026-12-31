package gitexec

import (
	"os"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// The helpers of the tests of this package. Its tests moved here from
// package gitrepo with the runner they test, and keep their text: fakeGit
// and gitSetenv have the names and the use of gitrepo's, and hand around a
// testGit, a git held in a field named git, where those hand around a
// runtime, which this package cannot name. The script both start is
// gittest.FakeGit.

// testGit is the git a test of the runner starts, held as the runtime of
// the adapter holds its own (in a field named git), so that the tests read
// as they did when they reached the runner through a runtime.
type testGit struct {
	git Program
}

// fakeGit writes a shell script that stands for git (gittest.FakeGit) and
// returns a testGit that starts it, in the environment of the test process:
// the script records its arguments, one per line, in the file returned,
// then runs body. Skips the test on Windows.
func fakeGit(t *testing.T, body string) (*testGit, string) {
	t.Helper()
	bin, record := gittest.FakeGit(t, body)
	return &testGit{git: Program{Bin: bin, Env: os.Environ}}, record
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
