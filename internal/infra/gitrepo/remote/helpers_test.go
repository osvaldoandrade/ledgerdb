package remote

import (
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// The helpers of the tests of this package. Its tests moved here from
// package gitrepo with the code they test, and keep their text:
// syncTestFakeGit has the name and the use of gitrepo's, and hands around a
// testOrigin, an origin held in a field named origin, where that one hands
// around a runtime; syncTestCaptureStdio came with its only test.

// syncTestCaptureStdio swaps os.Stdin (with pending data) and os.Stdout for
// pipes and returns what was written to stdout.
//
// While fn runs, stdin holds "secret-from-parent-stdin\n", so that a child
// that reads it is caught, and stdout is a pipe read after fn returns (fn
// must write less than a pipe buffer). Both are restored before it returns.
// Concurrency: os.Stdin and os.Stdout are process-wide, so no other test
// may run meanwhile: the test that calls it does not call t.Parallel, and
// no parallel test runs beside a serial one.
//
// Time: O(s) | Space: O(s), where s is the size of what fn writes to
// stdout.
func syncTestCaptureStdio(t *testing.T, fn func()) string {
	t.Helper()
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stdinW.WriteString("secret-from-parent-stdin\n"); err != nil {
		t.Fatal(err)
	}
	_ = stdinW.Close()
	oldIn, oldOut := os.Stdin, os.Stdout
	os.Stdin, os.Stdout = stdinR, stdoutW
	defer func() { os.Stdin, os.Stdout = oldIn, oldOut }()

	fn()

	_ = stdoutW.Close()
	data, _ := io.ReadAll(stdoutR)
	_ = stdoutR.Close()
	_ = stdinR.Close()
	return string(data)
}

// testOrigin is an origin with the git it starts and the flush primitives
// it uses, held as the runtime of the adapter holds them (the origin in a
// field named origin), so that the tests read as they did when they reached
// the fallbacks through a runtime.
type testOrigin struct {
	git    gitexec.Program
	ops    objstore.Ops
	origin Origin
}

// syncTestFakeGit writes a fake git that prints stdout and stderr and exits
// with exitCode (a single digit), and returns a testOrigin that starts it
// in place of git, with the file it records to.
//
// The fake is a shell script; it writes GIT_TERMINAL_PROMPT,
// GCM_INTERACTIVE, SSH_ASKPASS_REQUIRE, SSH_ASKPASS and its arguments to the
// record file, and what it reads on stdin to record+".stdin". The origin
// starts it with GIT_TERMINAL_PROMPT=1, so a test sees whether the code
// under test turns prompts off. Skips the test on Windows. Neither PATH nor
// the environment of the test process is touched, so the test may call
// t.Parallel.
//
// Time: O(1) | Space: O(1): one script written.
func syncTestFakeGit(t *testing.T, stdout, stderr string, exitCode int) (*testOrigin, string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell-script fake git is unix only")
	}
	dir := t.TempDir()
	record := filepath.Join(dir, "record")
	script := "#!/bin/sh\n" +
		"echo \"prompt=$GIT_TERMINAL_PROMPT gcm=$GCM_INTERACTIVE askpass=$SSH_ASKPASS_REQUIRE:$SSH_ASKPASS args=$*\" > '" + record + "'\n" +
		"cat >> '" + record + ".stdin'\n" +
		"printf '%s' '" + stdout + "'\n" +
		"printf '%s' '" + stderr + "' >&2\n" +
		"exit " + string(rune('0'+exitCode)) + "\n"
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	rt := &testOrigin{ops: objstore.PlatformOps}
	rt.git = gitexec.Program{Bin: filepath.Join(dir, "git"), Env: func() []string { return append(os.Environ(), "GIT_TERMINAL_PROMPT=1") }}
	rt.origin.Git, rt.origin.Ops = &rt.git, &rt.ops
	return rt, record
}
