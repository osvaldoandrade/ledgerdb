package gitrepo

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// TestOpenStableRepoBareAndWorktree checks objstore.OpenStableRepo on both kinds of
// repository: a bare one opens without a worktree, a checkout with a .git
// directory opens with one, each with the right git directory, and a
// missing path fails with git.ErrRepositoryNotExists. Every handle is opened
// through it; LedgerDB makes bare repositories, but a plain checkout must
// open too.
func TestOpenStableRepoBareAndWorktree(t *testing.T) {
	t.Parallel()
	bare := t.TempDir()
	if _, err := git.PlainInit(bare, true); err != nil {
		t.Fatal(err)
	}
	repo, err := objstore.OpenStableRepo(bare)
	if err != nil {
		t.Fatalf("open bare: %v", err)
	}
	if _, err := repo.Worktree(); !errors.Is(err, git.ErrIsBareRepository) {
		t.Fatalf("bare repository opened with a worktree: %v", err)
	}
	if dir, err := gitDirOf(repo); err != nil || !samePath(dir, bare) {
		t.Fatalf("git dir = %q (%v), want %q", dir, err, bare)
	}

	checkout := t.TempDir()
	if _, err := git.PlainInit(checkout, false); err != nil {
		t.Fatal(err)
	}
	repo, err = objstore.OpenStableRepo(checkout)
	if err != nil {
		t.Fatalf("open checkout: %v", err)
	}
	if _, err := repo.Worktree(); err != nil {
		t.Fatalf("checkout opened without worktree: %v", err)
	}
	if dir, _ := gitDirOf(repo); !samePath(dir, filepath.Join(checkout, ".git")) {
		t.Fatalf("git dir = %q", dir)
	}

	if _, err := objstore.OpenStableRepo(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, git.ErrRepositoryNotExists) {
		t.Fatalf("expected ErrRepositoryNotExists, got %v", err)
	}
}

// syncTestFakeGit makes a git executable that records its environment and
// stdin, writes stdout and stderr, and exits with exitCode (0 to 9), and
// returns a runtime that starts it in place of git, with the file it
// records to.
//
// The fake is a shell script; it writes GIT_TERMINAL_PROMPT,
// GCM_INTERACTIVE, SSH_ASKPASS_REQUIRE, SSH_ASKPASS and its arguments to the
// record file, and what it reads on stdin to record+".stdin". The runtime
// starts it with GIT_TERMINAL_PROMPT=1, so a test sees whether the code
// under test turns prompts off. Skips the test on Windows. Neither PATH nor
// the environment of the test process is touched, so the test may call
// t.Parallel.
//
// Time: O(1) | Space: O(1): one script written.
func syncTestFakeGit(t *testing.T, stdout, stderr string, exitCode int) (*Runtime, string) {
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
	rt := newTestRuntime(t, "GIT_TERMINAL_PROMPT=1")
	rt.git.Bin = filepath.Join(dir, "git")
	return rt, record
}

// samePath compares paths after resolving symlinks (macOS /var is a link to
// /private/var, and go-billy may report either form). When either path does
// not resolve, it compares the cleaned paths as written.
//
// Time: O(l) | Space: O(l), where l is the length of the paths: one lstat
// per component of each.
func samePath(a, b string) bool {
	ra, errA := filepath.EvalSymlinks(a)
	rb, errB := filepath.EvalSymlinks(b)
	if errA != nil || errB != nil {
		return filepath.Clean(a) == filepath.Clean(b)
	}
	return ra == rb
}
