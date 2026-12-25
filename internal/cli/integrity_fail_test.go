package cli

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestIntegrityVerifyFailOnIssues(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	repo := filepath.Join(t.TempDir(), "repo")
	run := func(args ...string) error {
		cmd := newTestRootCmd()
		cmd.SetArgs(args)
		cmd.SetOut(&bytes.Buffer{})
		cmd.SetErr(&bytes.Buffer{})
		return cmd.Execute()
	}
	if err := run("--repo", repo, "init", "--name", "t"); err != nil {
		t.Fatalf("init: %v", err)
	}
	if err := run("--repo", repo, "--sync=false", "doc", "put", "c", "d1", "--payload", `{"a":1}`); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := run("--repo", repo, "--json", "integrity", "verify", "--fail-on-issues"); err != nil {
		t.Fatalf("clean repository must pass: %v", err)
	}

	// Add a stream whose HEAD points to a transaction that does not exist.
	index := filepath.Join(t.TempDir(), "index")
	git := func(stdin string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_INDEX_FILE="+index,
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com")
		cmd.Stdin = strings.NewReader(stdin)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("", "read-tree", "refs/heads/main")
	blob := git("tx/missing.txpb\n", "hash-object", "-w", "--stdin")
	bad := "documents/c/ab/cd/DOC_" + strings.Repeat("ab", 32) + "/HEAD"
	git("", "update-index", "--add", "--cacheinfo", "100644,"+blob+","+bad)
	tree := git("", "write-tree")
	commit := git("", "commit-tree", tree, "-p", "refs/heads/main", "-m", "corrupt")
	git("", "update-ref", "refs/heads/main", commit)

	// Without the flag issues are reported and the command succeeds.
	if err := run("--repo", repo, "--json", "integrity", "verify"); err != nil {
		t.Fatalf("verify without --fail-on-issues must exit 0: %v", err)
	}
	err := run("--repo", repo, "--json", "integrity", "verify", "--fail-on-issues")
	var exitErr ExitError
	if !errors.As(err, &exitErr) || exitErr.Code != ExitConflict {
		t.Fatalf("expected conflict exit with --fail-on-issues, got %v", err)
	}
}
