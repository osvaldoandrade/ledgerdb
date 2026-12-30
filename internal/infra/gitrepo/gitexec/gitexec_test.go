package gitexec

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestRunGitInBindsGitToTheRepository checks the command line and the
// environment the runner gives git. The command line is what it was before
// there was a runner, but for the path made absolute: the -c settings of
// the call, -C with the repository, the command; nothing names the git
// directory, which git finds itself. The environment keeps git there: the
// ceiling of its discovery is the parent of the repository as the kernel
// names it, whatever ceiling the caller exported; the variables that
// redirect git are gone, prompts are off, and the variables of the call are
// set. Every git process of the package starts here, maintenance's too, so
// this is what keeps each of them on its repository.
func TestRunGitInBindsGitToTheRepository(t *testing.T) {
	t.Parallel()
	rt, record := fakeGit(t, `echo "dir=${GIT_DIR-unset} objects=${GIT_OBJECT_DIRECTORY-unset} prompt=$GIT_TERMINAL_PROMPT who=$GIT_AUTHOR_NAME ceiling=$GIT_CEILING_DIRECTORIES"`)
	gitSetenv(rt, "GIT_DIR=/somewhere/else", "git_object_directory=/somewhere/else/objects", "GIT_TERMINAL_PROMPT=1", "GIT_CEILING_DIRECTORIES=/of/the/caller")
	bare := t.TempDir()
	checkout := t.TempDir()
	if err := os.Mkdir(filepath.Join(checkout, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	// The parent of a directory as the kernel names it: the temporary
	// directory of a test is spelled as stored, behind links at most.
	parent := func(dir string) string {
		resolved, err := filepath.EvalSymlinks(dir)
		if err != nil {
			t.Fatal(err)
		}
		return PhysicalCeiling + filepath.Dir(resolved)
	}
	for _, tc := range []struct {
		repo    string
		ceiling string
	}{
		{bare, parent(bare)},
		{checkout, parent(checkout)},
		{bare + string(filepath.Separator) + "." + string(filepath.Separator), parent(bare)},
	} {
		call := Call{Extras: FsyncObject | AsLedger}
		out, err := rt.git.RunIn(context.Background(), tc.repo, call, "commit-tree", "-m", "two words")
		if err != nil {
			t.Fatalf("runGitIn(%s): %v", tc.repo, err)
		}
		args, err := os.ReadFile(record)
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"-c", "core.fsync=loose-object", "-c", "core.fsyncMethod=fsync", "-C", filepath.Clean(tc.repo), "commit-tree", "-m", "two words"}
		gittest.EqualStrings(t, "arguments of git for "+tc.repo, strings.Split(strings.TrimSuffix(string(args), "\n"), "\n"), want)
		// On Windows variables match in any case; elsewhere the lower-case
		// one is another variable, and is stripped all the same.
		if got, want := strings.TrimSpace(out.Stdout), "dir=unset objects=unset prompt=0 who=ledgerdb ceiling="+tc.ceiling; got != want {
			t.Fatalf("environment of git for %s:\n got %q\nwant %q", tc.repo, got, want)
		}
	}
}

// TestRunGitReportsTheContextThatEndedIt checks that a git process the
// context killed is reported as the context's error behind the label of the
// command, not as "signal: killed": callers and the CLI tell a cancelled
// operation from a failed one by it. Only maintenance used to.
func TestRunGitReportsTheContextThatEndedIt(t *testing.T) {
	t.Parallel()
	rt, _ := fakeGit(t, "exec sleep 30")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := rt.git.RunIn(ctx, t.TempDir(), Call{Label: "git gc"}, "gc", "--quiet")
	if !errors.Is(err, context.DeadlineExceeded) || err.Error() != "git gc: context deadline exceeded" {
		t.Fatalf("git ended by its context: %v; want \"git gc: context deadline exceeded\"", err)
	}
	if elapsed := time.Since(started); elapsed > 20*time.Second {
		t.Fatalf("the runner waited %v for a git its context had ended", elapsed)
	}

	// A git that fails on its own is reported with what it wrote, and its
	// exit status stays in the chain.
	rt, _ = fakeGit(t, "echo 'fatal: not today' >&2; exit 3")
	_, err = rt.git.Run(context.Background(), Call{}, "version")
	var exit *exec.ExitError
	if !errors.As(err, &exit) || err.Error() != "git version: exit status 3: fatal: not today" {
		t.Fatalf("git that failed: %v", err)
	}
}

// TestRunnerDoesNotWaitForWhatGitLeftBehind runs a git that starts a process
// of its own, which stays behind with the output of git still open, as a
// credential or ssh helper does, and as the children of a git that was
// killed do. The runner read that output until its last writer closed it:
// a git that had exited, or that the context had killed, held the call for
// as long as the process it left lived. It now stops reading a moment
// after git is gone: a git that exited well is a success with what it
// wrote, and one the context ended fails with the error of the context.
func TestRunnerDoesNotWaitForWhatGitLeftBehind(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	left, _ := fakeGit(t, "sleep 60 &\necho written before git left")
	left.git.WaitDelay = 200 * time.Millisecond
	started := time.Now()
	out, err := left.git.Run(ctx, Call{}, "version")
	if err != nil || strings.TrimSpace(out.Stdout) != "written before git left" {
		t.Fatalf("a git that exited well and left a process behind: %q, %v", out.Stdout, err)
	}
	if elapsed := time.Since(started); elapsed > 15*time.Second {
		t.Fatalf("the runner waited %v for a process git left behind", elapsed)
	}

	killed, _ := fakeGit(t, "sleep 60 &\nsleep 60")
	killed.git.WaitDelay = 200 * time.Millisecond
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	started = time.Now()
	_, err = killed.git.Run(short, Call{}, "version")
	if !errors.Is(err, context.DeadlineExceeded) || err.Error() != "git version: context deadline exceeded" {
		t.Fatalf("a git the context ended: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 15*time.Second {
		t.Fatalf("the runner waited %v for the children of a git it had killed", elapsed)
	}

	// A git that leaves nothing behind is not held by the delay.
	plain, _ := fakeGit(t, "echo plain")
	plain.git.WaitDelay = time.Hour
	if out, err := plain.git.Run(ctx, Call{}, "version"); err != nil || strings.TrimSpace(out.Stdout) != "plain" {
		t.Fatalf("a plain git: %q, %v", out.Stdout, err)
	}
}
