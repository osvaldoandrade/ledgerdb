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

// TestRunnerKeepsABoundedPartOfWhatGitWrites checks the bound on the output
// of git the runner holds: of a git that writes 3 MiB on each stream, the
// first maxCapture bytes of each come back, and its error quotes that much
// of stderr and marks the cut, where both were kept whole, however much git
// wrote. A call that cuts its errors (maintenance) quotes what it always
// did, and an output below the bound comes back whole and unmarked.
func TestRunnerKeepsABoundedPartOfWhatGitWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// 3 MiB of "o" on stdout and of "e" on stderr, then failure.
	flood, _ := fakeGit(t, `head -c 3145728 /dev/zero | tr '\0' o; head -c 3145728 /dev/zero | tr '\0' e >&2; exit 3`)

	out, err := flood.git.Run(ctx, Call{}, "fsck")
	if out.Stdout != strings.Repeat("o", maxCapture) || out.Stderr != strings.Repeat("e", maxCapture) {
		t.Fatalf("the runner kept %d bytes of stdout and %d of stderr, want the first %d of each", len(out.Stdout), len(out.Stderr), maxCapture)
	}
	if want := "git fsck: exit status 3: " + strings.Repeat("e", maxCapture) + "...(truncated)"; err == nil || err.Error() != want {
		t.Fatalf("error of a git that floods stderr: %d bytes, want %d that end in the mark of the cut", len(err.Error()), len(want))
	}

	const cut = 8 << 10
	_, err = flood.git.Run(ctx, Call{Cut: cut}, "fsck")
	if want := "git fsck: exit status 3: " + strings.Repeat("e", cut) + "...(truncated)"; err == nil || err.Error() != want {
		t.Fatalf("error of a call that cuts at %d bytes: %d bytes, want %d", cut, len(err.Error()), len(want))
	}

	whole, _ := fakeGit(t, `head -c 1048576 /dev/zero | tr '\0' e >&2; printf 'all of it'; exit 3`)
	out, err = whole.git.Run(ctx, Call{}, "fsck")
	if want := "git fsck: exit status 3: " + strings.Repeat("e", maxCapture); out.Stdout != "all of it" || err == nil || err.Error() != want {
		t.Fatalf("a git that writes exactly the bound: stdout %q, error of %d bytes; want it whole and unmarked", out.Stdout, len(err.Error()))
	}
}

// TestGitInheritsTheLockOfACall checks that the file a call names as its
// lock is open in git as descriptor 3, the same open file, so that a lock
// held on it lasts as long as git does: what git writes to its descriptor 3
// lands in the file. A call without one hands git its three streams and no
// more.
func TestGitInheritsTheLockOfACall(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	lockPath := filepath.Join(t.TempDir(), "ledgerdb.lock")
	lock, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Close() }()
	writes, _ := fakeGit(t, `if (printf written >&3) 2>/dev/null; then echo inherited; else echo none; fi`)
	if out, err := writes.git.Run(ctx, Call{}, "gc"); err != nil || strings.TrimSpace(out.Stdout) != "none" {
		t.Fatalf("git of a call without a lock: %q, %v; want no descriptor 3", out.Stdout, err)
	}
	out, err := writes.git.Run(ctx, Call{Lock: lock}, "gc")
	content, readErr := os.ReadFile(lockPath)
	if err != nil || readErr != nil || strings.TrimSpace(out.Stdout) != "inherited" || string(content) != "written" {
		t.Fatalf("git of a call with a lock: %q, %v; the lock file holds %q, %v; want what git wrote to its descriptor 3", out.Stdout, err, content, readErr)
	}
}
