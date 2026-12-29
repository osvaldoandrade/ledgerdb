package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/transport"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

// syncVanishedEntry is a directory entry whose file is gone by the time it
// is examined: an os.DirEntry of a file renamed away after the listing.
type syncVanishedEntry struct{ name string }

// Name returns the name the listing saw.
func (e syncVanishedEntry) Name() string { return e.name }

// IsDir reports a file, not a directory.
func (e syncVanishedEntry) IsDir() bool { return false }

// Type reports a regular file.
func (e syncVanishedEntry) Type() fs.FileMode { return 0 }

// Info fails with fs.ErrNotExist, as the lstat of a vanished file does.
func (e syncVanishedEntry) Info() (fs.FileInfo, error) {
	return nil, &fs.PathError{Op: "lstat", Path: e.name, Err: fs.ErrNotExist}
}

// TestStableFileInfosSkipsVanishedEntries checks the listing of objects/pack
// that handles read: an entry that vanished between the listing and its
// lstat is left out instead of failing the whole listing, a pack file
// without its index is left out, and a pack with its index stays, in either
// order of the entries. go-git took a failed listing for "no packs" and then
// missed every packed object for the rest of the handle's life.
func TestStableFileInfosSkipsVanishedEntries(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// pack-2.pack has no index (being published, or half deleted).
	for _, name := range []string{"pack-1.idx", "pack-1.pack", "pack-2.pack"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	// A temp file renamed away between the listing and its lstat.
	entries = append(entries, syncVanishedEntry{name: "tmp_obj_123"})

	infos, err := stableFileInfos(entries)
	if err != nil {
		t.Fatalf("stableFileInfos: %v", err)
	}
	names := make([]string, 0, len(infos))
	for _, info := range infos {
		names = append(names, info.Name())
	}
	if strings.Join(names, " ") != "pack-1.idx pack-1.pack" {
		t.Fatalf("infos = %v", names)
	}

	// Entries not sorted by name: a pack before its index is still kept.
	reversed := make([]os.DirEntry, 0, len(entries))
	for i := len(entries) - 1; i >= 0; i-- {
		reversed = append(reversed, entries[i])
	}
	infos, err = stableFileInfos(reversed)
	if err != nil {
		t.Fatalf("stableFileInfos: %v", err)
	}
	names = names[:0]
	for _, info := range infos {
		names = append(names, info.Name())
	}
	if strings.Join(names, " ") != "pack-1.pack pack-1.idx" {
		t.Fatalf("infos of unsorted entries = %v", names)
	}
}

// TestOpenStableRepoBareAndWorktree checks openStableRepo on both kinds of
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
	repo, err := openStableRepo(bare)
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
	repo, err = openStableRepo(checkout)
	if err != nil {
		t.Fatalf("open checkout: %v", err)
	}
	if _, err := repo.Worktree(); err != nil {
		t.Fatalf("checkout opened without worktree: %v", err)
	}
	if dir, _ := gitDirOf(repo); !samePath(dir, filepath.Join(checkout, ".git")) {
		t.Fatalf("git dir = %q", dir)
	}

	if _, err := openStableRepo(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, git.ErrRepositoryNotExists) {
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
	rt.git.bin = filepath.Join(dir, "git")
	return rt, record
}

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

// TestPushWithSystemGitNeverPromptsNorWritesProcessStdio checks how
// pushWithSystemGit runs git: prompts off (GIT_TERMINAL_PROMPT=0,
// GCM_INTERACTIVE=never, and for ssh an askpass that answers nothing even
// when a desktop askpass is set), nothing read from this process's stdin or
// written to its stdout, git's stderr in the error, an authentication
// failure not taken for a rejection, and the push arguments. serve speaks
// its protocol on stdout, and a CLI run by a script has nobody to answer a
// prompt: either would hang or corrupt the session.
func TestPushWithSystemGitNeverPromptsNorWritesProcessStdio(t *testing.T) {
	rt, record := syncTestFakeGit(t, "To remote\n", "fatal: Authentication failed", 1)
	// The askpass dialog of a Linux desktop session.
	t.Setenv("SSH_ASKPASS", "/usr/libexec/openssh/gnome-ssh-askpass")
	t.Setenv("SSH_ASKPASS_REQUIRE", "")

	var err error
	leaked := syncTestCaptureStdio(t, func() {
		err = rt.pushWithSystemGit(context.Background(), t.TempDir(), mainPushRefSpec)
	})
	if err == nil || !strings.Contains(err.Error(), "fatal: Authentication failed") {
		t.Fatalf("error must carry git's stderr, got %v", err)
	}
	if errors.Is(err, remoteapp.ErrPushRejected) {
		t.Fatalf("auth failure classified as a rejection: %v", err)
	}
	if leaked != "" {
		t.Fatalf("git output leaked to the process stdout: %q", leaked)
	}
	got, readErr := os.ReadFile(record)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !strings.Contains(string(got), "prompt=0") || !strings.Contains(string(got), "gcm=never") {
		t.Fatalf("prompts not disabled: %s", got)
	}
	// ssh ignores GIT_TERMINAL_PROMPT: its questions go to an askpass that
	// answers none.
	if !strings.Contains(string(got), "askpass=force:false ") {
		t.Fatalf("ssh prompts not disabled: %s", got)
	}
	if !strings.Contains(string(got), "push --porcelain origin refs/heads/main:refs/heads/main") {
		t.Fatalf("unexpected push arguments: %s", got)
	}
	if stdin, _ := os.ReadFile(record + ".stdin"); len(stdin) != 0 {
		t.Fatalf("git read the parent's stdin: %q", stdin)
	}
}

// A caller that chose how ssh uses askpass (an IDE that answers ssh's
// questions itself, say) keeps its choice.
func TestRunSystemGitKeepsCallersAskpassSetup(t *testing.T) {
	rt, record := syncTestFakeGit(t, "", "", 0)
	t.Setenv("SSH_ASKPASS_REQUIRE", "prefer")
	t.Setenv("SSH_ASKPASS", "/opt/ide/askpass")
	if err := rt.fetchWithSystemGit(context.Background(), t.TempDir()); err != nil {
		t.Fatalf("fetchWithSystemGit: %v", err)
	}
	got, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(got), "askpass=prefer:/opt/ide/askpass ") {
		t.Fatalf("the caller's askpass setup was replaced: %s", got)
	}
}

// TestPushWithSystemGitClassifiesRejection checks that a push git refuses
// because origin's main moved ("[rejected] (fetch first)" in its porcelain
// output) comes back as remoteapp.ErrPushRejected: Sync answers it with
// another pass and Push with domain.ErrSyncConflict, instead of a plain
// failure.
func TestPushWithSystemGitClassifiesRejection(t *testing.T) {
	t.Parallel()
	rt, _ := syncTestFakeGit(t, "To remote\n!\trefs/heads/main:refs/heads/main\t[rejected] (fetch first)\nDone\n", "error: failed to push some refs", 1)
	err := rt.pushWithSystemGit(context.Background(), t.TempDir(), mainPushRefSpec)
	if !errors.Is(err, remoteapp.ErrPushRejected) {
		t.Fatalf("expected remoteapp.ErrPushRejected, got %v", err)
	}
}

// TestPushWithSystemGitSuccess checks that a push git reports as done (exit
// 0, the ref up to date in its porcelain output) returns no error.
func TestPushWithSystemGitSuccess(t *testing.T) {
	t.Parallel()
	rt, _ := syncTestFakeGit(t, "To remote\n=\trefs/heads/main:refs/heads/main\t[up to date]\nDone\n", "", 0)
	if err := rt.pushWithSystemGit(context.Background(), t.TempDir(), mainPushRefSpec); err != nil {
		t.Fatalf("pushWithSystemGit: %v", err)
	}
}

// TestIsPushRejection pins which go-git push errors mean that origin's main
// moved, a race another pass resolves: a non-fast-forward update, a remote
// ref that is not at the expected value, and a remote-side failure to lock
// or update the ref; a hook that declined the push or a missing
// authentication do not. Taking a refusal for a race would make sync retry
// what can never succeed; the reverse would fail a sync that one more pass
// would finish.
func TestIsPushRejection(t *testing.T) {
	t.Parallel()
	cases := map[string]bool{
		"non-fast-forward update: refs/heads/main":                                     true,
		"remote ref refs/heads/main required to be abc but is def":                     true,
		"command error on refs/heads/main: failed to update ref":                       true,
		"command error on refs/heads/main: cannot lock ref 'refs/heads/main': is at x": true,
		"command error on refs/heads/main: protected branch hook declined":             false,
		"authentication required":                                                      false,
	}
	for msg, want := range cases {
		if got := isPushRejection(errors.New(msg)); got != want {
			t.Errorf("isPushRejection(%q) = %t, want %t", msg, got, want)
		}
	}
}

// The failures go-git reports when it cannot authenticate, verify the host or
// agree on algorithms, built as go-git and x/crypto build them, send fetch,
// push and clone to the git binary; network failures, rejected pushes and
// cancellations do not.
func TestSystemGitMayRecover(t *testing.T) {
	t.Parallel()
	handshake := func(err error) error { return fmt.Errorf("ssh: handshake failed: %w", err) }
	agent := func(msg string) error { return fmt.Errorf("error creating SSH agent: %q", errors.New(msg)) }
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"http 401", fmt.Errorf("%w: Bad credentials", transport.ErrAuthenticationRequired), true},
		{"http 403", fmt.Errorf("%w: ", transport.ErrAuthorizationFailed), true},
		{"repository not found", transport.ErrRepositoryNotFound, true},
		{"repository not found, wrapped", fmt.Errorf("clone git repo: %w", transport.ErrRepositoryNotFound), true},
		{"host key unknown", handshake(&knownhosts.KeyError{}), true},
		{"host key changed", handshake(&knownhosts.KeyError{Want: []knownhosts.KnownKey{{Filename: "known_hosts", Line: 3}}}), true},
		{"host key changed, wrapped", fmt.Errorf("push git repo: %w", handshake(&knownhosts.KeyError{Want: []knownhosts.KnownKey{{Line: 1}}})), true},
		{"no common algorithm", handshake(&ssh.AlgorithmNegotiationError{
			What:                "client to server cipher",
			SupportedAlgorithms: []string{"aes128-gcm@openssh.com", "chacha20-poly1305@openssh.com"},
			RequestedAlgorithms: []string{"aes128-cbc"},
		}), true},
		{"key not accepted", handshake(fmt.Errorf("ssh: unable to authenticate, attempted methods %v, no supported methods remain", []string{"none", "publickey"})), true},
		{"too many keys offered", handshake(errors.New(`ssh: disconnect, reason 2: "Too many authentication failures"`)), true},
		{"no agent", agent("SSH agent requested but SSH_AUTH_SOCK not-specified"), true},
		{"agent not answering", agent("Error connecting to SSH_AUTH_SOCK: dial unix /tmp/ssh-x/agent.1: connect: connection refused"), true},
		{"no agent on windows", agent("SSH agent requested, but could not detect Pageant or Windows native SSH agent"), true},
		{"no known_hosts file", fmt.Errorf("cannot create known hosts callback: %w", errors.New("unable to find any valid known_hosts file, set SSH_KNOWN_HOSTS env variable")), true},
		{"key of another github account", errors.New("unknown error: ERROR: Permission to acme/ledger.git denied to someone-else."), true},
		{"server message about a missing repository", errors.New("unknown error: remote: Repository not found"), true},

		{"nil", nil, false},
		{"non-fast-forward", fmt.Errorf("non-fast-forward update: %s", "refs/heads/main"), false},
		{"remote moved since fetch", errors.New("remote ref refs/heads/main required to be abc but is def"), false},
		{"remote refused the ref update", errors.New("command error on refs/heads/main: failed to lock ref: permission denied"), false},
		{"connection refused", fmt.Errorf("push git repo: %w", refused), false},
		{"unknown host", &net.DNSError{Err: "no such host", Name: "git.example.invalid", IsNotFound: true}, false},
		{"server hung up", handshake(io.EOF), false},
		{"host key revoked", handshake(&knownhosts.RevokedError{}), false},
		{"empty remote", transport.ErrEmptyRemoteRepository, false},
		{"canceled", fmt.Errorf("fetch git repo: %w", context.Canceled), false},
		{"canceled during the handshake", handshake(context.Canceled), false},
		{"deadline exceeded", context.DeadlineExceeded, false},
	}
	for _, tc := range cases {
		if got := systemGitMayRecover(tc.err); got != tc.want {
			t.Errorf("%s: systemGitMayRecover(%v) = %t, want %t", tc.name, tc.err, got, tc.want)
		}
	}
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
