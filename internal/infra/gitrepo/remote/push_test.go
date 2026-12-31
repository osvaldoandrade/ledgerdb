package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/go-git/go-git/v5/plumbing/transport"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

// TestPushWithSystemGitNeverPromptsNorWritesProcessStdio checks how
// PushWithSystemGit runs git: prompts off (GIT_TERMINAL_PROMPT=0,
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
		err = rt.origin.PushWithSystemGit(context.Background(), t.TempDir(), MainPushRefSpec)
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
	if err := rt.origin.FetchWithSystemGit(context.Background(), t.TempDir()); err != nil {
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
	err := rt.origin.PushWithSystemGit(context.Background(), t.TempDir(), MainPushRefSpec)
	if !errors.Is(err, remoteapp.ErrPushRejected) {
		t.Fatalf("expected remoteapp.ErrPushRejected, got %v", err)
	}
}

// TestPushWithSystemGitSuccess checks that a push git reports as done (exit
// 0, the ref up to date in its porcelain output) returns no error.
func TestPushWithSystemGitSuccess(t *testing.T) {
	t.Parallel()
	rt, _ := syncTestFakeGit(t, "To remote\n=\trefs/heads/main:refs/heads/main\t[up to date]\nDone\n", "", 0)
	if err := rt.origin.PushWithSystemGit(context.Background(), t.TempDir(), MainPushRefSpec); err != nil {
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
		if got := SystemGitMayRecover(tc.err); got != tc.want {
			t.Errorf("%s: systemGitMayRecover(%v) = %t, want %t", tc.name, tc.err, got, tc.want)
		}
	}
}
