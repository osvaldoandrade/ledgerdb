package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/storage/filesystem/dotgit"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

// originRemoteName is the only remote LedgerDB fetches from and pushes to.
const originRemoteName = "origin"

// mainPushRefSpec publishes local main, by name, as origin's main: what a
// push sends when it was given no commit and main does not exist, so that
// the push still reaches origin and reports what origin says. It is never
// forced: a push may only fast-forward the remote, so it cannot discard
// remote work.
const mainPushRefSpec = config.RefSpec(mainRefName + ":" + mainRefName)

// pushOutcome describes a push that did not fail.
//
// Invariants: upToDate implies hasOrigin; sent is zero unless hasOrigin.
type pushOutcome struct {
	// hasOrigin is false when the repository has no origin: nothing ran.
	hasOrigin bool
	// upToDate reports that origin's main already was the commit sent:
	// nothing was transferred.
	upToDate bool
	// sent is the commit the push named as origin's new main; zero when
	// local main does not exist.
	sent plumbing.Hash
}

// PushMain implements remoteapp.Repository: commit pushed to origin as its
// main, as a fast-forward that, with expected, also requires origin's main
// to still be that commit (pushMain). "" stands for local main as it is
// when the push starts; a repository without origin is a no-op. When go-git
// fails in a way the git binary may not (systemGitMayRecover), the push
// runs again with git.
//
// Errors: remoteapp.ErrPushRejected, wrapped, when origin's main moved or
// is not an ancestor of commit; the other errors of pushMain.
// Concurrency: safe from any goroutine and any process. It takes no lock:
// origin moves its main under its own ref lock, and of two racing pushes it
// refuses one.
//
// Time: O(t) | Space: O(t), where t is the size of the objects origin lacks.
func (s *Store) PushMain(ctx context.Context, commit, expected string) (remoteapp.Pushed, error) {
	outcome, err := s.rt.pushMain(ctx, s.repoPath, plumbing.NewHash(commit), plumbing.NewHash(expected))
	return remoteapp.Pushed{Origin: outcome.hasOrigin, UpToDate: outcome.upToDate}, err
}

// pushMain pushes the commit local to origin as its refs/heads/main,
// without force; a zero local stands for local main as it is when the push
// starts. When expected is not zero the push also requires origin's main to
// still be at that commit, so a remote that moved since the last fetch is
// rejected up front instead of after go-git walks the local history looking
// for the new remote tip.
//
// Guarantees: origin's main moves only by fast-forward, and only to the
// commit the outcome names (sent): the push names the commit, not the
// branch, so a write that moves local main while the push runs is not
// published by it. A push that transferred something is recorded in the
// tracking ref refs/remotes/origin/main (trackPush), and so is one that
// found origin's main at the commit already while the tracking ref said
// otherwise. A repository without origin gives the zero outcome and no
// error.
// Errors: the context's error; remoteapp.ErrPushRejected, with go-git's or
// git's error as text, when origin refused because its main moved; "push git
// repo: ..." wrapping go-git's error (matching domain.ErrRefChanged when
// go-git lost a race on a ref), with git's error appended as text when the
// fallback failed too; those of opening the repository, of originRemote and
// of authForURL. A local main that does not read (a torn or symbolic ref)
// is no error here: the push then names the branch, and fails, or not, as
// go-git reads the ref.
// Concurrency: it uses a handle of its own, not acquireRepo, so the cached
// handle is never locked during network I/O.
// Why a remote of its own, without fetch refspecs: through the configured
// one go-git moves the tracking ref itself once the push is done, by
// rewriting the file in place, without a lock and without a reflog entry,
// under the fetches and the compare-and-swaps that move the same ref.
//
// Time: O(t) | Space: O(t), where t is the size of the objects origin lacks.
func (rt *Runtime) pushMain(ctx context.Context, repoPath string, local, expected plumbing.Hash) (pushOutcome, error) {
	if err := ctx.Err(); err != nil {
		return pushOutcome{}, err
	}
	repo, err := openStableRepo(repoPath)
	if err != nil {
		return pushOutcome{}, err
	}
	origin, found, err := originRemote(repo)
	if err != nil || !found {
		return pushOutcome{}, err
	}
	auth, err := authForURL(firstURL(origin))
	if err != nil {
		return pushOutcome{}, err
	}
	gitDir := resolveGitDir(repoPath)
	if local.IsZero() {
		local, _ = readRefValue(gitDir, plumbing.ReferenceName(mainRefName))
	}
	spec := mainPushRefSpec
	if !local.IsZero() {
		spec = config.RefSpec(local.String() + ":" + mainRefName)
	}
	// Where the tracking ref is before the push: what trackPush moves it
	// from. A ref that does not read is left alone.
	tracked, trackErr := readRefValue(gitDir, plumbing.ReferenceName(remoteMainRefName))

	options := &git.PushOptions{
		RemoteName: originRemoteName,
		RefSpecs:   []config.RefSpec{spec},
		Auth:       auth,
	}
	if !expected.IsZero() {
		options.RequireRemoteRefs = []config.RefSpec{config.RefSpec(expected.String() + ":" + mainRefName)}
	}
	remote := git.NewRemote(repo.Storer, &config.RemoteConfig{Name: originRemoteName, URLs: origin.URLs})

	err = retryTornRefRead(ctx, func() error { return remote.PushContext(ctx, options) })
	outcome := pushOutcome{hasOrigin: true, sent: local}
	switch {
	case err == nil:
	case errors.Is(err, git.NoErrAlreadyUpToDate):
		outcome.upToDate = true
	case isPushRejection(err):
		return pushOutcome{hasOrigin: true}, fmt.Errorf("%w: %v", remoteapp.ErrPushRejected, err)
	case systemGitMayRecover(err):
		// git records the push in the tracking ref itself when the remote is
		// configured to track main; trackPush, below, finds it moved then.
		fallbackErr := rt.pushWithSystemGit(ctx, repoPath, spec)
		if errors.Is(fallbackErr, remoteapp.ErrPushRejected) {
			return pushOutcome{hasOrigin: true}, fallbackErr
		}
		if fallbackErr != nil {
			return pushOutcome{}, fmt.Errorf("push git repo: %w (git push fallback: %v)", err, fallbackErr)
		}
	default:
		return pushOutcome{}, fmt.Errorf("push git repo: %w", refChanged(err))
	}
	if trackErr == nil && !local.IsZero() && tracked != local {
		rt.trackPush(gitDir, tracked, local)
	}
	return outcome, nil
}

// trackPush records a push in refs/remotes/origin/main, which it moves from
// tracked, the value it had before the push, to pushed, so that ahead and
// behind counts, and the next push, start from what origin has without
// another fetch.
//
// Guarantees: none, it is best effort: when the tracking ref is no longer
// at tracked (a fetch moved it first) or the update fails, the ref stays as
// it is, and the next fetch sets it. The move is a compare-and-swap through
// git's lockfile protocol, with a reflog line, and without a flush: the ref
// repeats what origin holds, so a power loss costs one fetch at most.
// Concurrency: safe against any other writer of the ref.
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs, which the
// swap reads when the ref is not a loose file.
func (rt *Runtime) trackPush(gitDir string, tracked, pushed plumbing.Hash) {
	_ = rt.updateRefCAS(gitDir, refUpdate{
		Name:     plumbing.ReferenceName(remoteMainRefName),
		Expected: tracked,
		Next:     pushed,
		Message:  "ledgerdb push: main published to origin",
		NoSync:   true,
	})
}

// retryTornRefRead runs op, and again while it fails because go-git read a
// loose ref another writer was replacing: go-git reads every loose ref, and
// one being rewritten in place is empty for an instant
// (dotgit.ErrEmptyRefFile), while on Windows one being renamed (another
// writer's main.lock) cannot be opened at all (a sharing violation). It
// waits 5, 10, 20, 40 and 80 ms before the five reruns.
//
// Errors: op's last error; the context's error when it ends during a wait.
// Concurrency: blocks the calling goroutine.
// Why a rerun is safe: fetch and push are idempotent.
//
// Time: up to six runs of op and 155 ms of waits | Space: O(1) besides op.
func retryTornRefRead(ctx context.Context, op func() error) error {
	err := op()
	for delay := 5 * time.Millisecond; delay <= 80*time.Millisecond; delay *= 2 {
		if !errors.Is(err, dotgit.ErrEmptyRefFile) && !isSharingViolation(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		err = op()
	}
	return err
}

// originRemote returns the configuration of the origin remote of repo; found
// is false when the repository has none (a local-only database).
//
// Errors: "read git remote: ..." wrapping go-git's error.
// Concurrency: reads the configuration through repo, which the caller owns.
//
// Time: O(g) | Space: O(g), where g is the size of the git configuration,
// which go-git reads.
func originRemote(repo *git.Repository) (*config.RemoteConfig, bool, error) {
	remote, err := repo.Remote(originRemoteName)
	if err != nil {
		if errors.Is(err, git.ErrRemoteNotFound) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read git remote: %w", err)
	}
	return remote.Config(), true, nil
}

// firstURL returns the URL credentials are looked up for: the first one of
// the remote, or "" when it has none.
func firstURL(remote *config.RemoteConfig) string {
	if len(remote.URLs) == 0 {
		return ""
	}
	return remote.URLs[0]
}

// originAuth resolves the origin remote and the credentials for its first
// URL (authForURL). found is false when the repository has no origin (a
// local-only database).
//
// Errors: those of originRemote and of authForURL.
// Concurrency: reads the configuration through repo, which the caller owns.
//
// Time: O(g) | Space: O(g), where g is the size of the git configuration,
// which go-git reads.
func originAuth(repo *git.Repository) (transport.AuthMethod, bool, error) {
	origin, found, err := originRemote(repo)
	if err != nil || !found {
		return nil, false, err
	}
	auth, err := authForURL(firstURL(origin))
	if err != nil {
		return nil, false, err
	}
	return auth, true, nil
}

// pushRaceMarkers are the reasons go-git and git-receive-pack give when the
// remote ref is not where the pusher expected: another writer pushed first.
var pushRaceMarkers = []string{
	"non-fast-forward",
	"fetch first",
	"required to be",
	"failed to update ref",
	"failed to lock",
	"cannot lock ref",
	"stale info",
	"incorrect old value",
}

// isPushRejection reports whether err is origin refusing a push because its
// main is not where the pusher expected, which another pass resolves: a
// non-fast-forward update, or a remote-side refusal or RequireRemoteRefs
// mismatch whose text holds one of pushRaceMarkers, in any case. Other
// refusals (a protected branch, a hook) are not.
//
// Time: O(m·k) | Space: O(m), where m is the length of err's text and k the
// total length of the markers.
func isPushRejection(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if strings.Contains(msg, "non-fast-forward update") {
		return true
	}
	msg = strings.ToLower(msg)
	// go-git reports remote-side refusals as "command error on <ref>: <reason>"
	// and RequireRemoteRefs mismatches as "remote ref <ref> required to be ...".
	if !strings.Contains(msg, "command error on") && !strings.Contains(msg, "required to be") {
		return false
	}
	return hasAnyMarker(msg, pushRaceMarkers)
}

// hasAnyMarker reports whether msg contains one of markers.
//
// Time: O(m·k) | Space: O(1), where m is len(msg) and k the total length of
// the markers.
func hasAnyMarker(msg string, markers []string) bool {
	for _, marker := range markers {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// systemGitMayRecover reports whether a fetch, push or clone that go-git
// failed may succeed with the git binary. git applies the user's own setup:
// credential helpers and, over SSH, the agent, the keys, known hosts files and
// host aliases of ~/.ssh/config, and every algorithm OpenSSH supports. go-git
// takes HTTPS tokens from the environment only (authForURL), offers only the
// agent's keys over SSH, checks host keys against ~/.ssh/known_hosts and
// /etc/ssh/ssh_known_hosts, and supports fewer algorithms.
//
// It matches failures to authenticate the user or the server and to agree on
// algorithms. Network failures (connection refused, unknown host, timeouts),
// rejected pushes and cancellations are left out: git would fail the same
// way, or the caller handles them.
//
// Time: O(m·k) | Space: O(m), where m is the length of err's text and k the
// total length of the markers.
func systemGitMayRecover(err error) bool {
	if err == nil || isPushRejection(err) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var keyErr *knownhosts.KeyError
	var algoErr *ssh.AlgorithmNegotiationError
	switch {
	case errors.Is(err, transport.ErrAuthenticationRequired),
		errors.Is(err, transport.ErrAuthorizationFailed),
		errors.Is(err, transport.ErrRepositoryNotFound):
		// go-git: HTTP 401, 403 and 404, and SSH servers reporting a missing
		// or inaccessible repository, which is what they tell a key of
		// another account.
		return true
	case errors.As(err, &keyErr):
		// x/crypto/ssh/knownhosts: the host key is not in go-git's known
		// hosts files ("knownhosts: key is unknown") or differs from the one
		// recorded there ("knownhosts: key mismatch"), which go-git also
		// reports when it negotiates another key type than the one recorded.
		return true
	case errors.As(err, &algoErr):
		// x/crypto/ssh: "ssh: no common algorithm for <kind>; ...": the
		// server offers none of the algorithms go-git uses, while OpenSSH
		// knows more and ~/.ssh/config may enable older ones.
		return true
	}
	msg := strings.ToLower(err.Error())
	// GitHub over SSH: "ERROR: Permission to <owner>/<repo>.git denied to
	// <user>.": the key offered belongs to an account without access.
	if strings.Contains(msg, "permission to ") && strings.Contains(msg, " denied to ") {
		return true
	}
	return hasAnyMarker(msg, systemGitRecoverableMarkers)
}

// systemGitRecoverableMarkers are the lowercased texts of the failures
// systemGitMayRecover matches although no typed error carries them.
var systemGitRecoverableMarkers = []string{
	// The texts this check matched before it knew the types above. go-git
	// passes most server messages on as text, "unknown error: <first stderr
	// line>", such as "unknown error: remote: Repository not found".
	"authentication required",
	"authorization failed",
	"repository not found",
	"permission denied",
	// x/crypto/ssh: the server accepted none of the keys offered ("ssh:
	// unable to authenticate, attempted methods [none publickey], no
	// supported methods remain").
	"ssh: unable to authenticate",
	// OpenSSH servers disconnect a client that offers more keys than
	// MaxAuthTries: go-git offers every key of the agent, OpenSSH only the
	// ones ~/.ssh/config allows for the host.
	"too many authentication failures",
	// go-git: no SSH agent to take keys from (SSH_AUTH_SOCK unset or not
	// answering; on Windows, neither Pageant nor the OpenSSH agent running).
	"error creating ssh agent",
	// go-git: neither ~/.ssh/known_hosts nor /etc/ssh/ssh_known_hosts exists.
	"unable to find any valid known_hosts file",
}

// pushWithSystemGit retries a push go-git could not complete (see
// systemGitMayRecover) with the git CLI, so the user's credential helpers,
// SSH configuration and agent apply: `git push --porcelain origin <spec>`,
// where spec names the commit pushMain chose. It never prompts and never
// touches the process's stdio: a resident `serve --stdio` process owns
// stdout for its protocol, and a prompt would hang a background writer
// forever.
//
// Errors: remoteapp.ErrPushRejected, with git's error as text, when origin
// refused main because it moved (porcelainRejected, isPushRejection); the
// other errors of runRemoteGit.
// Concurrency: as runRemoteGit.
//
// Time: O(t) | Space: O(o), where t is the size of the objects origin lacks
// and o the size of git's output.
func (rt *Runtime) pushWithSystemGit(ctx context.Context, repoPath string, spec config.RefSpec) error {
	out, err := rt.runRemoteGit(ctx, repoPath, "push", "--porcelain", originRemoteName, string(spec))
	if err == nil {
		return nil
	}
	if porcelainRejected(out.stdout) || isPushRejection(err) {
		return fmt.Errorf("%w: %v", remoteapp.ErrPushRejected, err)
	}
	return err
}

// fetchWithSystemGit mirrors pushWithSystemGit for fetches: origin's main
// into its tracking ref only (remoteMainRefSpec), no tags. --refmap= stops
// git from also applying a configured fetch refspec (a mirror-style
// "+refs/heads/*:refs/heads/*" would force-update local main).
//
// Errors: those of runRemoteGit.
// Concurrency: as runRemoteGit; the caller holds the fetch lock.
//
// Time: O(t) | Space: O(o), where t is the size of what origin sends and o
// the size of git's output.
func (rt *Runtime) fetchWithSystemGit(ctx context.Context, repoPath string) error {
	_, err := rt.runRemoteGit(ctx, repoPath, "fetch", "--no-tags", "--refmap=", originRemoteName, string(remoteMainRefSpec))
	return err
}

// porcelainRaceReasons are the reasons `git push --porcelain` gives on the
// "!" line of a ref origin refused because it moved.
var porcelainRaceReasons = []string{"non-fast-forward", "fetch first", "stale info"}

// porcelainRejected reports whether the output of `git push --porcelain`
// holds a refused ref ("!" line) for one of porcelainRaceReasons.
//
// Time: O(o·k) | Space: O(1), where o is len(stdout) and k the total length
// of the reasons.
func porcelainRejected(stdout string) bool {
	for line := range strings.SplitSeq(stdout, "\n") {
		if strings.HasPrefix(line, "!") && hasAnyMarker(line, porcelainRaceReasons) {
			return true
		}
	}
	return false
}
