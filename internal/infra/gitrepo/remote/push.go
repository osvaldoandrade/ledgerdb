package remote

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/storage/filesystem/dotgit"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

// OriginName is the only remote LedgerDB fetches from and pushes to.
const OriginName = "origin"

// MainPushRefSpec publishes local main, by name, as origin's main: what a
// push sends when it was given no commit and main does not exist, so that
// the push still reaches origin and reports what origin says. It is never
// forced: a push may only fast-forward the remote, so it cannot discard
// remote work. PushMain is its one user in production; it is exported for
// the two tests of package gitrepo that push through git themselves (see
// PushWithSystemGit).
const MainPushRefSpec = config.RefSpec(domain.MainRef + ":" + domain.MainRef)

// Origin is the remote side of one runtime of the adapter: what pushes to
// origin, fetches from it and clones with the git program, for every
// repository of the process.
//
// Invariants: Git and Ops point at the program and the flush primitives of
// the runtime that owns the origin, which sets both before the first call
// and never moves them; an origin is not copied once it is in use (it
// holds locks). What the pointers name may be replaced between
// operations, as tests do on a runtime of their own.
// Concurrency: safe for concurrent use. An origin holds no handle of the
// runtime: each operation opens a repository of its own, so that no wait
// for the network holds the handle local operations share.
// Why pointers: the runtime keeps its git and its flush primitives in
// plain fields that tests replace after the runtime was made; an origin
// that copied them would go on starting the git it was made with.
type Origin struct {
	// Git is the program the fallbacks start when go-git could not
	// authenticate (PushWithSystemGit, FetchWithSystemGit,
	// CloneWithSystemGit).
	Git *gitexec.Program
	// Ops are the flush primitives the tracking ref moves with, and the
	// directory of the packs a fetch wrote is flushed with.
	Ops *objstore.Ops
	// fetchLocks maps a repository path, as given, to the channel of one
	// that puts the fetches of this process in line (lockFetch; those of
	// other processes wait on the repository itself, lockPackDir). The zero
	// value is ready.
	fetchLocks sync.Map
}

// Pushed describes a push that did not fail.
//
// Invariants: UpToDate implies HasOrigin; Sent is zero unless HasOrigin.
type Pushed struct {
	// HasOrigin is false when the repository has no origin: nothing ran.
	HasOrigin bool
	// UpToDate reports that origin's main already was the commit sent:
	// nothing was transferred.
	UpToDate bool
	// Sent is the commit the push named as origin's new main; zero when
	// local main does not exist.
	Sent plumbing.Hash
}

// PushMain pushes the commit local to origin as its refs/heads/main,
// without force; a zero local stands for local main as it is when the push
// starts. When expected is not zero the push also requires origin's main to
// still be at that commit, so a remote that moved since the last fetch is
// rejected up front instead of after go-git walks the local history looking
// for the new remote tip. The push git makes when go-git could not requires
// the same, whenever git can be asked without being told to force
// (pushLease).
//
// Guarantees: origin's main moves only by fast-forward, and only to the
// commit the outcome names (Sent): the push names the commit, not the
// branch, so a write that moves local main while the push runs is not
// published by it. A push that transferred something is recorded in the
// tracking ref refs/remotes/origin/main (trackPush), and so is one that
// found origin's main at the commit already while the tracking ref said
// otherwise. A repository without origin gives the zero outcome and no
// error.
// Errors: the context's error; remoteapp.ErrPushRejected, wrapping go-git's
// or git's error, when origin refused because its main moved; go-git's
// error, wrapped (matching domain.ErrRefChanged when go-git lost a race on
// a ref), and git's beside it, wrapped too, when the fallback failed as well;
// those of opening the repository, of originRemote and of AuthForURL;
// errNoURL. A local main that does not read (a torn or symbolic ref) is no
// error here: the push then names the branch, and fails, or not, as go-git
// reads the ref.
// Concurrency: it opens a repository of its own (objstore.OpenStableRepo),
// not the runtime's handle, so the cached handle is never locked during
// network I/O.
// Why a remote of its own, without fetch refspecs: through the configured
// one go-git moves the tracking ref itself once the push is done, by
// rewriting the file in place, without a lock and without a reflog entry,
// under the fetches and the compare-and-swaps that move the same ref.
//
// Time: O(t) | Space: O(t), where t is the size of the objects origin lacks;
// plus the costs of objstore.OpenStableRepo and of reading and moving the
// refs (objstore.ReadRef, trackPush).
func (o *Origin) PushMain(ctx context.Context, repoPath string, local, expected plumbing.Hash) (Pushed, error) {
	if err := ctx.Err(); err != nil {
		return Pushed{}, err
	}
	repo, err := objstore.OpenStableRepo(repoPath)
	if err != nil {
		return Pushed{}, err
	}
	origin, found, err := originRemote(repo)
	if err != nil || !found {
		return Pushed{}, err
	}
	// go-git pushes to the last URL (a pushurl comes after every url), so the
	// credentials are those of that one: another may be of another host.
	last := len(origin.URLs) - 1
	if last < 0 || origin.URLs[last] == "" {
		return Pushed{}, errNoURL
	}
	auth, err := AuthForURL(origin.URLs[last])
	if err != nil {
		return Pushed{}, err
	}
	gitDir := objstore.ResolveGitDir(repoPath)
	if local.IsZero() {
		local, _ = objstore.ReadRef(gitDir, plumbing.ReferenceName(domain.MainRef))
	}
	spec := MainPushRefSpec
	if !local.IsZero() {
		spec = config.RefSpec(local.String() + ":" + domain.MainRef)
	}
	// Where the tracking ref is before the push: what trackPush moves it
	// from. A ref that does not read is left alone.
	tracked, trackErr := objstore.ReadRef(gitDir, plumbing.ReferenceName(domain.RemoteMainRef))

	options := &git.PushOptions{
		RemoteName: OriginName,
		RefSpecs:   []config.RefSpec{spec},
		Auth:       auth,
	}
	if !expected.IsZero() {
		options.RequireRemoteRefs = []config.RefSpec{config.RefSpec(expected.String() + ":" + domain.MainRef)}
	}
	remote := git.NewRemote(repo.Storer, &config.RemoteConfig{Name: OriginName, URLs: origin.URLs})

	err = retryTornRefRead(ctx, func() error { return remote.PushContext(ctx, options) })
	outcome := Pushed{HasOrigin: true, Sent: local}
	switch {
	case err == nil:
	case errors.Is(err, git.NoErrAlreadyUpToDate):
		outcome.UpToDate = true
	case isPushRejection(err):
		return Pushed{HasOrigin: true}, fmt.Errorf("%w: %w", remoteapp.ErrPushRejected, err)
	case SystemGitMayRecover(err):
		// git records the push in the tracking ref itself when the remote is
		// configured to track main; trackPush, below, finds it moved then.
		fallbackErr := o.gitPush(ctx, repoPath, spec, pushLease(repo, local, expected))
		if errors.Is(fallbackErr, remoteapp.ErrPushRejected) {
			return Pushed{HasOrigin: true}, fallbackErr
		}
		if fallbackErr != nil {
			return Pushed{}, fmt.Errorf("push git repo: %w (git push fallback: %w)", err, fallbackErr)
		}
	default:
		return Pushed{}, fmt.Errorf("push git repo: %w", objstore.RefChanged(err))
	}
	if trackErr == nil && !local.IsZero() && tracked != local {
		o.trackPush(gitDir, tracked, local)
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
func (o *Origin) trackPush(gitDir string, tracked, pushed plumbing.Hash) {
	_ = objstore.UpdateRef(gitDir, objstore.RefUpdate{
		Name:     plumbing.ReferenceName(domain.RemoteMainRef),
		Expected: tracked,
		Next:     pushed,
		Message:  "ledgerdb push: main published to origin",
		NoSync:   true,
	}, *o.Ops)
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
		if !errors.Is(err, dotgit.ErrEmptyRefFile) && !platform.IsSharingViolation(err) {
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
// Errors: go-git's error, wrapped.
// Concurrency: reads the configuration through repo, which the caller owns.
//
// Time: O(g) | Space: O(g), where g is the size of the git configuration,
// which go-git reads.
func originRemote(repo *git.Repository) (*config.RemoteConfig, bool, error) {
	remote, err := repo.Remote(OriginName)
	if err != nil {
		if errors.Is(err, git.ErrRemoteNotFound) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read git remote: %w", err)
	}
	return remote.Config(), true, nil
}

// errNoURL ends a fetch or a push when the git configuration has an origin
// but no URL for it, such as a section that holds a refspec alone, or an
// empty one.
//
// Why it is refused here: go-git's fetch panics without a URL, and an empty
// one is the current directory of the process to it, so a push wrote main
// into whatever repository that directory was.
var errNoURL = errors.New("read git remote: origin has no URL (set remote.origin.url)")

// originAuth resolves the origin remote and the credentials for its first
// URL (AuthForURL). found is false when the repository has no origin (a
// local-only database).
//
// Errors: those of originRemote and of AuthForURL; errNoURL.
// Concurrency: reads the configuration through repo, which the caller owns.
//
// Time: O(g) | Space: O(g), where g is the size of the git configuration,
// which go-git reads.
func originAuth(repo *git.Repository) (transport.AuthMethod, bool, error) {
	origin, found, err := originRemote(repo)
	if err != nil || !found {
		return nil, false, err
	}
	if len(origin.URLs) == 0 || origin.URLs[0] == "" {
		return nil, false, errNoURL
	}
	auth, err := AuthForURL(origin.URLs[0])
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

// SystemGitMayRecover reports whether a fetch, push or clone that go-git
// failed may succeed with the git binary. git applies the user's own setup:
// credential helpers and, over SSH, the agent, the keys, known hosts files and
// host aliases of ~/.ssh/config, and every algorithm OpenSSH supports. go-git
// takes HTTPS tokens from the environment only (AuthForURL), offers only the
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
func SystemGitMayRecover(err error) bool {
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
// SystemGitMayRecover matches although no typed error carries them.
var systemGitRecoverableMarkers = []string{
	// The texts of the failures the types above stand for, when they come
	// without the type: go-git passes most server messages on as text,
	// "unknown error: <first stderr line>", such as "unknown error: remote:
	// Repository not found".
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

// PushWithSystemGit is gitPush without a lease: the push of the git CLI as
// the two tests of package gitrepo that call it, on the origin of a
// runtime, start it (TestGitRefusesARepositoryAnotherUserOwns pins git's
// ownership check on it and TestGitErrorsKeepTheWordsOfEachCall its error
// text). Production pushes through PushMain, which gives gitPush the lease
// of its expected commit.
//
// Errors, concurrency and cost: those of gitPush.
func (o *Origin) PushWithSystemGit(ctx context.Context, repoPath string, spec config.RefSpec) error {
	return o.gitPush(ctx, repoPath, spec, "")
}

// gitPush retries a push go-git could not complete (see
// SystemGitMayRecover) with the git CLI, so the user's credential helpers,
// SSH configuration and agent apply: `git push --porcelain [<lease>] origin
// <spec>`, where spec names the commit PushMain chose and lease, when not
// empty, is the option of pushLease that makes git require origin's main to
// be where PushMain expects it. It never prompts and never touches the
// process's stdio: a resident `serve --stdio` process owns stdout for its
// protocol, and a prompt would hang a background writer forever.
//
// Errors: remoteapp.ErrPushRejected, wrapping git's error, when origin
// refused main because it moved, a lease that no longer holds ("stale
// info") included (porcelainRejected, isPushRejection); the other errors of
// gitexec.Program.RunRemote.
// Concurrency: as RunRemote.
//
// Time: O(t) | Space: O(o), where t is the size of the objects origin lacks
// and o the size of git's output.
func (o *Origin) gitPush(ctx context.Context, repoPath string, spec config.RefSpec, lease string) error {
	args := make([]string, 0, 5)
	args = append(args, "push", "--porcelain")
	if lease != "" {
		args = append(args, lease)
	}
	out, err := o.Git.RunRemote(ctx, repoPath, append(args, OriginName, string(spec))...)
	if err == nil {
		return nil
	}
	if porcelainRejected(out.Stdout) || isPushRejection(err) {
		return fmt.Errorf("%w: %w", remoteapp.ErrPushRejected, err)
	}
	return err
}

// pushLease returns the option that makes `git push` require origin's main
// to be at expected, as the push of go-git requires it
// (PushOptions.RequireRemoteRefs): --force-with-lease=refs/heads/main:
// <expected>. It returns "" when the push must go without one: nothing is
// expected, the push names the branch and no commit, or local does not
// descend from expected.
//
// Why only for a descendant: git knows no lease that is not also a licence
// to force. With the option, git moves origin's main from expected to any
// commit, an unrelated one included; a commit that descends from expected
// is one git would move it to anyway, as a fast-forward, so there the
// option adds the requirement and nothing else. Without it git refuses
// what go-git refuses for the other commits whenever origin's main is at
// expected (not a fast-forward); only a main that moved to another
// ancestor of local, which go-git refuses and the next pass of a sync
// pushes to, is taken at once.
//
// Time: O(d) | Space: O(d), where d is the commits descends walks.
func pushLease(repo *git.Repository, local, expected plumbing.Hash) string {
	if local.IsZero() || expected.IsZero() || !descends(repo, local, expected) {
		return ""
	}
	return "--force-with-lease=" + domain.MainRef + ":" + expected.String()
}

// descends reports whether the commit old is tip or one of its ancestors by
// first parents: whether a move of a branch from old to tip is a
// fast-forward of LedgerDB's linear history. The two first-parent chains
// are walked in lockstep, tip's first, and the walk ends where tip's chain
// reaches old (true), where the chains meet below old, at the root of
// tip's chain, or at a commit that does not read (false).
//
// Guarantees: false is the answer that costs nothing but the lease: a
// history that reaches old only through a second parent (a merge made
// outside LedgerDB) is pushed without one.
// Concurrency: reads through repo, which the caller owns.
// Why lockstep: a tip that parted from old is told after as many commits as
// the two sides made since, not after the whole history of the repository,
// which a walk of tip's chain alone would read to its root.
//
// Time: O(d) | Space: O(d), where d is the commits read: up to twice the
// longer distance from tip and from old to where their chains meet.
func descends(repo *git.Repository, tip, old plumbing.Hash) bool {
	below := make(map[plumbing.Hash]struct{}) // old's chain, old excluded
	above := make(map[plumbing.Hash]struct{}) // tip's chain
	parent := func(hash plumbing.Hash) plumbing.Hash {
		commit, err := repo.CommitObject(hash)
		if err != nil || len(commit.ParentHashes) == 0 {
			return plumbing.ZeroHash
		}
		return commit.ParentHashes[0]
	}
	for under := old; !tip.IsZero(); tip = parent(tip) {
		if tip == old {
			return true
		}
		if _, met := below[tip]; met {
			return false
		}
		above[tip] = struct{}{}
		if under.IsZero() {
			continue
		}
		if under = parent(under); !under.IsZero() {
			if _, met := above[under]; met {
				return false
			}
			below[under] = struct{}{}
		}
	}
	return false
}

// FetchWithSystemGit mirrors PushWithSystemGit for fetches: origin's main
// into its tracking ref only (remoteMainRefSpec), no tags. --refmap= stops
// git from also applying a configured fetch refspec (a mirror-style
// "+refs/heads/*:refs/heads/*" would force-update local main).
//
// Errors: those of gitexec.Program.RunRemote.
// Concurrency: as RunRemote; FetchMain, its caller in production, holds
// the fetch lock.
// Why exported: as PushWithSystemGit.
//
// Time: O(t) | Space: O(o), where t is the size of what origin sends and o
// the size of git's output.
func (o *Origin) FetchWithSystemGit(ctx context.Context, repoPath string) error {
	_, err := o.Git.RunRemote(ctx, repoPath, "fetch", "--no-tags", "--refmap=", OriginName, string(remoteMainRefSpec))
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
