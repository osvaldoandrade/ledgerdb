package gitrepo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/osfs"
	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/cache"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/storage/filesystem"
	"github.com/go-git/go-git/v5/storage/filesystem/dotgit"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

// originRemoteName is the only remote LedgerDB fetches from and pushes to.
const originRemoteName = "origin"

// mainPushRefSpec publishes local main as origin's main. It is never forced:
// a push may only fast-forward the remote, so it cannot discard remote work.
var mainPushRefSpec = config.RefSpec(mainRefName + ":" + mainRefName)

// errPushRejected marks a push refused because origin's main moved (or is not
// an ancestor of local main). Fetching and integrating again resolves it:
// Sync runs another pass, and Push returns domain.ErrSyncConflict instead.
var errPushRejected = errors.New("push rejected: origin main moved")

// pushOutcome describes a push that did not fail.
//
// Invariants: upToDate implies hasOrigin.
type pushOutcome struct {
	// hasOrigin is false when the repository has no origin: nothing ran.
	hasOrigin bool
	// upToDate reports that origin's main already was local main: nothing
	// was transferred.
	upToDate bool
}

// Push sends local main of the repository of s to origin as a
// fast-forward; a repository without origin is a no-op. When go-git fails
// in a way the git binary may not (systemGitMayRecover), the push runs
// again with git.
//
// Errors: domain.ErrSyncConflict, bare, when origin's main moved or is not
// an ancestor of local main: run Sync to integrate it first; the other
// errors of pushMain.
// Concurrency: safe from any goroutine and any process. It takes no lock:
// origin moves its main under its own ref lock, and of two racing pushes it
// refuses one, which then returns domain.ErrSyncConflict.
//
// Time: O(t) | Space: O(t), where t is the size of the objects origin lacks.
func (s *Store) Push(ctx context.Context) error {
	_, err := pushMain(ctx, s.repoPath, plumbing.ZeroHash)
	if errors.Is(err, errPushRejected) {
		return domain.ErrSyncConflict
	}
	return err
}

// pushMain pushes refs/heads/main to origin without force. When expected is
// not zero the push also requires origin's main to still be at that commit,
// so a remote that moved since the last fetch is rejected up front instead of
// after go-git walks the local history looking for the new remote tip.
//
// Guarantees: origin's main moves only by fast-forward; a repository without
// origin gives the zero outcome and no error.
// Errors: the context's error; errPushRejected, with go-git's or git's
// error as text, when origin refused because its main moved; "push git
// repo: ..." wrapping go-git's error (matching domain.ErrRefChanged when
// go-git lost a race on a ref), with git's error appended as text when the
// fallback failed too; those of opening the repository and of originAuth.
// Concurrency: it uses a handle of its own, not acquireRepo, so the cached
// handle is never locked during network I/O.
//
// Time: O(t) | Space: O(t), where t is the size of the objects origin lacks.
func pushMain(ctx context.Context, repoPath string, expected plumbing.Hash) (pushOutcome, error) {
	if err := ctx.Err(); err != nil {
		return pushOutcome{}, err
	}
	repo, err := openStableRepo(repoPath)
	if err != nil {
		return pushOutcome{}, err
	}
	auth, found, err := originAuth(repo)
	if err != nil || !found {
		return pushOutcome{}, err
	}

	options := &git.PushOptions{
		RemoteName: originRemoteName,
		RefSpecs:   []config.RefSpec{mainPushRefSpec},
		Auth:       auth,
	}
	if !expected.IsZero() {
		options.RequireRemoteRefs = []config.RefSpec{config.RefSpec(expected.String() + ":" + mainRefName)}
	}

	err = retryTornRefRead(ctx, func() error { return repo.PushContext(ctx, options) })
	switch {
	case err == nil:
		return pushOutcome{hasOrigin: true}, nil
	case errors.Is(err, git.NoErrAlreadyUpToDate):
		return pushOutcome{hasOrigin: true, upToDate: true}, nil
	case isPushRejection(err):
		return pushOutcome{hasOrigin: true}, fmt.Errorf("%w: %v", errPushRejected, err)
	case systemGitMayRecover(err):
		fallbackErr := pushWithSystemGit(ctx, repoPath)
		if fallbackErr == nil {
			return pushOutcome{hasOrigin: true}, nil
		}
		if errors.Is(fallbackErr, errPushRejected) {
			return pushOutcome{hasOrigin: true}, fallbackErr
		}
		return pushOutcome{}, fmt.Errorf("push git repo: %w (git push fallback: %v)", err, fallbackErr)
	default:
		return pushOutcome{}, fmt.Errorf("push git repo: %w", refChanged(err))
	}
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

// originAuth resolves the origin remote and the credentials for its first
// URL (authForURL). found is false when the repository has no origin (a
// local-only database).
//
// Errors: "read git remote: ..." wrapping go-git's error; those of
// authForURL.
// Concurrency: reads the configuration through repo, which the caller owns.
//
// Time: O(g) | Space: O(g), where g is the size of the git configuration,
// which go-git reads.
func originAuth(repo *git.Repository) (transport.AuthMethod, bool, error) {
	remote, err := repo.Remote(originRemoteName)
	if err != nil {
		if errors.Is(err, git.ErrRemoteNotFound) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read git remote: %w", err)
	}
	remoteURL := ""
	if cfg := remote.Config(); cfg != nil && len(cfg.URLs) > 0 {
		remoteURL = cfg.URLs[0]
	}
	auth, err := authForURL(remoteURL)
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
// SSH configuration and agent apply. It never prompts and never touches the
// process's stdio: a resident `serve --stdio` process owns stdout for its
// protocol, and a prompt would hang a background writer forever.
//
// Errors: errPushRejected, with git's error as text, when origin refused
// main because it moved (porcelainRejected, isPushRejection); the other
// errors of runSystemGit.
// Concurrency: as runSystemGit.
//
// Time: O(t) | Space: O(o), where t is the size of the objects origin lacks
// and o the size of git's output.
func pushWithSystemGit(ctx context.Context, repoPath string) error {
	out, err := runSystemGit(ctx, repoPath, "push", "--porcelain", originRemoteName, string(mainPushRefSpec))
	if err == nil {
		return nil
	}
	if porcelainRejected(out.stdout) || isPushRejection(err) {
		return fmt.Errorf("%w: %v", errPushRejected, err)
	}
	return err
}

// fetchWithSystemGit mirrors pushWithSystemGit for fetches: origin's main
// into its tracking ref only (remoteMainRefSpec), no tags. --refmap= stops
// git from also applying a configured fetch refspec (a mirror-style
// "+refs/heads/*:refs/heads/*" would force-update local main).
//
// Errors: those of runSystemGit.
// Concurrency: as runSystemGit; the caller holds the fetch lock.
//
// Time: O(t) | Space: O(o), where t is the size of what origin sends and o
// the size of git's output.
func fetchWithSystemGit(ctx context.Context, repoPath string) error {
	_, err := runSystemGit(ctx, repoPath, "fetch", "--no-tags", "--refmap=", originRemoteName, string(remoteMainRefSpec))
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

// systemGitOutput is what a git process wrote to its standard output and
// error.
type systemGitOutput struct {
	stdout string
	stderr string
}

// runSystemGit runs git against repoPath (in the current directory when
// repoPath is empty, for a clone) with stdin closed, terminal and GUI
// credential prompts disabled, background gc off, and output captured; the
// captured stderr is part of the returned error.
//
// Errors: the context's error, before git starts; "git <command>: ...:
// <stderr>" wrapping the error of exec (exec.ErrNotFound when there is no
// git, an *exec.ExitError when git failed or was killed because ctx ended),
// without the stderr part when git wrote none.
// Concurrency: safe from any goroutine; the process never reads the
// caller's stdin nor writes its stdout or stderr. It is killed when ctx
// ends.
//
// Time: the time of the git command | Space: O(o), where o is the size of
// git's output.
func runSystemGit(ctx context.Context, repoPath string, args ...string) (systemGitOutput, error) {
	if err := ctx.Err(); err != nil {
		return systemGitOutput{}, err
	}
	full := []string{"-c", "gc.auto=0", "-c", "maintenance.auto=false"}
	if repoPath != "" {
		full = append(full, "-C", repoPath)
	}
	full = append(full, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	cmd.Env = append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GCM_INTERACTIVE=never",
		// A repository git creates keeps its refs in files, whatever
		// init.defaultRefFormat says: go-git cannot open one that keeps
		// them in a reftable. Releases without this variable have no other
		// format.
		"GIT_DEFAULT_REF_FORMAT=files",
	)
	// ssh asks for passphrases, passwords and host key confirmations on the
	// terminal, whatever GIT_TERMINAL_PROMPT says. SSH_ASKPASS_REQUIRE=force
	// (OpenSSH 8.4 and later) sends these questions to SSH_ASKPASS instead,
	// and false answers none of them: ssh skips the key or refuses the host.
	// git asks SSH_ASKPASS for HTTPS credentials too when neither
	// GIT_ASKPASS nor core.askPass is set, so no askpass dialog opens either.
	// A caller that set SSH_ASKPASS_REQUIRE keeps its own setup.
	if os.Getenv("SSH_ASKPASS_REQUIRE") == "" {
		cmd.Env = append(cmd.Env, "SSH_ASKPASS_REQUIRE=force", "SSH_ASKPASS=false")
	}
	// A nil Stdin reads from the null device: git and its helpers can never
	// consume (or block on) the caller's stdin.
	cmd.Stdin = nil
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	out := systemGitOutput{stdout: stdout.String(), stderr: stderr.String()}
	if err == nil {
		return out, nil
	}
	if msg := strings.TrimSpace(out.stderr); msg != "" {
		return out, fmt.Errorf("git %s: %w: %s", args[0], err, msg)
	}
	return out, fmt.Errorf("git %s: %w", args[0], err)
}

// openStableRepo opens a repository like git.PlainOpen, except that directory
// listings tolerate entries that vanish while they are listed.
//
// go-billy's ReadDir lstats every entry and fails the whole listing when one
// of them disappears in between, and go-git treats that IsNotExist failure on
// objects/pack as "no pack directory": the handle then indexes no packs at
// all and reports every packed object as not found for the rest of its life.
// go-git itself creates and renames loose-object temp files (tmp_obj_*)
// inside objects/pack, so any concurrent writer can trigger it.
//
// It opens a bare repository and a checkout with a .git directory that way.
// A checkout whose .git is a file (linked worktree, submodule) keeps
// go-git's own resolution, without the tolerant listing.
//
// Requires: repoPath is the path the caller was bound to (the driver
// resolved it); nothing here resolves it.
// Guarantees: repoPath is cleaned as text only (filepath.Clean, no system
// call), so a relative path is opened relative to the working directory and
// the empty path, which Fetch, Push and Sync pass on as the user gave it,
// names the working directory itself ("."), the directory it always named.
// Errors: "open git repo: ..." wrapping git.ErrRepositoryNotExists when
// repoPath does not exist, or else the error of os or go-git.
// Concurrency: the handle belongs to the caller: go-git's storage is not
// safe for concurrent use.
//
// Time: O(g + l) | Space: O(g + l), where g is the size of the git
// configuration, which go-git reads when it opens, and l is len(repoPath).
func openStableRepo(repoPath string) (*git.Repository, error) {
	dir := filepath.Clean(repoPath)
	dotGit := filepath.Join(dir, git.GitDirName)
	var dot, worktree billy.Filesystem
	switch info, err := os.Stat(dotGit); {
	case err == nil && info.IsDir():
		dot, worktree = osfs.New(dotGit), osfs.New(dir)
	case err == nil:
		// A .git file (linked worktree, submodule): keep go-git's resolution.
		repo, err := git.PlainOpen(dir)
		if err != nil {
			return nil, fmt.Errorf("open git repo: %w", err)
		}
		return repo, nil
	default:
		dot = osfs.New(dir)
	}
	if _, err := os.Stat(dir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("open git repo: %w", git.ErrRepositoryNotExists)
		}
		return nil, fmt.Errorf("open git repo: %w", err)
	}
	storage := filesystem.NewStorage(stableDirFS{Filesystem: dot}, cache.NewObjectLRUDefault())
	repo, err := git.Open(storage, worktree)
	if err != nil {
		return nil, fmt.Errorf("open git repo: %w", err)
	}
	return repo, nil
}

// stableDirFS is a billy filesystem whose ReadDir skips entries removed
// between listing the directory and reading their metadata, and pack files
// without their index (see stableFileInfos). Every other method is the
// wrapped filesystem's.
//
// Requires: the wrapped filesystem is an osfs rooted at Root(): ReadDir
// lists the operating system's directory itself.
// Concurrency: as the wrapped filesystem.
type stableDirFS struct {
	billy.Filesystem
}

// Capabilities reports the capabilities of the wrapped filesystem: the
// embedded billy.Filesystem interface does not carry the method, and
// without it billy.Capabilities would return its defaults, whatever the
// wrapped filesystem supports.
func (fs stableDirFS) Capabilities() billy.Capability {
	return billy.Capabilities(fs.Filesystem)
}

// ReadDir lists the directory dir, relative to the root, with os.ReadDir,
// and returns the metadata stableFileInfos keeps.
//
// Errors: the error of listing the directory (matching os.ErrNotExist when
// it does not exist); that of reading an entry's metadata, unless the entry
// vanished.
//
// Time: O(f) for a sorted listing | Space: O(f), where f is the number of
// entries (see stableFileInfos).
func (fs stableDirFS) ReadDir(dir string) ([]os.FileInfo, error) {
	entries, err := os.ReadDir(filepath.Join(fs.Root(), filepath.FromSlash(dir)))
	if err != nil {
		return nil, err
	}
	return stableFileInfos(entries)
}

// stableFileInfos returns the metadata of entries. It skips entries removed
// since the listing, and every pack-<hash>.pack whose pack-<hash>.idx is not
// listed with it.
//
// A pack file without its index is one git is still publishing (git renames
// the index last), one being deleted, or one left behind when its deletion
// removed the index but not the pack file: Windows refuses to delete a file
// that another process has open. git and packread ignore such a pack. go-git
// lists packs by their .pack file and loads the index of every pack it lists
// before its first packed read, so one pack without an index made every
// packed read through the handle fail with "packfile not found".
//
// os.ReadDir sorts entries by name, so a pack's .idx comes before its .pack,
// with only files of the same pack in between: the check costs a string
// comparison. Entries in another order are searched.
//
// Errors: that of reading an entry's metadata, unless the entry vanished.
//
// Time: O(f) for sorted entries, O(f²) at worst | Space: O(f), where f is
// len(entries).
func stableFileInfos(entries []os.DirEntry) ([]os.FileInfo, error) {
	infos := make([]os.FileInfo, 0, len(entries))
	idxBase := "" // pack-<hash> of the last index listed
	for _, entry := range entries {
		if name := entry.Name(); strings.HasPrefix(name, "pack-") {
			if base, ok := strings.CutSuffix(name, ".idx"); ok {
				idxBase = base
			} else if base, ok := strings.CutSuffix(name, ".pack"); ok && base != idxBase && !hasEntry(entries, base+".idx") {
				continue
			}
		}
		info, err := entry.Info()
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		infos = append(infos, info)
	}
	return infos, nil
}

// hasEntry reports whether entries holds a file called name: the search
// stableFileInfos falls back to when entries are not sorted.
//
// Time: O(f) | Space: O(1), where f is len(entries).
func hasEntry(entries []os.DirEntry, name string) bool {
	for _, entry := range entries {
		if entry.Name() == name {
			return true
		}
	}
	return false
}
