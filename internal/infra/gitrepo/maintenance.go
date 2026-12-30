package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/maint"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// Repack strategies reported by Maintainer.Repack. The maintenance record,
// which other tools read, stores them: they never change.
const (
	// RepackGeometric merges packs so each is at least twice the size of the
	// next (git >= 2.33). Loose objects, reachable or not, are rolled into the
	// new pack, so nothing stays loose and nothing is deleted.
	RepackGeometric = "geometric"
	// RepackIncremental packs reachable loose objects into a new pack (older
	// git); unreachable loose objects are left for prune.
	RepackIncremental = "incremental"
	// RepackFullCruft rewrites everything reachable into one pack and keeps
	// recently unreachable objects in a cruft pack (git >= 2.37).
	RepackFullCruft = "full-cruft"
	// RepackFull rewrites everything reachable into one pack and loosens
	// recently unreachable objects (older git).
	RepackFull = "full"
)

// maxFsckOutput caps the git output a fsck report or a git error carries
// (8 KiB): fsck of a damaged repository can name every broken object.
const maxFsckOutput = 8 << 10

// Maintainer implements maintenance.RepoMaintainer, the git plumbing of
// `ledgerdb maintenance run`, for the repository at repoPath. It shells out
// to the git CLI because go-git cannot repack or prune.
//
// Invariants: rt is never nil; repoPath is used as given, as a Store uses
// its path (the path the driver resolved). A maintainer serves one run:
// every composition root makes one for each `maintenance run`.
// Concurrency: a Maintainer never changes after NewMaintainer, but for
// start, which its first git command fills, once (sync.Once), and held,
// which LockExclusive and Unlock set (atomic), and its
// methods may be called from any goroutine. As the port requires, the
// methods of the steps of a run (PackRefs, ExpireReflogs, Repack,
// RemoveOrphanPacks, PruneLoose, CheckConnectivity) run while their caller
// holds the lock LockExclusive returned: repack and prune delete files
// that concurrent writers and readers could still use. ReadRecord,
// WriteRecord and ObjectStats need no lock: the record is replaced whole,
// and the count only reads (serve asks it between requests, without the
// lock, whether maintenance is due).
type Maintainer struct {
	// rt holds the handle LockExclusive closes the pack files of, the git
	// version Repack reads and the hooks the deletions honor.
	rt *Runtime
	// repoPath is the repository every method works on.
	repoPath string
	// held is the lock file of the repository while the lock LockExclusive
	// returned is held, nil otherwise: every git of the maintainer inherits
	// it (gitexec.Call.Lock).
	held atomic.Pointer[os.File]
	// start is how the git commands of this maintainer are started: what
	// does not change during a run and costs system calls to find, asked
	// once, by the first command, for the four or five a run makes.
	start struct {
		sync.Once
		// found is the git binary as PATH gives it and the ceiling that
		// keeps git's discovery in repoPath (gitexec.Found).
		found gitexec.Found
		// options make git take the repository for what a git handed the
		// git directory by name takes it for (asNamedGitDir).
		options []string
	}
}

// NewMaintainer returns the git maintenance adapter of rt for the
// repository at repoPath, which shares the handle of the stores of rt bound
// to the same path.
func (rt *Runtime) NewMaintainer(repoPath string) *Maintainer {
	return &Maintainer{rt: rt, repoPath: repoPath}
}

// maintenanceLock is what LockExclusive returns: the exclusive repository
// lock and, on Windows, the runtime's handle of the repository, held
// together.
//
// Concurrency: Unlock may be called from any goroutine, any number of
// times; once makes the first call the only one that releases.
type maintenanceLock struct {
	once sync.Once
	m    *Maintainer
	lock *objstore.RepoLock
	// resume gives the handle back where LockExclusive kept it
	// (Runtime.closeForGit).
	resume func()
}

// Unlock gives the handle back, then releases the repository lock (the
// reverse of the order LockExclusive took them in), and returns the lock's
// error. Only the first call releases anything; every later one returns
// nil.
//
// Guarantees: the git commands of the maintainer no longer inherit the
// lock file once Unlock began.
//
// Time: O(1) | Space: O(1): an unlock and a close of the lock file.
func (l *maintenanceLock) Unlock() error {
	var err error
	l.once.Do(func() {
		l.m.held.Store(nil)
		l.resume()
		err = l.lock.Unlock()
	})
	return err
}

// LockExclusive takes the cross-process lock of the repository of m
// exclusively and holds it until Unlock: no LedgerDB writer, of any
// process, writes while repack and prune delete files. The order (file lock
// first, handle second) matches writers, so the two cannot deadlock.
//
// Guarantees: the pack files the handle of the runtime keeps open are
// closed, so that Windows lets repack and prune replace them, and on
// Windows the handle is held until Unlock, so that no reader of this
// process opens one meanwhile; elsewhere the handle is free again when
// LockExclusive returns, and the readers of the process go on beside the
// run as those of another process do (Runtime.closeForGit). Until Unlock,
// every git the maintainer starts inherits the lock file, so the lock
// lasts for as long as one of them runs, also when this process is killed
// (gitexec.Call.Lock; not on Windows). Nothing is created in a path that
// is not a repository, since requireGitDir runs before the lock file is
// opened.
// Errors: requireGitDir's; domain.ErrRepoBusy itself when writers keep the
// lock past timeout; ctx.Err() itself when ctx ends first, also while it
// waits for the handle; the other errors of objstore.LockRepoExclusive; the
// handle cache's (take), after which the lock is released again.
// Concurrency: until Unlock, blocks the LedgerDB writers of the repository
// in every process and, on Windows, every operation of the runtime on it.
//
// Time: O(p + f) | Space: O(1), where p is the cost of taking the handle
// (see take) and f the number of pack files the handle keeps open,
// which are closed; plus the wait for the lock, at most timeout.
func (m *Maintainer) LockExclusive(ctx context.Context, timeout time.Duration) (maintenanceapp.Unlocker, error) {
	if _, err := requireGitDir(m.repoPath); err != nil {
		return nil, err
	}
	lock, err := objstore.LockRepoExclusive(ctx, m.repoPath, timeout)
	if err != nil {
		return nil, err
	}
	resume, err := m.rt.closeForGit(ctx, m.repoPath)
	if err != nil {
		_ = lock.Unlock()
		return nil, err
	}
	m.held.Store(lock.File())
	return &maintenanceLock{m: m, lock: lock, resume: resume}, nil
}

// ObjectStats counts the loose objects and pack files of the repository of
// m on disk, without git; see maint.ObjectStats.
//
// Errors: requireGitDir's; maint.ObjectStats'.
// Concurrency: takes no lock and no handle, and needs neither: it lists
// directories and reads twelve bytes of each pack index, and passes over a
// file that goes away meanwhile. Under the exclusive lock (a maintenance
// run) the counts are exact; without it (serve's check of whether
// maintenance is due) a write or a repack under way makes them
// approximate, which is all those callers need (doctor counts the same
// way, through maint.ObjectStats).
//
// Time: see maint.ObjectStats; requireGitDir adds three stat calls.
func (m *Maintainer) ObjectStats(ctx context.Context) (domain.ObjectStats, error) {
	gitDir, err := requireGitDir(m.repoPath)
	if err != nil {
		return domain.ObjectStats{}, err
	}
	return maint.ObjectStats(ctx, gitDir)
}

// git runs git with args against exactly the repository of m, with its
// output captured, and returns the combined output for diagnostics, also
// with an error. Maintenance answers a path that holds no repository with
// its own error, so the path is checked before git starts.
//
// Requires: args[0] is the git command; errors name it.
// Guarantees: git runs as gitexec.Program.RunIn runs every git of the adapter:
// started in the repository, which it finds itself, under a ceiling and in the
// runner's environment, so neither discovery nor the environment can point it
// at another repository, and it never writes to this process's stdout (the
// serve protocol stream) nor waits for a terminal; the output is stdout and
// stderr, each trimmed, joined by a newline and trimmed again. Because git
// discovers the repository, it decides whether to trust it: one another user
// owns is refused ("detected dubious ownership", unless safe.directory lists
// it) before git reads its configuration or runs one of its hooks. In
// everything else git takes the repository as a git handed the git directory
// by name does (asNamedGitDir): for bare, or for a checkout of its own
// directory. With the configuration of `ledgerdb init` that is a
// checkout, so a full repack writes no bitmap; with the one git's own clone
// writes it is bare, and the repack writes one.
// Errors: requireGitDir's; gitexec.Program.RunIn's, which name the command
// and wrap ctx.Err() when ctx ended, which killed git, and otherwise the
// error of running git, followed by its stderr cut at maxFsckOutput
// (gitexec.Call.Cut), git's refusal of a repository it does not trust among
// them.
// Concurrency: safe from any goroutine; the first call fills m.start, the
// others read it. Git has exited when it returns.
// Why not --git-dir: a git directory given by name is one git trusts
// without looking. With it pack-refs, reflog expire, repack, prune and fsck
// would run on a repository another user owns, obey its configuration and
// run its hooks (reference-transaction, when pack-refs moves the refs),
// where every other git of the package is refused.
// Why m.start: the ceiling asks the kernel for the name of the directory
// and the options read the configuration, which is two files opened for
// each command. Asked once, and with the search of PATH for git asked once
// as well, a run does that work once, not once for each of its commands.
// The path is still checked before each command.
//
// Time: O(g) | Space: O(e), where g is the work of the git command and e the
// size of its output.
func (m *Maintainer) git(ctx context.Context, args ...string) (string, error) {
	gitDir, err := requireGitDir(m.repoPath)
	if err != nil {
		return "", err
	}
	m.start.Do(func() {
		if program, err := exec.LookPath(m.rt.git.Name()); err == nil {
			m.start.found.Program = program
		}
		if dir, err := filepath.Abs(m.repoPath); err == nil {
			m.start.found.Ceiling = gitexec.Ceiling(dir)
		}
		m.start.options = asNamedGitDir(m.repoPath, gitDir, m.rt.git.Environ())
	})
	// The options go before the command, so the label is set here:
	// RunIn would name the call after its first argument.
	call := gitexec.Call{Label: "git " + args[0], Cut: maxFsckOutput, Found: m.start.found, Lock: m.held.Load()}
	out, err := m.rt.git.RunIn(ctx, m.repoPath, call, append(slices.Clip(m.start.options), args...)...)
	return out.Combined(), err
}

// PackRefs moves the loose refs of the repository of m into packed-refs
// (git pack-refs --all).
//
// Errors: those of Maintainer.git.
//
// Time: O(r) | Space: O(r), in git, where r is the number of refs.
func (m *Maintainer) PackRefs(ctx context.Context) error {
	_, err := m.git(ctx, "pack-refs", "--all")
	return err
}

// ExpireReflogs drops the reflog entries older than expire, a date git
// reads (git reflog expire --all).
//
// Errors: those of Maintainer.git.
//
// Time: O(e) | Space: O(e), in git, where e is the number of reflog entries.
func (m *Maintainer) ExpireReflogs(ctx context.Context, expire string) error {
	_, err := m.git(ctx, "reflog", "expire", "--expire="+expire, "--all")
	return err
}

// Repack packs the loose objects of the repository of m with the
// strategy repackPlan picks for the installed git, and returns that
// strategy, also when git fails to repack.
//
// Errors: detectGitVersion's, with no strategy; then those of
// Maintainer.git.
//
// Time: O(o) | Space: O(o), in git, where o is the number of objects it
// writes: the loose ones and those of the packs it merges, every reachable
// object for a full repack.
func (m *Maintainer) Repack(ctx context.Context, full bool, unreachableExpire string) (string, error) {
	version, err := m.rt.detectGitVersion(ctx)
	if err != nil {
		return "", err
	}
	strategy, args := repackPlan(version, full, unreachableExpire)
	if _, err := m.git(ctx, args...); err != nil {
		return strategy, err
	}
	return strategy, nil
}

// RemoveOrphanPacks deletes the pack files without an index and the indexes
// without a pack file that were last modified more than minAge ago; see
// maint.RemoveOrphanPacks.
//
// Errors: requireGitDir's; ctx.Err() itself; maint.RemoveOrphanPacks'.
//
// Time: see maint.RemoveOrphanPacks; requireGitDir adds three stat calls.
func (m *Maintainer) RemoveOrphanPacks(ctx context.Context, minAge time.Duration) (int, error) {
	gitDir, err := requireGitDir(m.repoPath)
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return maint.RemoveOrphanPacks(filepath.Join(gitDir, "objects", "pack"), time.Now().Add(-minAge), m.rt.removePackFile)
}

// PruneLoose deletes the unreachable loose objects older than expire, a date
// git reads (git prune --expire).
//
// Errors: those of Maintainer.git.
//
// Time: O(o) | Space: O(o), in git, where o is the number of objects: git
// marks every reachable one before it deletes the loose ones it did not
// reach.
func (m *Maintainer) PruneLoose(ctx context.Context, expire string) error {
	_, err := m.git(ctx, "prune", "--expire="+expire)
	return err
}

// CheckConnectivity runs `git fsck --connectivity-only`. Problems are
// reported in the result, not as an error; an error means fsck could not run.
//
// Guarantees: OK is true only when fsck exited with 0; Output is git's
// output as Maintainer.git joins it, cut at maxFsckOutput.
// Errors: those of Maintainer.git, but for git's non-zero exit, which is the
// report's OK false.
//
// Time: O(o) | Space: O(o), in git, where o is the number of reachable
// objects.
func (m *Maintainer) CheckConnectivity(ctx context.Context) (maintenanceapp.FsckReport, error) {
	output, err := m.git(ctx, "fsck", "--connectivity-only", "--no-dangling", "--no-progress")
	report := maintenanceapp.FsckReport{OK: err == nil, Output: gitexec.TruncateOutput(output, maxFsckOutput)}
	var exitErr *exec.ExitError
	if err != nil && !errors.As(err, &exitErr) {
		return report, err
	}
	return report, nil
}

// gitVersion is the version of the installed git: the numbers the repack
// strategies depend on, and the version as `git version` wrote it.
type gitVersion struct {
	major, minor int
	// raw is the version field of `git version`, e.g. "2.39.2.windows.1".
	// Only String reads it.
	raw string
}

// atLeast reports whether v is major.minor or a later release.
func (v gitVersion) atLeast(major, minor int) bool {
	if v.major != major {
		return v.major > major
	}
	return v.minor >= minor
}

// String returns the version as git wrote it. Only tests call it:
// TestCharacterizationObjectCountsAndSizes pins the text.
func (v gitVersion) String() string {
	return v.raw
}

// detectGitVersion runs `git version` once per runtime: the first answer
// that parses is cached in rt; a failure is not, so a cancelled run or a git
// installed later does not stick.
//
// Errors: one that wraps exec.ErrNotFound when git is not on PATH; that of
// gitexec.Program.Run, which wraps ctx.Err(), when ctx ended git while it
// ran; one that wraps the cause of any other failure to run git, followed
// by git's stderr; parseGitVersion's.
// Concurrency: holds rt.versionCache's lock while git runs, so concurrent
// first calls run git once and wait for its answer.
//
// Time: O(1) | Space: O(1), plus one run of git when nothing is cached.
func (rt *Runtime) detectGitVersion(ctx context.Context) (gitVersion, error) {
	rt.versionCache.Lock()
	defer rt.versionCache.Unlock()
	if rt.versionCache.version != nil {
		return *rt.versionCache.version, nil
	}
	// A context that ended before git starts reads as any other failure to
	// run it, trailing colon included.
	started := ctx.Err() == nil
	out, err := rt.git.Run(ctx, gitexec.Call{}, "version")
	// The cause without the runner's label and wording: this call words
	// its errors itself.
	switch cause := errors.Unwrap(err); {
	case err == nil:
	case errors.Is(cause, exec.ErrNotFound):
		return gitVersion{}, fmt.Errorf("maintenance requires the git CLI: %w", cause)
	case started && ctx.Err() != nil:
		return gitVersion{}, err
	default:
		return gitVersion{}, fmt.Errorf("git version: %w: %s", cause, strings.TrimSpace(out.Stderr))
	}
	version, err := parseGitVersion(out.Stdout)
	if err != nil {
		return gitVersion{}, err
	}
	rt.versionCache.version = &version
	return version, nil
}

// parseGitVersion parses "git version 2.39.2.windows.1" style output: the
// third field is the version, whose first two dot-separated parts start with
// the major and the minor number.
//
// Guarantees: raw is the third field whole; a minor part that does not start
// with a digit reads as 0 ("2.x" is 2.0).
// Errors: no sentinel; one, which quotes the output, when it is not "git
// version <v> ...", and one, which quotes v, when v does not start with a
// number.
//
// Time: O(n) | Space: O(n), where n is len(output).
func parseGitVersion(output string) (gitVersion, error) {
	fields := strings.Fields(output)
	if len(fields) < 3 || fields[0] != "git" || fields[1] != "version" {
		return gitVersion{}, fmt.Errorf("unrecognized git version output %q", strings.TrimSpace(output))
	}
	var numbers [2]int // major, minor
	for i, part := range strings.SplitN(fields[2], ".", len(numbers)) {
		end := 0
		for end < len(part) && part[end] >= '0' && part[end] <= '9' {
			end++
		}
		n, err := strconv.Atoi(part[:end])
		if err != nil {
			if i == 0 {
				return gitVersion{}, fmt.Errorf("unrecognized git version %q", fields[2])
			}
			break
		}
		numbers[i] = n
	}
	return gitVersion{major: numbers[0], minor: numbers[1], raw: fields[2]}, nil
}

// repackPlan picks the repack invocation for the installed git: the strategy
// to report, and the arguments of git that carry it out.
//
// Guarantees: every plan deletes the packs it makes redundant (-d), packs
// only local objects (-l) and keeps quiet (-q); unreachableExpire bounds what
// a full repack keeps of the unreachable objects.
func repackPlan(version gitVersion, full bool, unreachableExpire string) (string, []string) {
	switch {
	case full && version.atLeast(2, 37):
		// Cruft packs keep recently unreachable objects (with their mtimes)
		// for the grace period instead of exploding them into loose files.
		return RepackFullCruft, []string{"repack", "-d", "-l", "-q", "--cruft", "--cruft-expiration=" + unreachableExpire}
	case full:
		// -A (not -a) loosens recently unreachable objects instead of dropping
		// them, so the prune grace period still applies (like git gc).
		return RepackFull, []string{"repack", "-A", "-d", "-l", "-q", "--unpack-unreachable=" + unreachableExpire}
	case version.atLeast(2, 33):
		return RepackGeometric, []string{"repack", "-d", "-l", "-q", "--geometric=2"}
	default:
		return RepackIncremental, []string{"repack", "-d", "-l", "-q"}
	}
}
