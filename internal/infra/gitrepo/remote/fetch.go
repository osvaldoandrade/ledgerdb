package remote

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/storage/filesystem"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// remoteMainRefSpec is the only refspec fetched: origin's main lands in its
// remote-tracking ref and local branches are never written by a fetch. It is
// forced, so the tracking ref follows origin even after a rewrite there;
// local main takes remote work only through a later compare-and-swap.
const remoteMainRefSpec = config.RefSpec("+" + domain.MainRef + ":" + domain.RemoteMainRef)

// Fetched is what one fetch saw of origin.
//
// Invariants: Tip and Before are zero when HasOrigin is false.
type Fetched struct {
	// HasOrigin is false when the repository has no origin remote: nothing
	// was fetched.
	HasOrigin bool
	// Tip is origin's main, or zero when the remote has no main yet.
	Tip plumbing.Hash
	// Before is the tracking ref as it was when the fetch took its lock;
	// zero when it did not exist, did not read, or was not asked for.
	Before plumbing.Hash
}

// lockFetch takes the fetch lock of o for the repository at repoPath and
// returns the function that releases it. It puts the fetches of one process
// in line without a system call; lockPackDir, which FetchMain takes right
// after it, does the same between processes, where the platform can.
//
// Guarantees: two fetches of one repository through o never overlap when
// they spell its path alike. The key is repoPath as given, like the key of
// the handle cache of the runtime: the driver resolved the path once, so
// the stores of one repository share a lock.
// Errors: the context's error when it ends before the lock is free; nothing
// is held then.
// Concurrency: blocks until the lock is free or ctx ends. A lock lives as
// long as o: one channel per repository ever fetched.
// Why: two fetches of the same objects receive the same pack, and go-git
// writes the index of a pack under its final name, in place, before it
// renames the pack: the second fetch finds that index, keeps it whatever
// state it is in, and renames its own pack in, so readers see a pack whose
// index is still being written. And a fetch right after another one is
// wasted work anyway.
// Why a channel of one and not a mutex: a fetch waits here behind another
// one's network exchange, and a wait for a mutex cannot be cancelled.
// Why it stays beside the lock of the directory: the fetches of one
// process, the ones of a resident server among them, queue here on a
// channel, woken as soon as the one before ends, where the lock of the
// directory can only be asked again and again; and it is the one lock
// Windows has.
//
// Time: O(1), plus the wait | Space: O(1).
func (o *Origin) lockFetch(ctx context.Context, repoPath string) (func(), error) {
	value, ok := o.fetchLocks.Load(repoPath)
	if !ok {
		value, _ = o.fetchLocks.LoadOrStore(repoPath, make(chan struct{}, 1))
	}
	held := value.(chan struct{})
	select {
	case held <- struct{}{}:
		return func() { <-held }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// FetchMain fetches origin's main into refs/remotes/origin/main, and
// nothing else: integrating it into local main is a separate step of the
// store, protected by compare-and-swap. When go-git fails in a way the git
// binary may not (SystemGitMayRecover: credentials, host keys, algorithms),
// the fetch runs again with git. With wantBefore the result also says where
// the tracking ref was before the fetch, for the one caller that integrates
// what it fetches (gitrepo.Store.FetchMain); the others spare the read.
// flush is what flushes a file the fetch wrote to the device: the caller's
// runtime gives its own, which tests count.
//
// Guarantees: no local branch is written. The packs the fetch wrote are
// flushed, and their directory, before it returns, so main can be
// fast-forwarded into them. That holds for every fetch go-git makes, which
// stores whatever it receives as one pack. A fetch the git program made in
// its place may have stored a small transfer as loose objects instead (git
// unpacks one of fewer than a hundred objects unless fetch.unpackLimit says
// otherwise), and those are flushed only as far as git's own core.fsync
// says: nothing here flushes them. The result has HasOrigin false, and
// nothing ran, when the repository has no origin; a zero Tip when origin
// has no main.
// Errors: the context's error, also when it ends while the fetch waits for
// another one; go-git's error, wrapped (matching domain.ErrRefChanged when
// go-git lost a race on the tracking ref), and git's beside it, wrapped
// too, when the fallback failed as well; those of opening the repository, of
// originAuth, of flushing the packs and their directory (flushNewPacks)
// and of reading the tracking ref.
// Concurrency: holds the fetch lock of o for the repository (lockFetch) and
// the lock of the directory of its packs (lockPackDir) during the transfer,
// so that it overlaps no other fetch of the repository, of this process or,
// where the platform locks a directory, of another. It opens a repository
// of its own (objstore.OpenStableRepo), not the runtime's handle, so the
// cached handle is never locked during network I/O.
//
// Time: O(t + f·log f) | Space: O(t + f), where t is the size of what
// origin sends, which go-git writes to a pack and indexes, and f the number
// of files in objects/pack, listed before and after; plus the costs of
// objstore.OpenStableRepo and of readTrackingRef.
func (o *Origin) FetchMain(ctx context.Context, repoPath string, wantBefore bool, flush func(*os.File) error) (Fetched, error) {
	if err := ctx.Err(); err != nil {
		return Fetched{}, err
	}
	repo, err := objstore.OpenStableRepo(repoPath)
	if err != nil {
		return Fetched{}, err
	}
	auth, found, err := originAuth(repo)
	if err != nil || !found {
		return Fetched{}, err
	}
	gitDir, err := gitDirOf(repo)
	if err != nil {
		return Fetched{}, err
	}
	unlock, err := o.lockFetch(ctx, repoPath)
	if err != nil {
		return Fetched{}, err
	}
	defer unlock()
	packsBefore, release, err := lockPackDir(ctx, gitDir)
	if err != nil {
		return Fetched{}, err
	}
	defer release()
	result := Fetched{HasOrigin: true}
	if wantBefore {
		result.Before, _ = objstore.ReadRef(gitDir, plumbing.ReferenceName(domain.RemoteMainRef))
	}

	err = retryTornRefRead(ctx, func() error {
		return repo.FetchContext(ctx, &git.FetchOptions{
			RemoteName: OriginName,
			RefSpecs:   []config.RefSpec{remoteMainRefSpec},
			Auth:       auth,
			Tags:       git.NoTags,
		})
	})
	switch {
	case err == nil, errors.Is(err, git.NoErrAlreadyUpToDate):
	case errors.Is(err, transport.ErrEmptyRemoteRepository), errors.Is(err, git.NoMatchingRefSpecError{}):
		// The remote has no main yet: there is nothing to integrate.
		return Fetched{HasOrigin: true}, nil
	case SystemGitMayRecover(err):
		if fallbackErr := o.FetchWithSystemGit(ctx, repoPath); fallbackErr != nil {
			return Fetched{}, fmt.Errorf("fetch git repo: %w (git fetch fallback: %w)", err, fallbackErr)
		}
	default:
		return Fetched{}, fmt.Errorf("fetch git repo: %w", objstore.RefChanged(err))
	}

	if err := o.flushNewPacks(gitDir, packsBefore, flush); err != nil {
		return Fetched{}, err
	}
	if result.Tip, err = readTrackingRef(gitDir); err != nil {
		return Fetched{}, err
	}
	return result, nil
}

// gitDirOf returns the git directory of a repository a fetch opened itself
// (objstore.OpenStableRepo): the root of its storage. The handles of the
// runtime's cache wrap their storage, and the runtime has a gitDirOf of its
// own for them, which this package cannot reach.
//
// Errors: one without a sentinel when repo is not stored in the operating
// system's filesystem, which no repository OpenStableRepo opened is.
func gitDirOf(repo *git.Repository) (string, error) {
	storage, ok := repo.Storer.(*filesystem.Storage)
	if !ok {
		return "", errors.New("ref update requires filesystem storage")
	}
	return storage.Filesystem().Root(), nil
}

// readTrackingRef reads refs/remotes/origin/main after a fetch, up to three
// times, 1 ms apart.
//
// Errors: those of the last read (see objstore.ReadRef).
// Concurrency: no lock. go-git rewrites the tracking ref in place, so a
// fetch running at the same time in another process can expose a
// half-written value for an instant; a later read sees the whole one.
//
// Time: O(p), plus at most 2 ms of waits | Space: O(1), where p is the size
// of packed-refs (see objstore.ReadRef).
func readTrackingRef(gitDir string) (plumbing.Hash, error) {
	tip, err := objstore.ReadRef(gitDir, plumbing.ReferenceName(domain.RemoteMainRef))
	for retry := 0; err != nil && retry < 2; retry++ {
		time.Sleep(time.Millisecond)
		tip, err = objstore.ReadRef(gitDir, plumbing.ReferenceName(domain.RemoteMainRef))
	}
	return tip, err
}

// listPackFiles returns the names of the files in objects/pack; none when
// the directory cannot be read (a repository without packs yet).
// flushNewPacks lists them after a fetch, against the listing lockPackDir
// made before it transferred anything, to know what the fetch added.
//
// Time: O(f·log f) | Space: O(f), where f is the number of files in
// objects/pack, which os.ReadDir sorts.
func listPackFiles(gitDir string) map[string]struct{} {
	files := make(map[string]struct{})
	entries, err := os.ReadDir(filepath.Join(gitDir, "objects", "pack"))
	if err != nil {
		return files
	}
	for _, entry := range entries {
		files[entry.Name()] = struct{}{}
	}
	return files
}

// flushNewPacks flushes to the device, with flush, the pack, index and
// reverse index files that appeared in objects/pack since before was
// listed, then the directory, so that main can be fast-forwarded into what
// a fetch brought. The packs a fetch wrote are flushed at every durability:
// they are no write of the store, and the tracking ref go-git moves next to
// them names them at once.
//
// Errors: those of objstore.FlushPath for a file that cannot be opened or
// flushed, unless it vanished (a concurrent repack); the error of the flush
// of the directory, wrapped as the pack writer of a document write wraps it
// ("sync pack directory: ..."): the caller is about to move main into these
// packs, and a pack whose name is not on disk is no pack after a power loss.
// Concurrency: no lock; the files are only read.
// Why nothing on Windows: the files of a pack are read-only, and Windows
// cannot flush a read-only handle; NTFS journals the metadata.
//
// Time: O(f·log f) | Space: O(f), where f is the number of files in
// objects/pack (listPackFiles); one flush for each file that is new.
func (o *Origin) flushNewPacks(gitDir string, before map[string]struct{}, flush func(*os.File) error) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	packDir := filepath.Join(gitDir, "objects", "pack")
	flushed := false
	for name := range listPackFiles(gitDir) {
		if _, ok := before[name]; ok {
			continue
		}
		switch filepath.Ext(name) {
		case ".pack", ".idx", ".rev":
		default:
			continue
		}
		if err := objstore.FlushPath(filepath.Join(packDir, name), flush); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		flushed = true
	}
	if !flushed {
		return nil
	}
	if err := o.Ops.FullDir(packDir); err != nil {
		return fmt.Errorf("sync pack directory: %w", err)
	}
	return nil
}
