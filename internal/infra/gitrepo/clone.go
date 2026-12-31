package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// Clone makes a bare copy of a LedgerDB repository at path and writes the
// db.yaml it needs (db.yaml is not versioned, so a clone never receives it).
//
// path is resolved first: a relative one against the working directory of
// the process, and "." and ".." elements, doubled and trailing separators as
// text (filepath.Abs); nothing is expanded and links are kept. The clone, its
// db.yaml and the texts of its errors then use the absolute path.
//
// When go-git fails in a way the git binary may not
// (remote.SystemGitMayRecover: it could not authenticate, for one), the clone
// is retried once with git, as fetches and pushes are, and gives the same
// repository.
//
// When the format of the cloned documents is ambiguous the clone is kept, no
// db.yaml is written and the returned error (wrapping ErrFormatAmbiguous)
// explains how to choose one with `ledgerdb repair manifest`.
//
// A main that holds a collection git takes for its own directory is not
// cloned: it is what a fetch and a sync refuse to bring into a repository
// (refuseGitDirCollections), and a clone is the fetch of a repository that
// has nothing yet. The copy is looked at where its format is sampled for
// db.yaml (writeClonedManifest), and removed when it is refused.
//
// Requires: nothing exists at path; its parent directories are created. The
// clone use case trims path and derives it from url when it is blank, so it
// is never empty here (the empty path would resolve to the working
// directory, which exists).
// Guarantees: the clone has the git configuration of `ledgerdb init`
// (applyRepoDefaults) and, unless the format is ambiguous, a db.yaml. When
// the copy itself fails, or is refused for what its main holds, nothing is
// left at path, or the error says what could not be removed. Clone flushes
// nothing of the copy, at any durability: go-git
// flushes nothing it writes, the git program of the fallback only what its
// own core.fsync says, and Clone adds no flush to either, so a power loss
// soon after a clone may leave it torn or incomplete, to be cloned again.
// Only db.yaml is flushed, by its writer.
// Errors: the context's error; os.ErrExist, wrapped, when something is at
// path, and the other errors of ensureClonePath; those of the credentials
// (remote.AuthForURL); go-git's, wrapped, and git's beside it, wrapped too,
// when the fallback failed as well; domain.ErrInvalidCollectionName,
// wrapped, with the text a fetch gives it, for a main that holds a
// collection git takes for its own directory, and the error of removing
// the refused copy joined to it ("... (remove refused clone: ...)") when
// the copy could not be removed, so that the caller learns that path still
// holds it; those of applyRepoDefaults;
// domain.ErrFormatAmbiguous, wrapped (writeClonedManifest); those of reading
// and writing db.yaml. Other errors name the failed step.
// Concurrency: safe from any goroutine for distinct paths. It drops the
// handle rt may cache for the absolute path, so that a long-lived process
// (SDK, serve) that knew a repository deleted before the clone reads the new
// one.
// Why on the runtime, and why it resolves: the target is an argument of the
// operation, not a repository a store is bound to, and no driver resolved
// it; the clone use case, in the use-case ring, does no I/O.
//
// Time: O(t + m) | Space: O(t), where t is the size of the repository
// transferred and m the cost of inferring its manifest (inferManifest).
func (rt *Runtime) Clone(ctx context.Context, url, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("resolve repo path: %w", err)
	}
	if err := ensureClonePath(path); err != nil {
		return err
	}
	auth, err := remote.AuthForURL(url)
	if err != nil {
		return err
	}

	if err := rt.cloneMain(ctx, url, path, auth); err != nil {
		if !remote.SystemGitMayRecover(err) {
			return fmt.Errorf("clone git repo: %w", err)
		}
		if fallbackErr := rt.origin.CloneWithSystemGit(ctx, url, path); fallbackErr != nil {
			return fmt.Errorf("clone git repo: %w (git clone fallback: %w)", err, fallbackErr)
		}
	}
	rt.invalidateRepo(path)

	repo, err := git.PlainOpen(path)
	if err != nil {
		return fmt.Errorf("open cloned repo: %w", err)
	}
	if err := applyRepoDefaults(repo); err != nil {
		return err
	}
	err = rt.writeClonedManifest(ctx, path)
	if errors.Is(err, domain.ErrInvalidCollectionName) {
		// A main no fetch would bring in: as when the copy fails, nothing
		// is left at path. The handle goes first: Windows removes no file
		// that is open.
		rt.invalidateRepo(path)
		if removeErr := platform.RetrySharing(func() error { return os.RemoveAll(path) }); removeErr != nil {
			return fmt.Errorf("%w (remove refused clone: %w)", err, removeErr)
		}
	}
	return err
}

// cloneMain clones with refs/heads/main as the branch to set up locally.
// LedgerDB reads and writes only main, while the remote HEAD may name another
// branch, or nothing at all: a repository created by `ledgerdb init` keeps
// go-git's HEAD -> refs/heads/master, which never exists, and cloning that
// HEAD fails with "reference not found". Remotes without main fall back to
// their HEAD. The goGitClone hook of rt, when set, runs instead.
//
// Errors: go-git's, as they are (transport errors, ErrReferenceNotFound
// when the remote has neither main nor a HEAD that names a branch).
// Concurrency: the clone writes only below path.
//
// Time: O(t) | Space: O(t), where t is the size of the repository
// transferred.
func (rt *Runtime) cloneMain(ctx context.Context, url, path string, auth transport.AuthMethod) error {
	if hook := rt.hooks.goGitClone; hook != nil {
		return hook(url, path)
	}
	_, err := git.PlainCloneContext(ctx, path, true, &git.CloneOptions{
		URL:           url,
		Auth:          auth,
		ReferenceName: plumbing.ReferenceName(domain.MainRef),
	})
	if err == nil || !errors.Is(err, plumbing.ErrReferenceNotFound) {
		return err
	}
	// go-git removed the directory it created for the failed attempt.
	_, err = git.PlainCloneContext(ctx, path, true, &git.CloneOptions{URL: url, Auth: auth})
	return err
}

// writeClonedManifest stores the manifest inferManifest infers for the fresh
// clone at path (detected format, or defaults when there are no documents
// yet), so the repository no longer depends on detection. A db.yaml already
// there is kept: writeManifestFile refuses to replace it (os.ErrExist,
// ignored here). The inference is also where a clone is refused for what
// its main holds (inferManifest with cloned): nothing is written then.
//
// Requires: path is absolute (Clone resolved it); it is both the repository
// and the path the errors quote.
// Errors: those of ReadManifestFile and writeManifestFile;
// domain.ErrFormatAmbiguous, wrapped with path, when the documents do not
// share one format; domain.ErrInvalidCollectionName, wrapped, for a main
// that holds a collection git takes for its own directory; the other
// errors of inferManifest.
// Concurrency: db.yaml appears atomically (writeManifestFile writes a
// temporary file and renames it), so no reader sees it torn.
//
// Time: O(m) | Space: O(m), where m is the cost of inferManifest, which
// samples the documents.
func (rt *Runtime) writeClonedManifest(ctx context.Context, path string) error {
	file, err := ReadManifestFile(path)
	if err != nil {
		return err
	}
	if file.Exists {
		return nil
	}
	manifest, _, err := rt.inferManifest(ctx, path, path, true)
	if err != nil {
		if errors.Is(err, domain.ErrFormatAmbiguous) {
			return fmt.Errorf("repository cloned to %s, but %w", path, err)
		}
		return err
	}
	if err := writeManifestFile(rt.persistFile(true), path, manifest, false); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return nil
}

// ensureClonePath checks that nothing exists at path and creates its parent
// directories, so that a clone neither merges into nor replaces anything.
//
// Errors: os.ErrExist, wrapped, when a directory or a file is at path. Other
// errors name the failed step.
// Concurrency: a check, not a reservation: two clones to one path may both
// pass it.
//
// Time: O(c) | Space: O(1), where c is the number of components of path
// (MkdirAll creates the missing ones).
func ensureClonePath(path string) error {
	switch info, err := os.Stat(path); {
	case err == nil && info.IsDir():
		return fmt.Errorf("clone path already exists: %w", os.ErrExist)
	case err == nil:
		return fmt.Errorf("clone path is a file: %w", os.ErrExist)
	case !errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("check clone path: %w", err)
	}
	// filepath.Dir gives "." for a bare name, which needs no directory.
	if parent := filepath.Dir(path); parent != "." {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return fmt.Errorf("create parent directory: %w", err)
		}
	}
	return nil
}
