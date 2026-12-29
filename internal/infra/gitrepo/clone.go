package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Clone makes a bare copy of a LedgerDB repository at path and writes the
// db.yaml it needs (db.yaml is not versioned, so a clone never receives it).
//
// path is resolved first: a relative one against the working directory of
// the process, and "." and ".." elements, doubled and trailing separators as
// text (filepath.Abs); nothing is expanded and links are kept. The clone, its
// db.yaml and the texts of its errors then use the absolute path.
//
// When go-git fails in a way the git binary may not (systemGitMayRecover:
// it could not authenticate, for one), the clone is retried once with git,
// as fetches and pushes are, and gives the same repository.
//
// When the format of the cloned documents is ambiguous the clone is kept, no
// db.yaml is written and the returned error (wrapping ErrFormatAmbiguous)
// explains how to choose one with `ledgerdb repair manifest`.
//
// Requires: nothing exists at path; its parent directories are created. The
// clone use case trims path and derives it from url when it is blank, so it
// is never empty here (the empty path would resolve to the working
// directory, which exists).
// Guarantees: the clone has the git configuration of `ledgerdb init`
// (applyRepoDefaults) and, unless the format is ambiguous, a db.yaml. When
// the copy itself fails, nothing is left at path. Clone flushes nothing of
// the copy, at any durability: go-git flushes nothing it writes, the git
// program of the fallback only what its own core.fsync says, and Clone adds
// no flush to either, so a power loss soon after a clone may leave it torn
// or incomplete, to be cloned again. Only db.yaml is flushed, by its
// writer.
// Errors: the context's error; "resolve repo path: <cause>" when the working
// directory a relative path needs cannot be named; "clone path already
// exists" and "clone path is a file", wrapping os.ErrExist, and the other
// errors of ensureClonePath; those of the credentials (authForURL); "clone
// git repo: ..." wrapping go-git's error, with git's error appended as text
// when the fallback failed too; "open cloned repo: ..."; those of
// applyRepoDefaults; "repository cloned to <path>, but ..." wrapping
// domain.ErrFormatAmbiguous; those of reading and writing db.yaml.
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
	auth, err := authForURL(url)
	if err != nil {
		return err
	}

	if err := rt.cloneMain(ctx, url, path, auth); err != nil {
		if !systemGitMayRecover(err) {
			return fmt.Errorf("clone git repo: %w", err)
		}
		if fallbackErr := rt.cloneWithSystemGit(ctx, url, path); fallbackErr != nil {
			return fmt.Errorf("clone git repo: %w (git clone fallback: %v)", err, fallbackErr)
		}
	}
	rt.invalidateRepo(path)

	// Same git configuration as `ledgerdb init` (no automatic gc racing
	// writers, reflogs for every ref move).
	repo, err := git.PlainOpen(path)
	if err != nil {
		return fmt.Errorf("open cloned repo: %w", err)
	}
	if err := applyRepoDefaults(repo); err != nil {
		return err
	}
	return rt.writeClonedManifest(ctx, path)
}

// cloneMain clones with refs/heads/main as the branch to set up locally.
// LedgerDB reads and writes only main, while the remote HEAD may name another
// branch, or nothing at all: a repository created by `ledgerdb init` keeps
// go-git's HEAD -> refs/heads/master, which never exists, and cloning that
// HEAD fails with "reference not found". Remotes without main fall back to
// their HEAD as before. The goGitClone hook of rt, when set, runs instead.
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
		ReferenceName: plumbing.ReferenceName(mainRefName),
	})
	if err == nil || !errors.Is(err, plumbing.ErrReferenceNotFound) {
		return err
	}
	// go-git removed the directory it created for the failed attempt.
	_, err = git.PlainCloneContext(ctx, path, true, &git.CloneOptions{URL: url, Auth: auth})
	return err
}

// cloneWithSystemGit clones url into path with the git binary, under the
// rules of the fetch and push fallbacks (runRemoteGit: no prompts, stdin
// closed, output captured into the error), then gives the clone the layout
// of a go-git clone. When it fails, nothing is left at path.
//
// path did not exist when Clone started (ensureClonePath), so whatever is
// there now was left by the failed go-git attempt; it is removed first, as git
// refuses to clone into a directory that is not empty.
//
// Errors: "remove failed clone: ..." wrapping the error of removing what the
// go-git attempt left; those of runRemoteGit and adoptGoGitCloneLayout.
// Concurrency: as runRemoteGit.
//
// Time: O(t) | Space: O(o), where t is the size of the repository
// transferred and o the size of git's output.
func (rt *Runtime) cloneWithSystemGit(ctx context.Context, url, path string) error {
	if err := retrySharing(func() error { return os.RemoveAll(path) }); err != nil {
		return fmt.Errorf("remove failed clone: %w", err)
	}
	// --template= copies no hooks or other template files (go-git writes
	// none), and --origin names the remote origin whatever
	// clone.defaultRemoteName says.
	_, err := rt.runRemoteGit(ctx, "", "clone", "--bare", "--quiet", "--template=", "--origin", originRemoteName, "--", url, path)
	if err == nil {
		err = adoptGoGitCloneLayout(path)
	}
	if err != nil {
		// git removes a clone that fails, but not one it is killed in.
		_ = retrySharing(func() error { return os.RemoveAll(path) })
		return err
	}
	return nil
}

// adoptGoGitCloneLayout gives a repository cloned by `git clone --bare` the
// refs and configuration go-git's clone (cloneMain) writes. git copies every
// remote branch to a local branch and records no fetch refspec. go-git keeps
// the remote branches under refs/remotes/origin/, with the refspec that maps
// them there, and creates one local branch, main or else the branch the
// remote's HEAD names, which HEAD points to and which tracks origin.
//
// Errors: transport.ErrEmptyRemoteRepository for a remote without branches,
// and plumbing.ErrReferenceNotFound, wrapped, for one without main whose
// HEAD names no branch, as go-git's clone fails; "open cloned repo: ...",
// "read cloned refs: ...", "set <ref>: ...", "remove <ref>: ...", "set HEAD:
// ...", "read git config: ..." and "write git config: ..." wrapping go-git's
// errors; "cloned repository has no origin remote".
//
// Time: O(b) | Space: O(b), where b is the number of branches.
func adoptGoGitCloneLayout(path string) error {
	repo, err := git.PlainOpen(path)
	if err != nil {
		return fmt.Errorf("open cloned repo: %w", err)
	}
	refs, err := repo.References()
	if err != nil {
		return fmt.Errorf("read cloned refs: %w", err)
	}
	branches := make(map[plumbing.ReferenceName]plumbing.Hash)
	err = refs.ForEach(func(ref *plumbing.Reference) error {
		if ref.Name().IsBranch() && ref.Type() == plumbing.HashReference {
			branches[ref.Name()] = ref.Hash()
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("read cloned refs: %w", err)
	}

	// go-git's clone fails on a remote without branches, and on a remote
	// without main whose HEAD names no branch.
	if len(branches) == 0 {
		return transport.ErrEmptyRemoteRepository
	}
	local := plumbing.ReferenceName(mainRefName)
	if _, ok := branches[local]; !ok {
		head, err := repo.Storer.Reference(plumbing.HEAD)
		if err != nil || head.Type() != plumbing.SymbolicReference {
			return fmt.Errorf("remote HEAD: %w", plumbing.ErrReferenceNotFound)
		}
		local = head.Target()
		if _, ok := branches[local]; !ok {
			return fmt.Errorf("remote HEAD %s: %w", local, plumbing.ErrReferenceNotFound)
		}
	}

	for name, hash := range branches {
		tracking := plumbing.NewRemoteReferenceName(originRemoteName, strings.TrimPrefix(name.String(), "refs/heads/"))
		if err := repo.Storer.SetReference(plumbing.NewHashReference(tracking, hash)); err != nil {
			return fmt.Errorf("set %s: %w", tracking, err)
		}
		if name == local {
			continue
		}
		if err := repo.Storer.RemoveReference(name); err != nil {
			return fmt.Errorf("remove %s: %w", name, err)
		}
	}
	if err := repo.Storer.SetReference(plumbing.NewSymbolicReference(plumbing.HEAD, local)); err != nil {
		return fmt.Errorf("set HEAD: %w", err)
	}

	cfg, err := repo.Config()
	if err != nil {
		return fmt.Errorf("read git config: %w", err)
	}
	remote, ok := cfg.Remotes[originRemoteName]
	if !ok {
		return fmt.Errorf("cloned repository has no %s remote", originRemoteName)
	}
	remote.Fetch = []config.RefSpec{config.RefSpec(fmt.Sprintf(config.DefaultFetchRefSpec, originRemoteName))}
	branch := strings.TrimPrefix(local.String(), "refs/heads/")
	cfg.Branches[branch] = &config.Branch{Name: branch, Remote: originRemoteName, Merge: local}
	if err := repo.SetConfig(cfg); err != nil {
		return fmt.Errorf("write git config: %w", err)
	}
	return nil
}

// writeClonedManifest stores the manifest inferManifest infers for the fresh
// clone at path (detected format, or defaults when there are no documents
// yet), so the repository no longer depends on detection. A db.yaml already
// there is kept: WriteManifestFile refuses to replace it (os.ErrExist,
// ignored here).
//
// Requires: path is absolute (Clone resolved it); it is both the repository
// and the path the errors quote.
// Errors: those of ReadManifestFile and WriteManifestFile; "repository
// cloned to <path>, but ..." wrapping domain.ErrFormatAmbiguous when the
// documents do not share one format; the other errors of inferManifest.
// Concurrency: db.yaml appears atomically (WriteManifestFile writes a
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
	manifest, _, err := rt.inferManifest(ctx, path, path)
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
// Errors: "clone path already exists" or "clone path is a file", wrapping
// os.ErrExist; "check clone path: ..." and "create parent directory: ..."
// wrapping the error of os.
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
