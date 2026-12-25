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

// Clone makes a bare copy of a LedgerDB repository and writes the db.yaml it
// needs (db.yaml is not versioned, so a clone never receives it).
//
// When go-git fails in a way the git binary may not (systemGitMayRecover:
// it could not authenticate, for one), the clone is retried once with git,
// as fetches and pushes are, and gives the same repository.
//
// When the format of the cloned documents is ambiguous the clone is kept, no
// db.yaml is written and the returned error (wrapping ErrFormatAmbiguous)
// explains how to choose one with `ledgerdb repair manifest`.
func (s *Store) Clone(ctx context.Context, url, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := ensureClonePath(path); err != nil {
		return err
	}

	auth, err := authForURL(url)
	if err != nil {
		return err
	}

	if err := cloneMain(ctx, url, path, auth); err != nil {
		if !systemGitMayRecover(err) {
			return fmt.Errorf("clone git repo: %w", err)
		}
		if fallbackErr := cloneWithSystemGit(ctx, url, path); fallbackErr != nil {
			return fmt.Errorf("clone git repo: %w (git clone fallback: %v)", err, fallbackErr)
		}
	}

	// A long-lived process (SDK, serve) may hold a handle cached for this path
	// from a repository that was deleted before this clone.
	invalidateRepo(path)

	// Same git configuration as `ledgerdb init` (no automatic gc racing
	// writers, reflogs for every ref move).
	repo, err := git.PlainOpen(path)
	if err != nil {
		return fmt.Errorf("open cloned repo: %w", err)
	}
	if err := applyRepoDefaults(repo); err != nil {
		return err
	}

	return writeClonedManifest(ctx, path)
}

// cloneMain clones with refs/heads/main as the branch to set up locally.
// LedgerDB reads and writes only main, while the remote HEAD may name another
// branch, or nothing at all: a repository created by `ledgerdb init` keeps
// go-git's HEAD -> refs/heads/master, which never exists, and cloning that
// HEAD fails with "reference not found". Remotes without main fall back to
// their HEAD as before.
func cloneMain(ctx context.Context, url, path string, auth transport.AuthMethod) error {
	if testHookGoGitClone != nil {
		return testHookGoGitClone(url, path)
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

// testHookGoGitClone, when set, runs in place of go-git's clone in cloneMain:
// tests make the in-process clone fail with it.
var testHookGoGitClone func(url, path string) error

// cloneWithSystemGit clones url into path with the git binary, under the
// rules of the fetch and push fallbacks (runSystemGit: no prompts, stdin
// closed, output captured into the error), then gives the clone the layout of
// a go-git clone. When it fails, nothing is left at path.
//
// path did not exist when Clone started (ensureClonePath), so whatever is
// there now was left by the failed go-git attempt; it is removed first, as git
// refuses to clone into a directory that is not empty.
func cloneWithSystemGit(ctx context.Context, url, path string) error {
	if err := retrySharing(func() error { return os.RemoveAll(path) }); err != nil {
		return fmt.Errorf("remove failed clone: %w", err)
	}
	// --template= copies no hooks or other template files (go-git writes
	// none), and --origin names the remote origin whatever
	// clone.defaultRemoteName says.
	_, err := runSystemGit(ctx, "", "clone", "--bare", "--quiet", "--template=", "--origin", originRemoteName, "--", url, path)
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

// writeClonedManifest stores the manifest LoadManifest infers for the fresh
// clone (detected format, or defaults when there are no documents yet), so
// the repository no longer depends on detection.
func writeClonedManifest(ctx context.Context, path string) error {
	file, err := ReadManifestFile(path)
	if err != nil {
		return err
	}
	if file.Exists {
		return nil
	}
	manifest, _, err := inferManifest(ctx, path)
	if err != nil {
		if errors.Is(err, domain.ErrFormatAmbiguous) {
			return fmt.Errorf("repository cloned to %s, but %w", path, err)
		}
		return err
	}
	if err := WriteManifestFile(path, manifest, false); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return nil
}

func ensureClonePath(path string) error {
	info, err := os.Stat(path)
	if err == nil {
		if info.IsDir() {
			return fmt.Errorf("clone path already exists: %w", os.ErrExist)
		}
		return fmt.Errorf("clone path is a file: %w", os.ErrExist)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check clone path: %w", err)
	}

	parent := filepath.Dir(path)
	if parent != "" && parent != "." {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return fmt.Errorf("create parent directory: %w", err)
		}
	}

	return nil
}
