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
)

// Clone makes a bare copy of a LedgerDB repository and writes the db.yaml it
// needs (db.yaml is not versioned, so a clone never receives it).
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
		return fmt.Errorf("clone git repo: %w", err)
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
		if errors.Is(err, ErrFormatAmbiguous) {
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
