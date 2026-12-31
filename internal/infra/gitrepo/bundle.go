package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/go-git/go-git/v5"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec"
)

// Bundle creates a single-file git bundle at bundlePath capturing every ref of
// the repository of s. go-git/v5 does not expose `git bundle create`, so we
// shell out to the system git binary.
//
// Requires: the path of s is a repository. Nothing here checks it: git
// does, and fails ("git bundle: ...: not a git repository") on a directory
// that is not one, also when another repository encloses it, and whatever
// GIT_DIR the environment exports (gitexec.Program.RunIn).
// Guarantees: the parent directory of bundlePath is created (0755) when
// missing; a relative bundlePath is resolved against the working directory
// of this process, not the repository.
// Errors: ctx.Err() itself; exec.ErrNotFound, wrapped, when the git binary
// is not available; gitexec.Program.RunIn's. Other errors name the failed
// step. A repository without a ref (one `init` created and nothing was
// written to) is refused by git, which makes no empty bundle, and the error
// is git's as RunIn words it, "git bundle: exit status 128: " and git's own
// sentence: a backup of such a repository fails with it, and leaves nothing.
// Concurrency: no lock and no handle: git reads the repository as another
// process would, and refs move atomically, so a write that lands meanwhile
// is in the bundle whole or not at all.
//
// Time: O(R) | Space: O(1), plus git's, where R is the size of the objects
// the refs reach, which git writes into the bundle.
func (s *Store) Bundle(ctx context.Context, bundlePath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// git resolves a relative bundle path against -C, not our working
	// directory; make it absolute so the bundle lands where the caller asked.
	// It is a file the caller names, not a repository path, which the store
	// takes as bound.
	absBundle, err := filepath.Abs(bundlePath)
	if err != nil {
		return fmt.Errorf("resolve bundle path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absBundle), 0o755); err != nil {
		return fmt.Errorf("create bundle dir: %w", err)
	}
	if err := s.rt.git.Look(); err != nil {
		return fmt.Errorf("git binary not available for bundle: %w", err)
	}
	_, err = s.rt.git.RunIn(ctx, s.repoPath, gitexec.Call{Label: "git bundle"}, "bundle", "create", absBundle, "--all")
	return err
}

// RestoreBundle initialises a bare repository at repoPath and fetches every
// ref from the bundle at bundlePath into it.
//
// The repository is created by initRepo, as Store.Init creates one, so a
// restored repository gets the same configuration as one created by
// `ledgerdb init`. Whatever happens, the handle rt caches for repoPath is
// dropped at the end: the directory now holds different data than any
// handle opened before.
//
// Requires: nothing else uses repoPath meanwhile: the restore use case
// passes the scratch path, next to its target, where it builds the
// repository before it publishes it by rename, and it is that path whose
// handle is dropped here; the handle of the target is the use case's to
// drop (ForgetRepo), once the repository is there.
// Guarantees: every ref of the bundle, under its own name; HEAD points at
// refs/heads/main when git could set it, a failure there being ignored, since
// LedgerDB reads main by name and HEAD only matters to plain git tools. git
// works on repoPath alone, whatever GIT_DIR the environment exports
// (gitexec.Program.RunIn).
// Errors: ctx.Err() itself; exec.ErrNotFound, wrapped, when the git binary
// is not available; any error of initRepo but an existing repository,
// wrapped; gitexec.Program.RunIn's for the verification, which a damaged
// bundle fails, and for the fetch, each wrapping ctx.Err() when ctx ended
// while git ran. Other errors name the failed step.
// Concurrency: no lock: the directory belongs to the restore until it
// returns.
// Why on the runtime: the repository is the target of the operation, which
// the restore decides, not one a store is bound to.
//
// Time: O(R) | Space: O(1), plus git's, where R is the size of the bundle,
// which git verifies and then unpacks.
func (rt *Runtime) RestoreBundle(ctx context.Context, bundlePath, repoPath string) error {
	defer rt.invalidateRepo(repoPath)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rt.git.Look(); err != nil {
		return fmt.Errorf("git binary not available for restore: %w", err)
	}
	absBundle, err := filepath.Abs(bundlePath)
	if err != nil {
		return fmt.Errorf("resolve bundle path: %w", err)
	}
	if err := initRepo(ctx, repoPath); err != nil && !errors.Is(err, git.ErrRepositoryAlreadyExists) {
		return fmt.Errorf("init restore repo: %w", err)
	}

	if _, err := rt.git.RunIn(ctx, repoPath, gitexec.Call{Label: "verify bundle"}, "bundle", "verify", absBundle); err != nil {
		return err
	}
	if _, err := rt.git.RunIn(ctx, repoPath, gitexec.Call{Label: "fetch from bundle"}, "fetch", absBundle, "refs/*:refs/*"); err != nil {
		return err
	}
	_, _ = rt.git.RunIn(ctx, repoPath, gitexec.Call{Label: "set HEAD"}, "symbolic-ref", "HEAD", "refs/heads/main")
	return nil
}
