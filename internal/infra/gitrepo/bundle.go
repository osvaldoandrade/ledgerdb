package gitrepo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/go-git/go-git/v5"
)

// Bundle creates a single-file git bundle at bundlePath capturing every ref of
// the repository of s. go-git/v5 does not expose `git bundle create`, so we
// shell out to the system git binary.
//
// Requires: the path of s is a repository. Nothing here checks it: git runs
// with -C <path> and, from a directory that is not a repository, bundles the
// one that encloses it, if any.
// Guarantees: the parent directory of bundlePath is created (0755) when
// missing; a relative bundlePath is resolved against the working directory
// of this process, not the repository.
// Errors: ctx.Err() itself; "resolve bundle path: <cause>"; "create bundle
// dir: <cause>"; "git binary not available for bundle: <cause>", wrapping
// exec.ErrNotFound; runGitInRepo's "git bundle: <cause>: <stderr>".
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
	if _, err := exec.LookPath("git"); err != nil {
		return fmt.Errorf("git binary not available for bundle: %w", err)
	}
	return runGitInRepo(ctx, s.repoPath, "git bundle", "bundle", "create", absBundle, "--all")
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
// Requires: nothing else uses repoPath meanwhile (the restore service checks
// that it is absent or an empty directory); repoPath is spelled as the
// stores that will open the restored repository spell it (the restore use
// case passes the absolute target), or the handle dropped is another one.
// Guarantees: every ref of the bundle, under its own name; HEAD points at
// refs/heads/main when git could set it, a failure there being ignored, since
// LedgerDB reads main by name and HEAD only matters to plain git tools.
// Errors: ctx.Err() itself; "git binary not available for restore: <cause>",
// wrapping exec.ErrNotFound; "resolve bundle path: <cause>"; "init restore
// repo: <cause>", for any error of initRepo but an existing repository;
// "verify bundle: <cause>: <stderr>" for a damaged bundle; "fetch from
// bundle: <cause>: <stderr>".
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
	if _, err := exec.LookPath("git"); err != nil {
		return fmt.Errorf("git binary not available for restore: %w", err)
	}
	absBundle, err := filepath.Abs(bundlePath)
	if err != nil {
		return fmt.Errorf("resolve bundle path: %w", err)
	}
	if err := initRepo(ctx, repoPath); err != nil && !errors.Is(err, git.ErrRepositoryAlreadyExists) {
		return fmt.Errorf("init restore repo: %w", err)
	}

	if err := runGitInRepo(ctx, repoPath, "verify bundle", "bundle", "verify", absBundle); err != nil {
		return err
	}
	if err := runGitInRepo(ctx, repoPath, "fetch from bundle", "fetch", absBundle, "refs/*:refs/*"); err != nil {
		return err
	}
	_ = runGitInRepo(ctx, repoPath, "set HEAD", "symbolic-ref", "HEAD", "refs/heads/main")
	return nil
}

// ForgetRepo drops the handle rt caches for repoPath, for every store,
// maintainer and inspector of rt. Callers use it after deleting a repository
// directory, so a long-lived process never reuses a handle for data that no
// longer exists.
//
// Requires: repoPath is spelled as the stores of the repository spell it
// (the path the driver resolved): the cache keys on the path as given, so
// another spelling drops nothing (see repoCacheKey).
// Concurrency: waits for the operation that holds the handle, if any, to
// release it (see Runtime.invalidateRepo).
// Why on the runtime: the repository is the one the caller deleted, not one
// a store is bound to.
//
// Time: O(f) | Space: O(1), where f is the number of files the handle keeps
// open, which are closed.
func (rt *Runtime) ForgetRepo(repoPath string) {
	rt.invalidateRepo(repoPath)
}

// runGitInRepo runs git -C repoPath with args, the local plumbing of
// backups, restores and gc: git never prompts (GIT_TERMINAL_PROMPT=0), its
// stdout goes nowhere and its stderr is kept for the error, so nothing
// reaches this process's streams (serve speaks its protocol on stdout).
//
// Errors: gitFailure's "<label>: <cause>: <stderr>", or "<label>: <cause>"
// when git wrote nothing on stderr or did not start.
// Concurrency: no shared state; git has exited when it returns.
//
// Time: O(g) | Space: O(e), where g is the work of the git command and e the
// size of what it writes on stderr.
func runGitInRepo(ctx context.Context, repoPath, label string, args ...string) error {
	full := append([]string{"-C", repoPath}, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return gitFailure(label, err, stderr.String())
	}
	return nil
}
