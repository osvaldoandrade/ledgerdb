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

	"github.com/go-git/go-git/v5"
)

// Bundle creates a single-file git bundle at bundlePath capturing every ref of
// the repository at repoPath. go-git/v5 does not expose `git bundle create`,
// so we shell out to the system git binary.
func (s *Store) Bundle(ctx context.Context, repoPath, bundlePath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// git resolves a relative bundle path against -C, not our working
	// directory; make it absolute so the bundle lands where the caller asked.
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
	return runGitInRepo(ctx, repoPath, "git bundle", "bundle", "create", absBundle, "--all")
}

// RestoreBundle initialises a bare repository at repoPath and fetches every
// ref from the bundle at bundlePath into it.
//
// The repository is created through Store.Init so a restored repository gets
// the same configuration as one created by `ledgerdb init`. Whatever happens,
// the handle the runtime caches for repoPath is dropped at the end: the
// directory now holds different data than any handle opened before.
func (s *Store) RestoreBundle(ctx context.Context, bundlePath, repoPath string) error {
	defer s.rt.invalidateRepo(repoPath)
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
	if err := s.Init(ctx, repoPath); err != nil && !errors.Is(err, git.ErrRepositoryAlreadyExists) {
		return fmt.Errorf("init restore repo: %w", err)
	}

	if err := runGitInRepo(ctx, repoPath, "verify bundle", "bundle", "verify", absBundle); err != nil {
		return err
	}
	if err := runGitInRepo(ctx, repoPath, "fetch from bundle", "fetch", absBundle, "refs/*:refs/*"); err != nil {
		return err
	}
	// LedgerDB always reads refs/heads/main explicitly; HEAD only matters to
	// plain git tools, so a failure here is not worth failing the restore.
	_ = runGitInRepo(ctx, repoPath, "set HEAD", "symbolic-ref", "HEAD", "refs/heads/main")
	return nil
}

// ForgetRepo drops the handle the store's runtime caches for repoPath, for
// every store of that runtime. Callers use it after deleting a repository
// directory, so a long-lived process never reuses a handle for data that no
// longer exists.
func (s *Store) ForgetRepo(repoPath string) {
	s.rt.invalidateRepo(repoPath)
}

func runGitInRepo(ctx context.Context, repoPath, label string, args ...string) error {
	full := append([]string{"-C", repoPath}, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	// Local plumbing only: never prompt, never inherit the terminal.
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("%s: %w: %s", label, err, msg)
		}
		return fmt.Errorf("%s: %w", label, err)
	}
	return nil
}
