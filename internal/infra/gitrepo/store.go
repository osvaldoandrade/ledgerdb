package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Store is the git adapter of the use cases: it reads and writes the
// repositories at the paths it is given, with its options, through the
// handles of its runtime.
//
// Invariants: rt is never nil, and options never change once NewStore
// returned.
// Concurrency: safe for concurrent use. A store keeps no state of its own:
// every operation goes through the handle of its path in rt, which puts the
// operations of one process on one repository in line (see repoHandle).
// Why options per store and state per runtime: a composition root chooses
// the options (history mode, durability, signing) for each repository it
// serves, while the handles must be shared by every store of the process.
type Store struct {
	rt      *Runtime
	options StoreOptions
}

// StoreOptions are what a composition root chooses for the writes of a
// store; reads ignore them.
type StoreOptions struct {
	// SignCommits makes every write create its commit with
	// `git commit-tree -S`, signed with SignKey, or with the key git
	// configures when SignKey is empty.
	SignCommits bool
	SignKey     string
	// HistoryMode is domain.HistoryModeAppend (one file per transaction,
	// each commit on top of the last) or HistoryModeAmend (one current.txpb
	// per stream, each commit without a parent); any other value, the empty
	// one included, is append (domain.NormalizeHistoryMode).
	HistoryMode domain.HistoryMode
	// Durability is DurabilityFull (default when empty), DurabilityOrdered or
	// DurabilityRelaxed.
	// Invalid values make writes fail with ErrInvalidDurability.
	Durability domain.Durability
}

// NewStore returns a store with options that works through the handles of
// rt, so that it shares them with every other store, maintainer and
// inspector of rt (see Runtime). There is no store without a runtime: one
// made on its own would silently get a cache of its own.
//
// Concurrency: safe from any goroutine; it reads nothing of rt.
func (rt *Runtime) NewStore(options StoreOptions) *Store {
	return &Store{rt: rt, options: options}
}

// Init creates a bare repository at path, and the missing directories
// above it, with HEAD naming refs/heads/main and the git configuration
// LedgerDB relies on (applyRepoDefaults). It writes no manifest and no
// commit: main appears with the first write.
//
// Errors: ctx.Err() before anything is created; "create repo dir: ..." when
// a directory cannot be made; "repository already exists: ..." wrapping
// git.ErrRepositoryAlreadyExists, which callers match, when path already
// holds a repository; "init git repo: ...", "set HEAD: ..." and the errors
// of applyRepoDefaults otherwise, each wrapping its cause.
// Concurrency: takes no lock, since no other operation can use a repository
// that does not exist yet; two Inits of one path race in go-git, and one of
// them reports the repository as existing.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func (s *Store) Init(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := os.MkdirAll(path, 0o755); err != nil {
		return fmt.Errorf("create repo dir: %w", err)
	}

	repo, err := git.PlainInitWithOptions(path, &git.PlainInitOptions{Bare: true})
	if err != nil {
		if errors.Is(err, git.ErrRepositoryAlreadyExists) {
			return fmt.Errorf("repository already exists: %w", err)
		}
		return fmt.Errorf("init git repo: %w", err)
	}

	// go-git points a new bare repository's HEAD at refs/heads/master, which
	// LedgerDB never writes. Point it at main so `git clone`, `status` and
	// tools that resolve HEAD see the ledger.
	head := plumbing.NewSymbolicReference(plumbing.HEAD, plumbing.ReferenceName(mainRefName))
	if err := repo.Storer.SetReference(head); err != nil {
		return fmt.Errorf("set HEAD: %w", err)
	}

	return applyRepoDefaults(repo)
}

// applyRepoDefaults sets the git configuration LedgerDB relies on:
//   - gc.auto=0 and receive.autogc=false: git must never start a gc on its own
//     (after a fetch, merge or receive-pack) concurrently with writers.
//     Maintenance is explicit and runs under the exclusive repository lock.
//   - core.logAllRefUpdates=true: git records reflogs for ref moves made by
//     git itself too (bare repositories default to false), so every move of
//     main can be audited and recovered.
//
// Guarantees: the keys already set are kept; go-git rewrites the whole file.
// Errors: "read git config: ..." or "write git config: ...", wrapping
// go-git's error.
// Concurrency: the caller makes sure no other process rewrites the
// configuration at the same time: Init and Clone run it on a repository they
// have just created.
//
// Time: O(c) | Space: O(c), where c is the size of the configuration.
func applyRepoDefaults(repo *git.Repository) error {
	cfg, err := repo.Config()
	if err != nil {
		return fmt.Errorf("read git config: %w", err)
	}
	cfg.Raw.Section("gc").SetOption("auto", "0")
	cfg.Raw.Section("receive").SetOption("autogc", "false")
	cfg.Raw.Section("core").SetOption("logAllRefUpdates", "true")
	if err := repo.SetConfig(cfg); err != nil {
		return fmt.Errorf("write git config: %w", err)
	}
	return nil
}

// LoadManifest is Runtime.LoadManifest for the runtime of s. With
// WriteManifest it lets a store read and write db.yaml for the migrations.
//
// Errors and concurrency: those of Runtime.LoadManifest.
// Why it forwards: the migrate use case takes one port that reads and
// writes the manifest, and a store is what the composition root has at hand.
//
// Time: O(m) | Space: O(m), where m is the size of db.yaml; without one,
// the cost of detecting the layout (see Runtime.ResolveManifest).
func (s *Store) LoadManifest(path string) (domain.Manifest, error) {
	return s.rt.LoadManifest(path)
}

// WriteManifest writes db.yaml, rendered from manifest, at the repository
// path (outside .git in a checkout), replacing the file that is there.
//
// Guarantees: the bytes renderManifest gives, with mode 0644 for a new file.
// The file is written in place, without a temporary file and without an
// fsync: a crash during the write can leave it torn, which
// WriteManifestFile, the atomic writer, avoids.
// Errors: ctx.Err() before anything is written; "write manifest: ..."
// wrapping the error of the file system.
// Concurrency: takes no lock; a reader that opens the file during the write
// can read part of it.
//
// Time: O(m) | Space: O(m), where m is the size of the manifest.
func (s *Store) WriteManifest(ctx context.Context, path string, manifest domain.Manifest) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	manifestPath := filepath.Join(path, domain.ManifestFileName)
	payload := renderManifest(manifest)
	if err := os.WriteFile(manifestPath, []byte(payload), 0o644); err != nil {
		return fmt.Errorf("write manifest: %w", err)
	}

	return nil
}
