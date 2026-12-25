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
type Store struct {
	rt      *Runtime
	options StoreOptions
}

type StoreOptions struct {
	SignCommits bool
	SignKey     string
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
func (rt *Runtime) NewStore(options StoreOptions) *Store {
	return &Store{rt: rt, options: options}
}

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
func (s *Store) LoadManifest(path string) (domain.Manifest, error) {
	return s.rt.LoadManifest(path)
}

func (s *Store) WriteManifest(ctx context.Context, path string, manifest domain.Manifest) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	manifestPath := filepath.Join(path, "db.yaml")
	payload := renderManifest(manifest)
	if err := os.WriteFile(manifestPath, []byte(payload), 0o644); err != nil {
		return fmt.Errorf("write manifest: %w", err)
	}

	return nil
}
