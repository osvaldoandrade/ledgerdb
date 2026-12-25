package repo

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// InitService creates a LedgerDB repository: the git repository, its
// db.yaml and, optionally, its origin remote.
//
// Concurrency: the fields are set by NewInitService and never change, so
// Init may run from any goroutine when the store allows it.
type InitService struct {
	store Store
	clock Clock
}

// InitOptions configures InitService.Init; empty values take the defaults.
type InitOptions struct {
	// Name is the repository name in db.yaml; blank means the directory
	// name.
	Name string
	// StreamLayout and HistoryMode replace the defaults when set. They are
	// written as given, without validation: the CLI parses its flags first.
	StreamLayout domain.StreamLayout
	HistoryMode  domain.HistoryMode
	// RemoteURL, when not blank, is added as the remote "origin", as given
	// (the adapter trims it).
	RemoteURL string
}

// NewInitService builds an InitService; clock dates the manifest.
func NewInitService(store Store, clock Clock) *InitService {
	return &InitService{store: store, clock: clock}
}

// Init creates the repository at path, writes its manifest and adds its
// remote, in that order, and stops at the first failure.
//
// Requires: path is not blank.
// Guarantees: the manifest has version domain.ManifestVersion, the trimmed
// opts.Name or else the directory name, the clock's time in UTC as its
// creation time, and the default layout and history mode unless opts sets
// them.
// Errors: paths.ErrRepoPathRequired before any call; otherwise the store's
// error as it is (the adapter's "already exists" keeps its identity for the
// CLI), and nothing is done after it: no manifest in a repository that could
// not be created, no remote without a manifest.
// Concurrency: see InitService.
//
// Time: O(p), plus the store's writes | Space: O(p), where p is the length
// of path.
func (s *InitService) Init(ctx context.Context, path string, opts InitOptions) error {
	absPath, err := paths.NormalizeRepoPath(path)
	if err != nil {
		return err
	}
	name := strings.TrimSpace(opts.Name)
	if name == "" {
		name = filepath.Base(absPath)
	}
	if err := s.store.Init(ctx, absPath); err != nil {
		return err
	}

	// NewManifest sets every default, so the options only override.
	manifest := domain.NewManifest(name, s.clock.Now())
	if opts.StreamLayout != "" {
		manifest.StreamLayout = opts.StreamLayout
	}
	if opts.HistoryMode != "" {
		manifest.HistoryMode = opts.HistoryMode
	}
	if err := s.store.WriteManifest(ctx, absPath, manifest); err != nil {
		return err
	}
	if strings.TrimSpace(opts.RemoteURL) == "" {
		return nil
	}
	return s.store.SetRemote(ctx, absPath, "origin", opts.RemoteURL)
}
