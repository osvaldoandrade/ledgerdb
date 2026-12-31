package repo

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// InitService creates a LedgerDB repository: the git repository, its
// db.yaml and, optionally, its origin remote.
//
// Invariants: repoPath is the repository the service is bound to, which the
// driver resolved; the store is bound to the same path.
// Concurrency: the fields are set by NewInitService and never change, so
// Init may run from any goroutine when the store allows it.
type InitService struct {
	repoPath string
	store    Store
	clock    chain.Clock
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

// NewInitService builds an InitService bound to the repository at
// repoPath, over ports whose store must be bound to the same path.
func NewInitService(repoPath string, ports InitPorts) *InitService {
	return &InitService{repoPath: repoPath, store: ports.Store, clock: ports.Clock}
}

// Init creates the repository the service is bound to, writes its manifest
// and adds its remote, in that order, and stops at the first failure.
//
// Guarantees: the manifest has version domain.ManifestVersion, the trimmed
// opts.Name or else the name of the bound directory, the clock's time in
// UTC as its creation time, and the default layout and history mode unless
// opts sets them.
// Errors: domain.ErrRepoPathRequired for a blank bound path, before any
// call; otherwise the store's error as it is (the adapter's "already
// exists" keeps its identity for the CLI), and nothing is done after it: no
// manifest in a repository that could not be created, no remote without a
// manifest.
// Concurrency: see InitService.
//
// Time: O(p), plus the store's writes | Space: O(1), where p is the length
// of the bound path.
func (s *InitService) Init(ctx context.Context, opts InitOptions) error {
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return err
	}
	name := strings.TrimSpace(opts.Name)
	if name == "" {
		name = filepath.Base(s.repoPath)
	}
	if err := s.store.Init(ctx); err != nil {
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
	if err := s.store.WriteManifest(ctx, manifest); err != nil {
		return err
	}
	if strings.TrimSpace(opts.RemoteURL) == "" {
		return nil
	}
	return s.store.SetRemote(ctx, "origin", opts.RemoteURL)
}
