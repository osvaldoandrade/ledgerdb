package wire

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Fetch implements cli.Remote with the store of cfg (see gitrepo.Store.Fetch).
func (p *Process) Fetch(ctx context.Context, cfg cli.Config, repoPath string) error {
	return p.repo(cfg).Store.Fetch(ctx, repoPath)
}

// Sync implements cli.Remote with the store of cfg, whose signing and
// durability the replayed commits follow (see gitrepo.Store.Sync).
func (p *Process) Sync(ctx context.Context, cfg cli.Config, repoPath string, opts domain.SyncOptions) (domain.SyncResult, error) {
	return p.repo(cfg).Store.Sync(ctx, repoPath, opts)
}

// Push implements cli.Remote with the store of cfg (see gitrepo.Store.Push).
func (p *Process) Push(ctx context.Context, cfg cli.Config, repoPath string) error {
	return p.repo(cfg).Store.Push(ctx, repoPath)
}
