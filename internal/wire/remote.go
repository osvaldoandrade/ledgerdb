package wire

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The remote operations have no use case: each runs a store of cfg bound to
// the repository of cfg, whose signing and durability the commits a sync
// replays follow, as the SDK's Client does; the commits a sync resolution
// writes follow the history mode of cfg.

// Fetch implements cli.Remote: origin's main fetched, and local main
// fast-forwarded to it when that discards nothing.
//
// Errors and concurrency: those of gitrepo.Store.Fetch.
//
// Time: O(t + d) | Space: O(t + d), where t is the size of what the fetch
// transfers and d the commits the fast-forward check walks.
func (p *Process) Fetch(ctx context.Context, cfg cli.Config) error {
	return p.repo(cfg).Store.Fetch(ctx)
}

// Sync implements cli.Remote: origin's main integrated and the local
// commits pushed, without discarding any, in the history mode of cfg (the
// one the document writes of cfg follow), whatever opts says.
//
// Errors and concurrency: those of gitrepo.Store.Sync.
//
// Time: O(a·(t + d + r·s·log s)) | Space: O(t + d + r·s), as in
// gitrepo.Store.Sync: a passes, t the bytes one fetch and one push
// transfer, d the commits walked, r the local commits replayed and s the
// entries of the directories one of them changes.
func (p *Process) Sync(ctx context.Context, cfg cli.Config, opts domain.SyncOptions) (domain.SyncResult, error) {
	opts.HistoryMode = cfg.HistoryMode
	return p.repo(cfg).Store.Sync(ctx, opts)
}

// Push implements cli.Remote: local main pushed to origin as a
// fast-forward.
//
// Errors and concurrency: those of gitrepo.Store.Push.
//
// Time: O(t) | Space: O(t), where t is the size of the objects origin lacks.
func (p *Process) Push(ctx context.Context, cfg cli.Config) error {
	return p.repo(cfg).Store.Push(ctx)
}
