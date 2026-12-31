package gitrepo

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// The tests of this package drive whole syncs and pushes end to end: the
// use case (internal/app/remote) over a store, with the codecs the
// composition roots give it (core.Repo.RemoteService). Sync and Push, below,
// are that wiring under the names the store had for them when it held the
// use case itself, so the tests written then read, and assert, as they did.

// syncTestCodecs are the codecs of the syncs the tests run: the ones of
// production, with one id generator for the whole test binary, which is
// safe for concurrent use. Read-only.
var syncTestCodecs = chain.Codecs{
	Encoder: txv3.Encoder{},
	Decoder: txv3.Decoder{},
	Clock:   platform.RealClock{},
	IDs:     ident.NewULIDGenerator(),
}

// syncTestPorts returns the ports of a sync of repo: syncTestCodecs and the
// timer of the process.
func syncTestPorts(repo remoteapp.Repository) remoteapp.Ports {
	return remoteapp.Ports{Repo: repo, Encoder: syncTestCodecs.Encoder, Decoder: syncTestCodecs.Decoder, Clock: syncTestCodecs.Clock, IDs: syncTestCodecs.IDs, Sleeper: chain.Timer{}}
}

// Sync runs remoteapp.Service.Sync on the repository of s, with resolutions
// in the history mode opts names, which is how a test says the mode of its
// repository. The runtime's beforePush hook runs between the integration of
// a pass and its push (passHooks).
//
// Errors and concurrency: those of remoteapp.Service.Sync.
func (s *Store) Sync(ctx context.Context, opts domain.SyncOptions) (domain.SyncResult, error) {
	return remoteapp.NewService(syncTestPorts(&passHooks{Store: s}), opts.HistoryMode).Sync(ctx, opts)
}

// Push runs remoteapp.Service.Push on the repository of s.
//
// Errors and concurrency: those of remoteapp.Service.Push.
func (s *Store) Push(ctx context.Context) error {
	return remoteapp.NewService(syncTestPorts(s), domain.HistoryModeAppend).Push(ctx)
}

// passHooks is a store as one sync of the tests sees it: the store itself,
// with the runtime's beforePush hook run before the push of a pass, where
// the tests that move origin between an integration and its push set it.
// The hook gets the number of the pass, counted by the fetches of the sync;
// the push a sync tries before its first fetch (SyncOptions.PushFirst) runs
// no hook, as it never did.
//
// Concurrency: owned by one call of Sync.
type passHooks struct {
	*Store
	pass int // the passes begun
}

// FetchMain counts the pass that begins and fetches as the store does.
func (p *passHooks) FetchMain(ctx context.Context) (remoteapp.Fetched, error) {
	p.pass++
	return p.Store.FetchMain(ctx)
}

// PushMain runs the beforePush hook of the runtime, inside a pass, and
// pushes as the store does.
func (p *passHooks) PushMain(ctx context.Context, commit, expected string) (remoteapp.Pushed, error) {
	if hook := p.rt.hooks.beforePush; hook != nil && p.pass > 0 {
		hook(p.pass)
	}
	return p.Store.PushMain(ctx, commit, expected)
}
