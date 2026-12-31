package wire

import (
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
)

// RemoteService implements cli.Remote: the exchanges of the repository of
// cfg with its origin, built as the SDK builds them (core.Repo.RemoteService)
// on a store with the settings of cfg, so replayed commits are signed and
// flushed like the writes of the invocation, in the history mode of cfg,
// the one its document writes follow.
func (p *Process) RemoteService(cfg cli.Config) *remoteapp.Service {
	return p.repo(cfg).RemoteService(cfg.HistoryMode)
}
