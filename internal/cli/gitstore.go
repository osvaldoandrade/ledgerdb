package cli

import (
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// newGitStore builds the git store from the root options. The durability
// value (--durability / LEDGERDB_DURABILITY) is validated by the store when a
// command writes: anything but "full", "ordered" or "relaxed" fails with
// gitrepo.ErrInvalidDurability before the repository is touched.
func newGitStore(opts *RootOptions) *gitrepo.Store {
	return gitrepo.NewStoreWithOptions(gitrepo.StoreOptions{
		SignCommits: opts.SignCommits,
		SignKey:     opts.SignKey,
		HistoryMode: opts.HistoryMode,
		Durability:  domain.Durability(opts.Durability),
	})
}
