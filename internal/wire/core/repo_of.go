package core

import "github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"

// RepoOf returns the Repo of store, a store of the runtime of p bound to
// the repository at repoPath: the value Repo makes, for an owner that keeps
// the store itself and makes the Repo where it builds a use case. The SDK's
// client is one: it holds the path and the process for other ends, and a
// Repo held beside them would hold both a second time.
//
// Requires: store came from p.Git.NewStore(repoPath, ...); repoPath is the
// path the driver resolved (see Repo).
func (p *Process) RepoOf(store *gitrepo.Store, repoPath string) Repo {
	return Repo{Store: store, repoPath: repoPath, p: p}
}
