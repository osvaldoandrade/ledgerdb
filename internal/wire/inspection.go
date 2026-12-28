package wire

import (
	inspectapp "github.com/osvaldoandrade/ledgerdb/internal/app/inspect"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	statsapp "github.com/osvaldoandrade/ledgerdb/internal/app/stats"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// InspectService implements cli.Inspection: `inspect blob` of the
// repository of cfg, on a store of cfg, which decodes a transaction blob and
// hashes its bytes.
//
// Time: O(1) | Space: O(1).
func (p *Process) InspectService(cfg cli.Config) *inspectapp.Service {
	return inspectapp.NewService(cfg.RepoPath, p.repo(cfg).Store, txv3.Decoder{}, hash.SHA256{})
}

// VerifyService implements cli.Inspection: `integrity verify` of the
// repository of cfg, on a store of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) VerifyService(cfg cli.Config) *integrityapp.VerifyService {
	return verifyService(cfg.RepoPath, p.repo(cfg).Store)
}

// StatsService implements cli.Inspection: `ledgerdb stats` of the
// repository of cfg, on a store of cfg, which decodes the transactions it
// counts.
//
// Time: O(1) | Space: O(1).
func (p *Process) StatsService(cfg cli.Config) *statsapp.Service {
	return statsapp.NewService(cfg.RepoPath, p.repo(cfg).Store, txv3.Decoder{})
}

// DiffService implements cli.Inspection: `ledgerdb diff` of the repository
// of cfg, on a store of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) DiffService(cfg cli.Config) *statsapp.DiffService {
	return statsapp.NewDiffService(cfg.RepoPath, p.repo(cfg).Store)
}

// verifyService returns the integrity verify of the repository at repoPath,
// through store, which is bound to the same repository: it lists and reads
// the streams through it and replays their patches. Both `integrity verify`
// and the check that ends a restore build it.
//
// Time: O(1) | Space: O(1).
func verifyService(repoPath string, store *gitrepo.Store) *integrityapp.VerifyService {
	return integrityapp.NewVerifyService(repoPath, store, store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{})
}
