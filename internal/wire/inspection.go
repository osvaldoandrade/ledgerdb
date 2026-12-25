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

// InspectService implements cli.Inspection: `inspect blob` on the store of
// cfg, which decodes a transaction blob and hashes its bytes.
//
// Time: O(1) | Space: O(1).
func (p *Process) InspectService(cfg cli.Config) *inspectapp.Service {
	return inspectapp.NewService(p.repo(cfg).Store, txv3.Decoder{}, hash.SHA256{})
}

// VerifyService implements cli.Inspection: `integrity verify` on the store
// of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) VerifyService(cfg cli.Config) *integrityapp.VerifyService {
	return verifyService(p.repo(cfg).Store)
}

// StatsService implements cli.Inspection: `ledgerdb stats` on the store of
// cfg, which decodes the transactions it counts.
//
// Time: O(1) | Space: O(1).
func (p *Process) StatsService(cfg cli.Config) *statsapp.Service {
	return statsapp.NewService(p.repo(cfg).Store, txv3.Decoder{})
}

// DiffService implements cli.Inspection: `ledgerdb diff` on the store of
// cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) DiffService(cfg cli.Config) *statsapp.DiffService {
	return statsapp.NewDiffService(p.repo(cfg).Store)
}

// verifyService returns the integrity verify of the repositories of store:
// it lists and reads the streams through it and replays their patches. Both
// `integrity verify` and the check that ends a restore build it.
//
// Time: O(1) | Space: O(1).
func verifyService(store *gitrepo.Store) *integrityapp.VerifyService {
	return integrityapp.NewVerifyService(store, store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{})
}
