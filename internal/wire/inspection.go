package wire

import (
	inspectapp "github.com/osvaldoandrade/ledgerdb/internal/app/inspect"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	statsapp "github.com/osvaldoandrade/ledgerdb/internal/app/stats"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
)

// InspectService implements cli.Inspection: `inspect blob` of the
// repository of cfg, on a store of cfg, which decodes a transaction blob and
// hashes its bytes with the codecs of the process.
//
// Time: O(1) | Space: O(1).
func (p *Process) InspectService(cfg cli.Config) *inspectapp.Service {
	return inspectapp.NewService(cfg.RepoPath, p.repo(cfg).Store, p.Codecs)
}

// VerifyService implements cli.Inspection: `integrity verify` of the
// repository of cfg, on a store of cfg, which scans the streams and keeps
// the verified refs; the codecs of the process decode, link and replay.
//
// Time: O(1) | Space: O(1).
func (p *Process) VerifyService(cfg cli.Config) *integrityapp.VerifyService {
	return integrityapp.NewVerifyService(cfg.RepoPath, p.repo(cfg).Store, p.Codecs)
}

// StatsService implements cli.Inspection: `ledgerdb stats` of the
// repository of cfg, on a store of cfg, which decodes the transactions it
// counts.
//
// Time: O(1) | Space: O(1).
func (p *Process) StatsService(cfg cli.Config) *statsapp.Service {
	return statsapp.NewService(cfg.RepoPath, p.repo(cfg).Store, p.Codecs)
}

// DiffService implements cli.Inspection: `ledgerdb diff` of the repository
// of cfg, on a store of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) DiffService(cfg cli.Config) *statsapp.DiffService {
	return statsapp.NewDiffService(cfg.RepoPath, p.repo(cfg).Store)
}
