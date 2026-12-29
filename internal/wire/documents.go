package wire

import (
	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	migrateapp "github.com/osvaldoandrade/ledgerdb/internal/app/migrate"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/filesystem"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
)

// The document use cases are built as the SDK builds them (core.Repo),
// bound to the repository of cfg, on a store with the settings of cfg and
// with its stream layout and history mode; put, patch and revert validate
// the documents of the collections that enforce their schema. Repo's methods
// take a pointer, hence the local variable.

// PutService implements cli.Documents: `doc put` in the repository of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) PutService(cfg cli.Config) *docapp.PutService {
	repo := p.repo(cfg)
	return repo.PutService(cfg.StreamLayout, cfg.HistoryMode)
}

// GetService implements cli.Documents: `doc get` in the repository of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) GetService(cfg cli.Config) *docapp.GetService {
	repo := p.repo(cfg)
	return repo.GetService(cfg.StreamLayout)
}

// PatchService implements cli.Documents: `doc patch` in the repository of
// cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) PatchService(cfg cli.Config) *docapp.PatchService {
	repo := p.repo(cfg)
	return repo.PatchService(cfg.StreamLayout, cfg.HistoryMode)
}

// DeleteService implements cli.Documents: `doc delete` in the repository of
// cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) DeleteService(cfg cli.Config) *docapp.DeleteService {
	repo := p.repo(cfg)
	return repo.DeleteService(cfg.StreamLayout, cfg.HistoryMode)
}

// RevertService implements cli.Documents: `doc revert` in the repository of
// cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) RevertService(cfg cli.Config) *docapp.RevertService {
	repo := p.repo(cfg)
	return repo.RevertService(cfg.StreamLayout, cfg.HistoryMode)
}

// LogService implements cli.Documents: `doc log` in the repository of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) LogService(cfg cli.Config) *docapp.LogService {
	repo := p.repo(cfg)
	return repo.LogService(cfg.StreamLayout)
}

// CollectionService implements cli.Collections: `collection apply` of the
// repository of cfg, on a store of cfg (see collectionService).
//
// Time: O(1) | Space: O(1).
func (p *Process) CollectionService(cfg cli.Config) *collectionapp.Service {
	return collectionService(cfg.RepoPath, p.repo(cfg).Store)
}

// PolicyService implements cli.Collections: the schema enforcement switch of
// `collection apply --enforce-schema` of the repository of cfg, on a store of
// cfg, which keeps the policies of its collections.
//
// Time: O(1) | Space: O(1).
func (p *Process) PolicyService(cfg cli.Config) *collectionapp.PolicyService {
	return collectionapp.NewPolicyService(cfg.RepoPath, p.repo(cfg).Store)
}

// MigrateService implements cli.Collections: the migrations of the
// repository of cfg, read from its migrations directory and applied as
// collection applies on a store of cfg, which also keeps the applied ones in
// db.yaml.
//
// Time: O(1) | Space: O(1).
func (p *Process) MigrateService(cfg cli.Config) *migrateapp.Service {
	store := p.repo(cfg).Store
	return migrateapp.NewService(cfg.RepoPath, migrateapp.Ports{
		Applier:  collectionService(cfg.RepoPath, store),
		Manifest: store,
		Files:    filesystem.MigrationFiles{RepoPath: cfg.RepoPath},
	})
}

// collectionService returns the collection use case of the repository at
// repoPath, on store, bound to the same repository: it checks that a schema
// compiles before storing it. Both collection apply and every migration
// build it.
//
// Time: O(1) | Space: O(1).
func collectionService(repoPath string, store *gitrepo.Store) *collectionapp.Service {
	return collectionapp.NewService(repoPath, store, collectionapp.Options{Validator: schema.JSONSchemaValidator{}})
}
