package wire

import (
	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	migrateapp "github.com/osvaldoandrade/ledgerdb/internal/app/migrate"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/filesystem"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
)

// The document use cases are built as the SDK builds them (core.Repo),
// bound to the repository of cfg, on a store with the settings of cfg and
// with its stream layout and history mode; put, patch and revert validate
// the documents of the collections that enforce their schema. Each comes
// back as the interface its command declares (cli.DocPutter and the others).

// PutService implements cli.Documents: `doc put` in the repository of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) PutService(cfg cli.Config) cli.DocPutter {
	return p.repo(cfg).PutService(cfg.StreamLayout, cfg.HistoryMode)
}

// GetService implements cli.Documents: `doc get` in the repository of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) GetService(cfg cli.Config) cli.DocGetter {
	return p.repo(cfg).GetService(cfg.StreamLayout)
}

// PatchService implements cli.Documents: `doc patch` in the repository of
// cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) PatchService(cfg cli.Config) cli.DocPatcher {
	return p.repo(cfg).PatchService(cfg.StreamLayout, cfg.HistoryMode)
}

// DeleteService implements cli.Documents: `doc delete` in the repository of
// cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) DeleteService(cfg cli.Config) cli.DocDeleter {
	return p.repo(cfg).DeleteService(cfg.StreamLayout, cfg.HistoryMode)
}

// RevertService implements cli.Documents: `doc revert` in the repository of
// cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) RevertService(cfg cli.Config) cli.DocReverter {
	return p.repo(cfg).RevertService(cfg.StreamLayout, cfg.HistoryMode)
}

// LogService implements cli.Documents: `doc log` in the repository of cfg.
//
// Time: O(1) | Space: O(1).
func (p *Process) LogService(cfg cli.Config) cli.DocLogger {
	return p.repo(cfg).LogService(cfg.StreamLayout)
}

// CollectionService implements cli.Collections: `collection apply` of the
// repository of cfg, on a store of cfg (see collectionService).
//
// Time: O(1) | Space: O(1).
func (p *Process) CollectionService(cfg cli.Config) cli.CollectionApplier {
	return collectionService(cfg.RepoPath, p.repo(cfg).Store)
}

// PolicyService implements cli.Collections: the schema enforcement switch of
// `collection apply --enforce-schema` of the repository of cfg, on a store of
// cfg, which keeps the policies of its collections.
//
// Time: O(1) | Space: O(1).
func (p *Process) PolicyService(cfg cli.Config) cli.SchemaEnforcer {
	return collectionapp.NewPolicyService(cfg.RepoPath, p.repo(cfg).Store)
}

// MigrateService implements cli.Collections: the migrations of the
// repository of cfg, read from its migrations directory and applied as
// collection applies on a store of cfg, which also keeps the applied ones in
// db.yaml.
//
// Time: O(1) | Space: O(1).
func (p *Process) MigrateService(cfg cli.Config) cli.Migrator {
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
