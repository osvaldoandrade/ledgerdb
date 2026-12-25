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

// PutService implements cli.Documents: `doc put` in the repository of cfg,
// as the SDK builds it (core.Repo.PutService).
func (p *Process) PutService(cfg cli.Config) *docapp.PutService {
	repo := p.repo(cfg)
	return repo.PutService(cfg.StreamLayout, cfg.HistoryMode)
}

// GetService implements cli.Documents: `doc get` in the repository of cfg.
func (p *Process) GetService(cfg cli.Config) *docapp.GetService {
	repo := p.repo(cfg)
	return repo.GetService(cfg.StreamLayout)
}

// PatchService implements cli.Documents: `doc patch` in the repository of
// cfg.
func (p *Process) PatchService(cfg cli.Config) *docapp.PatchService {
	repo := p.repo(cfg)
	return repo.PatchService(cfg.StreamLayout, cfg.HistoryMode)
}

// DeleteService implements cli.Documents: `doc delete` in the repository of
// cfg.
func (p *Process) DeleteService(cfg cli.Config) *docapp.DeleteService {
	repo := p.repo(cfg)
	return repo.DeleteService(cfg.StreamLayout, cfg.HistoryMode)
}

// RevertService implements cli.Documents: `doc revert` in the repository of
// cfg.
func (p *Process) RevertService(cfg cli.Config) *docapp.RevertService {
	repo := p.repo(cfg)
	return repo.RevertService(cfg.StreamLayout, cfg.HistoryMode)
}

// LogService implements cli.Documents: `doc log` in the repository of cfg.
func (p *Process) LogService(cfg cli.Config) *docapp.LogService {
	repo := p.repo(cfg)
	return repo.LogService(cfg.StreamLayout)
}

// CollectionService implements cli.Collections: `collection apply` on the
// store of cfg, which is also the policy store of its --enforce-schema.
func (p *Process) CollectionService(cfg cli.Config) (*collectionapp.Service, collectionapp.PolicyStore) {
	store := p.repo(cfg).Store
	return collectionService(store), store
}

// MigrateService implements cli.Collections: the migrations of the
// repository of cfg, applied as collection applies on its store, which also
// keeps the applied ones in db.yaml.
func (p *Process) MigrateService(cfg cli.Config) *migrateapp.Service {
	store := p.repo(cfg).Store
	return migrateapp.NewService(collectionService(store), store, filesystem.MigrationFiles{})
}

// collectionService returns the collection use case on store: it reads a
// schema from its file and checks that it compiles before storing it.
//
// Time: O(1) | Space: O(1).
func collectionService(store *gitrepo.Store) *collectionapp.Service {
	return collectionapp.NewService(store, filesystem.SchemaSource{}, schema.JSONSchemaValidator{})
}
