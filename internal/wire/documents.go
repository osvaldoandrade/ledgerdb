package wire

import (
	"context"

	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	migrateapp "github.com/osvaldoandrade/ledgerdb/internal/app/migrate"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/filesystem"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// The document use cases are built as the SDK builds them (core.Repo),
// bound to the repository of cfg, on a store with the settings of cfg and
// with its stream layout and history mode; put, patch and revert validate
// the documents of the collections that enforce their schema. Put and get
// come back as the interface their command declares (cli.DocPutter,
// cli.DocGetter), which tests of the CLI fake.

// PutService implements cli.Documents: `doc put` in the repository of cfg.
func (p *Process) PutService(cfg cli.Config) cli.DocPutter {
	return p.repo(cfg).PutService(cfg.StreamLayout, cfg.HistoryMode)
}

// GetService implements cli.Documents: `doc get` in the repository of cfg.
func (p *Process) GetService(cfg cli.Config) cli.DocGetter {
	return p.repo(cfg).GetService(cfg.StreamLayout)
}

// PatchService implements cli.Documents: `doc patch` in the repository of
// cfg.
func (p *Process) PatchService(cfg cli.Config) *docapp.PatchService {
	return p.repo(cfg).PatchService(cfg.StreamLayout, cfg.HistoryMode)
}

// DeleteService implements cli.Documents: `doc delete` in the repository of
// cfg.
func (p *Process) DeleteService(cfg cli.Config) *docapp.DeleteService {
	return p.repo(cfg).DeleteService(cfg.StreamLayout, cfg.HistoryMode)
}

// RevertService implements cli.Documents: `doc revert` in the repository of
// cfg.
func (p *Process) RevertService(cfg cli.Config) *docapp.RevertService {
	return p.repo(cfg).RevertService(cfg.StreamLayout, cfg.HistoryMode)
}

// LogService implements cli.Documents: `doc log` in the repository of cfg.
func (p *Process) LogService(cfg cli.Config) *docapp.LogService {
	return p.repo(cfg).LogService(cfg.StreamLayout)
}

// CollectionService implements cli.Collections: `collection apply` of the
// repository of cfg, on a store of cfg (see collectionService).
func (p *Process) CollectionService(cfg cli.Config) cli.CollectionApplier {
	return collectionService(cfg.RepoPath, p.repo(cfg).Store)
}

// PolicyService implements cli.Collections: the schema enforcement switch of
// `collection apply --enforce-schema` of the repository of cfg, on a store of
// cfg, which keeps the policies of its collections.
func (p *Process) PolicyService(cfg cli.Config) *collectionapp.PolicyService {
	return collectionapp.NewPolicyService(cfg.RepoPath, p.repo(cfg).Store)
}

// MigrateService implements cli.Collections: the migrations of the
// repository of cfg, read from its migrations directory and applied as
// collection applies on a store of cfg, which also keeps the applied ones in
// db.yaml.
func (p *Process) MigrateService(cfg cli.Config) cli.Migrator {
	store := p.repo(cfg).Store
	return migrateapp.NewService(migrateapp.Ports{
		Applier:  collectionService(cfg.RepoPath, store),
		Manifest: store,
		Files:    filesystem.MigrationFiles{RepoPath: cfg.RepoPath},
	})
}

// collectionService returns the collection use case of the repository at
// repoPath, on store, bound to the same repository: it checks that a schema
// compiles before storing it. Both collection apply and every migration
// build it.
func collectionService(repoPath string, store *gitrepo.Store) *collectionapp.Service {
	return collectionapp.NewService(repoPath, store, collectionapp.Options{Validator: schema.JSONSchemaValidator{}})
}

// OverwriteFile implements cli.Collections: it replaces the file at path
// with data through the atomic writer of the platform
// (platform.OverwriteFilesAtomic), as a new file of mode 0644, less the
// umask, when none is there, and with no flush: the file is whole for every
// reader and after a crash of the process, and durable when the kernel gets
// to it, as the write in place it replaces was.
//
// Guarantees: those of platform.OverwriteFilesAtomic for one file: a file
// that exists keeps its mode, a symbolic link at path stays and the file it
// names is written, and a file that already holds data is left untouched.
// What a write in place gave and this does not: the directory of the file
// must be writable, other hard links to the file keep the old content, and
// on Windows a file another process holds open without sharing its removal
// is not replaced: the rename is tried again for about 0.6 s and then fails.
// Errors: those of platform.OverwriteFilesAtomic, worded as os.WriteFile
// words its own.
// Why ctx is not consulted: the writer takes none (see package platform).
//
// Time: O(n) | Space: O(n), where n is len(data).
func (*Process) OverwriteFile(_ context.Context, path string, data []byte) error {
	_, err := platform.OverwriteFilesAtomic([]platform.Overwrite{{Path: path, Data: data, Perm: 0o644}}, platform.Persist{})
	return err
}
