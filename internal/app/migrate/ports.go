package migrate

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// CollectionApplier executes a single migration step (collection apply) on
// the repository it is bound to, the service's: it stores schema, byte for
// byte as the migration holds it, as the schema of collection.
type CollectionApplier interface {
	Apply(ctx context.Context, collection string, schema []byte, indexes []domain.IndexSpec) error
}

// ManifestStore reads and writes the manifest of the repository it is bound
// to.
type ManifestStore interface {
	// LoadManifest returns the manifest: db.yaml, or, without it, the
	// format the store detects from the documents, which ctx can end. A
	// store bound to a blank path reads nothing and answers
	// domain.ErrRepoPathRequired, itself: it is the first port of every
	// call of the service, which keeps no path to check.
	LoadManifest(ctx context.Context) (domain.Manifest, error)
	// WriteManifest writes manifest as db.yaml.
	WriteManifest(ctx context.Context, manifest domain.Manifest) error
}

// MigrationFiles is the file side of migrations: the migration files of the
// repository it is bound to. An implementation must be safe for concurrent
// use.
type MigrationFiles interface {
	// List returns the migrations directory of the repository and the
	// names of the files in it, in name order; directories are left out,
	// whatever their name. A repository without that directory has no
	// files: no names and no error. The error of a directory that cannot be
	// read is returned unwrapped.
	List(ctx context.Context) (dir string, names []string, err error)
	// Read returns the content of the migration file at path, a name List
	// returned joined to its directory. Its error is unwrapped.
	Read(ctx context.Context, path string) ([]byte, error)
}

// Ports are the ports of a Service, all bound to its repository: the
// collection use case that applies a migration, the manifest that records
// the applied ones, and the migration files.
//
// Why named fields: three ports of one constructor read better by name.
type Ports struct {
	Applier  CollectionApplier
	Manifest ManifestStore
	Files    MigrationFiles
}
