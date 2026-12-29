package repo

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Store creates the repository it is bound to; the git adapter's store
// implements it.
type Store interface {
	// Init creates the bare git repository at the store's path, with the
	// git settings LedgerDB relies on; it fails when the path already holds
	// one.
	Init(ctx context.Context) error
	// WriteManifest writes db.yaml into the repository.
	WriteManifest(ctx context.Context, manifest domain.Manifest) error
	// SetRemote adds the remote called name, pointing at url.
	SetRemote(ctx context.Context, name, url string) error
}

// StatusStore reads the state of the repository it is bound to.
type StatusStore interface {
	// LoadStatus returns the HEAD and manifest of the repository, with Path
	// left empty.
	LoadStatus(ctx context.Context) (domain.RepoStatus, error)
}

// Cloner copies a remote repository. It is not bound to a repository: the
// clone's target is an argument.
type Cloner interface {
	// Clone makes a bare copy of the repository at url in the directory path
	// and writes the db.yaml it needs from the format of its documents
	// (db.yaml is not versioned, so a clone never receives it). path is
	// relative to the working directory or absolute, as the caller gave it:
	// the cloner resolves it, since that is I/O (the git adapter fails with
	// "resolve repo path: <cause>" when it cannot). When the format is
	// ambiguous the copy is kept without db.yaml and the error wraps
	// domain.ErrFormatAmbiguous.
	Clone(ctx context.Context, url, path string) error
}

// Clock reports the current time; tests inject a fixed one.
type Clock interface {
	Now() time.Time
}

// InitPorts are the ports of an InitService: the store that creates the
// repository and the clock that dates its manifest.
//
// Why named fields: the constructors of the package take two ports or more
// by name.
type InitPorts struct {
	Store Store
	Clock Clock
}

// ManifestRepairStore is the port RepairManifestService uses to inspect the
// repository it is bound to and persist its db.yaml; the git adapter
// implements it (gitrepo.ManifestRepair), in the vocabulary of this package.
type ManifestRepairStore interface {
	// DetectFormat samples the documents on the main branch. Documents that
	// disagree are reported through DetectedFormat.Ambiguous, not as an
	// error.
	DetectFormat(ctx context.Context) (DetectedFormat, error)
	// ReadManifestFile reads db.yaml leniently (see ManifestFile); a missing
	// file is not an error.
	ReadManifestFile(ctx context.Context) (ManifestFile, error)
	// ReplaceManifest atomically writes db.yaml, replacing any existing file.
	ReplaceManifest(ctx context.Context, manifest domain.Manifest) error
}
