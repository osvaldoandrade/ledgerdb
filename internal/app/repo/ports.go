package repo

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Store creates a repository; the git adapter implements it.
type Store interface {
	// Init creates the bare git repository at path, with the git settings
	// LedgerDB relies on; it fails when path already holds one.
	Init(ctx context.Context, path string) error
	// WriteManifest writes db.yaml into the repository at path.
	WriteManifest(ctx context.Context, path string, manifest domain.Manifest) error
	// SetRemote adds the remote called name, pointing at url.
	SetRemote(ctx context.Context, path, name, url string) error
}

// StatusStore reads the state of a repository.
type StatusStore interface {
	// LoadStatus returns the HEAD and manifest of the repository at path.
	LoadStatus(ctx context.Context, path string) (domain.RepoStatus, error)
}

// Cloner copies a remote repository.
type Cloner interface {
	// Clone makes a bare copy of the repository at url in the directory path
	// and writes the db.yaml it needs from the format of its documents
	// (db.yaml is not versioned, so a clone never receives it). When that
	// format is ambiguous the copy is kept without db.yaml and the error
	// wraps domain.ErrFormatAmbiguous.
	Clone(ctx context.Context, url, path string) error
}

// Clock reports the current time; tests inject a fixed one.
type Clock interface {
	Now() time.Time
}

// ManifestRepairStore is the port RepairManifestService uses to inspect the
// repository and persist db.yaml.
type ManifestRepairStore interface {
	// DetectFormat samples the documents on the main branch. Documents that
	// disagree are reported through DetectedFormat.Ambiguous, not as an
	// error.
	DetectFormat(ctx context.Context, path string) (DetectedFormat, error)
	// ReadManifestFile reads db.yaml leniently (see ManifestFile); a missing
	// file is not an error.
	ReadManifestFile(ctx context.Context, path string) (ManifestFile, error)
	// ReplaceManifest atomically writes db.yaml, replacing any existing file.
	ReplaceManifest(ctx context.Context, path string, manifest domain.Manifest) error
}
