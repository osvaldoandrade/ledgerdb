package repo

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type Store interface {
	Init(ctx context.Context, path string) error
	WriteManifest(ctx context.Context, path string, manifest domain.Manifest) error
	SetRemote(ctx context.Context, path, name, url string) error
}

type StatusStore interface {
	LoadStatus(ctx context.Context, path string) (domain.RepoStatus, error)
}

type Cloner interface {
	Clone(ctx context.Context, url, path string) error
}

type Clock interface {
	Now() time.Time
}

// ManifestRepairStore is the port RepairManifestService uses to inspect the
// repository and persist db.yaml.
type ManifestRepairStore interface {
	// DetectFormat samples the documents on the main branch. Documents that
	// disagree are reported through DetectedFormat.Ambiguous, not as an error.
	DetectFormat(ctx context.Context, path string) (DetectedFormat, error)
	// ReadManifestFile reads db.yaml leniently (see ManifestFile).
	ReadManifestFile(ctx context.Context, path string) (ManifestFile, error)
	// ReplaceManifest atomically writes db.yaml, replacing any existing file.
	ReplaceManifest(ctx context.Context, path string, manifest domain.Manifest) error
}
