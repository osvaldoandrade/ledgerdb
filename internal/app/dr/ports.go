package dr

import (
	"context"
	"time"

	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
)

// Bundler creates a single-file git bundle of the repository.
type Bundler interface {
	// Bundle writes a bundle file at bundlePath containing every reachable
	// object from the repository at repoPath.
	Bundle(ctx context.Context, repoPath, bundlePath string) error
}

// BundleRestorer restores a bundle into a fresh bare repository.
type BundleRestorer interface {
	// RestoreBundle initialises a bare repository at repoPath and pulls every
	// ref from bundlePath into it.
	RestoreBundle(ctx context.Context, bundlePath, repoPath string) error
}

// RepoForgetter is implemented by restorers that keep process-wide state per
// repository path (cached git handles). Restore calls ForgetRepo after it
// deletes a repository it created, so a long-lived process (serve, SDK) never
// reuses a handle for a directory that no longer exists.
type RepoForgetter interface {
	ForgetRepo(repoPath string)
}

// SidecarSnapshotter copies a possibly live SQLite sidecar into a standalone,
// transactionally consistent database file at dstPath (which must not exist).
type SidecarSnapshotter interface {
	SnapshotTo(ctx context.Context, srcPath, dstPath string) error
}

// SidecarSnapshotFunc adapts a function such as sqliteindex.SnapshotTo to
// SidecarSnapshotter.
type SidecarSnapshotFunc func(ctx context.Context, srcPath, dstPath string) error

// SnapshotTo calls f.
func (f SidecarSnapshotFunc) SnapshotTo(ctx context.Context, srcPath, dstPath string) error {
	return f(ctx, srcPath, dstPath)
}

// IntegrityVerifier verifies the integrity of a repository (deep mode is used
// by restore to fail fast if the imported history is broken).
type IntegrityVerifier interface {
	Verify(ctx context.Context, repoPath string, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error)
}

// Clock returns the current time. The same shape used elsewhere in app
// services to keep clocks fakeable.
type Clock interface {
	Now() time.Time
}

// TruncateExecutor records a truncate plan. Implementations must not remove
// data: they keep a safety branch at the current main and record the plan on
// a separate branch, leaving main and its history untouched.
type TruncateExecutor interface {
	Truncate(ctx context.Context, repoPath string, plan TruncatePlan, opts TruncateOptions) (TruncateExecution, error)
}
