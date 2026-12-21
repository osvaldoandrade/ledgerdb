package doctor

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
)

// RepoInspector gathers facts about a repository. Implementations must be
// read-only: doctor may run against a repository another process is writing.
type RepoInspector interface {
	// Inspect collects cheap local facts (no history walk). It fails when
	// repoPath is not a git repository.
	Inspect(ctx context.Context, repoPath string) (RepoFacts, error)
	// DetectFormat infers layout and history mode from the documents tree.
	DetectFormat(ctx context.Context, repoPath string) (FormatFacts, error)
	// Remote compares refs/heads/main with refs/remotes/origin/main.
	Remote(ctx context.Context, repoPath, mainHash string) (RemoteFacts, error)
	// CommitsBehind walks first parents from head looking for ancestor, up to
	// limit commits.
	CommitsBehind(ctx context.Context, repoPath, ancestor, head string, limit int) (LagFacts, error)
}

// SidecarProbe reads the SQLite index sidecar without modifying it.
type SidecarProbe interface {
	IndexHead(ctx context.Context, dbPath string) (SidecarHead, error)
}

// Clock reports the current time.
type Clock interface {
	Now() time.Time
}

// RepoFacts are the local facts returned by RepoInspector.Inspect.
type RepoFacts struct {
	GitDir   string
	Main     MainFacts
	Manifest ManifestFacts
	Objects  maintenance.ObjectStats
	// LockFiles lists git lock files (fresh and stale); the service decides
	// which ones are stale.
	LockFiles []LockFile
	GCAuto    GCAutoFacts
	// Maintenance is the last maintenance record, nil when it never ran.
	Maintenance      *maintenance.Record
	MaintenanceError string
}

// SidecarHead is what the sidecar says it has indexed.
type SidecarHead struct {
	Exists     bool
	LastCommit string
}

// LagFacts describe the distance between two commits.
type LagFacts struct {
	Commits int
	// Found is true when ancestor was reached from head.
	Found bool
	// Truncated is true when the walk stopped at the limit.
	Truncated bool
	// AncestorKnown is false when the ancestor commit is not in the repository.
	AncestorKnown bool
}
