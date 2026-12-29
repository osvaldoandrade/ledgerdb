package doctor

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// RepoInspector gathers facts about the repository it is bound to, the one
// the Service is bound to; the git adapter implements it.
//
// Requires: implementations are read-only (no lock file, no ref update, no
// object), because doctor may run against a repository another process is
// writing.
type RepoInspector interface {
	// Inspect collects the cheap local facts, without walking history. It
	// fails when the repository is not a git repository or its git
	// directory cannot be read; every other problem is a fact.
	Inspect(ctx context.Context) (RepoFacts, error)
	// DetectFormat infers layout and history mode from the documents tree.
	DetectFormat(ctx context.Context) (FormatFacts, error)
	// Remote compares refs/heads/main, at mainHash ("" when it does not
	// exist), with its remote tracking ref.
	Remote(ctx context.Context, mainHash string) (RemoteFacts, error)
	// CommitsBehind walks first parents from head looking for ancestor, up to
	// limit commits.
	CommitsBehind(ctx context.Context, ancestor, head string, limit int) (LagFacts, error)
}

// SidecarProbe reads the SQLite index sidecar without modifying it; the
// sidecar adapter implements it (sqliteindex.Sidecar).
type SidecarProbe interface {
	// IndexHead returns what the sidecar at dbPath says it has indexed. A
	// database that does not exist is reported, not created.
	IndexHead(ctx context.Context, dbPath string) (SidecarHead, error)
}

// Clock reports the current time; tests inject a fixed one.
type Clock interface {
	Now() time.Time
}

// Ports are the ports of a Service: the inspector of its repository, the
// probe of the sidecar and the clock that dates the report and ages the
// lock files.
//
// Invariants: Inspector is bound to the repository the service is bound to.
// Why named fields: three ports of one constructor read better by name.
type Ports struct {
	Inspector RepoInspector
	// Sidecar may be nil when Options.DBPath is never set (the sidecar check
	// then warns that no probe is configured).
	Sidecar SidecarProbe
	Clock   Clock
}

// RepoFacts are the local facts returned by RepoInspector.Inspect.
type RepoFacts struct {
	GitDir   string
	Main     MainFacts
	Manifest ManifestFacts
	Objects  domain.ObjectStats
	// LockFiles lists git lock files, fresh and stale; the service decides
	// which ones are stale, by its own clock.
	LockFiles []LockFile
	GCAuto    GCAutoFacts
	// Maintenance is the last maintenance record, nil when it never ran.
	Maintenance *domain.MaintenanceRecord
	// MaintenanceError is set when the record exists but cannot be read.
	MaintenanceError string
}

// SidecarHead is what the sidecar says it has indexed.
type SidecarHead struct {
	Exists bool
	// LastCommit is the last commit indexed; empty when never synced.
	LastCommit string
}

// LagFacts describe the distance between two commits.
type LagFacts struct {
	// Commits is the number of commits walked.
	Commits int
	// Found is true when ancestor was reached from head.
	Found bool
	// Truncated is true when the walk stopped at the limit.
	Truncated bool
	// AncestorKnown is false when the ancestor commit is not in the
	// repository.
	AncestorKnown bool
}
