package doctor

import (
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Status is the outcome of a check or of the whole report. `doctor` derives
// its exit code from the status of the report.
type Status string

// The statuses, from best to worst. They are values of the JSON output.
const (
	StatusOK       Status = "ok"
	StatusWarn     Status = "warn"
	StatusCritical Status = "critical"
)

// rank is the position of s from best to worst: ok, warn, critical. A status
// that is none of the three ranks as ok.
//
// Why a switch and not a table: a map would be built when the process
// starts, in every command, for the one that reads it.
func (s Status) rank() int {
	switch s {
	case StatusWarn:
		return 1
	case StatusCritical:
		return 2
	}
	return 0
}

// Check names. They are part of the stable JSON output.
const (
	CheckMainRef      = "main_ref"
	CheckManifest     = "manifest"
	CheckLooseObjects = "loose_objects"
	CheckPacks        = "packs"
	CheckStaleLocks   = "stale_locks"
	CheckGCAuto       = "gc_auto"
	CheckRemote       = "remote"
	CheckSidecar      = "sidecar"
	CheckMaintenance  = "maintenance"
)

// RemoteTrackingRef is the ref refs/heads/main is compared with, and the one
// a report names when the inspector names none: domain.RemoteMainRef.
const RemoteTrackingRef = domain.RemoteMainRef

// Options configures a diagnosis.
type Options struct {
	// DBPath, when not blank, enables the sidecar lag check.
	DBPath string
}

// Check is one diagnosis line.
type Check struct {
	// Name is one of the Check* names.
	Name   string
	Status Status
	// Message says what was found and, for a check with a remedy, what to
	// do: it holds Remedy.Hint().
	Message string
	// Remedy names what an operator can do about the check; RemedyNone when
	// the check is ok or has nothing to suggest.
	Remedy Remedy
}

// MainFacts describe refs/heads/main. The CLI converts the struct to its
// JSON form, so the fields keep their names, types and order.
type MainFacts struct {
	Exists bool
	Hash   string
	// Error is set when the ref is unreadable, invalid or points to a
	// missing commit.
	Error string
}

// ManifestFacts describe db.yaml.
type ManifestFacts struct {
	Present     bool
	Layout      string
	HistoryMode string
	// Error is set when db.yaml exists but is invalid.
	Error string
}

// FormatFacts describe the format inferred from the documents tree. The CLI
// converts the struct to its JSON form, so the fields keep their names,
// types and order.
type FormatFacts struct {
	// Found is false when there is no document to infer from.
	Found       bool
	Layout      string
	HistoryMode string
	// Error is set when the documents disagree or cannot be read.
	Error string
}

// LockFile is a git lock file found in the git directory.
type LockFile struct {
	// Path is relative to the git directory, with forward slashes.
	Path    string
	ModTime time.Time
	// Age is filled by the service, from its clock.
	Age time.Duration
}

// GCAutoFacts describe the gc.auto setting of the repository config. The CLI
// converts the struct to its JSON form, so the fields keep their names,
// types and order.
type GCAutoFacts struct {
	Set   bool
	Value string
	// Error is set when the config cannot be read.
	Error string
}

// RemoteFacts compare main with its remote tracking ref.
type RemoteFacts struct {
	TrackingRef string
	// Present reports that the tracking ref exists; Hash is its commit.
	Present bool
	Hash    string
	// Ahead and Behind count the commits main has that the tracking ref
	// lacks, and the other way round.
	Ahead  int
	Behind int
	// LocalMissing reports a tracking ref without refs/heads/main.
	LocalMissing bool
	Error        string
}

// SidecarFacts describe the index sidecar relative to main.
type SidecarFacts struct {
	Path       string
	Exists     bool
	LastCommit string
	// BehindCommits is -1 when the lag could not be measured.
	BehindCommits int
	Error         string
}

// Report is the full diagnosis.
type Report struct {
	// Status is the worst status of the checks.
	Status Status
	// RepoPath is the repository the service is bound to.
	RepoPath  string
	CheckedAt time.Time
	// Checks are in a fixed order: main_ref, manifest, loose_objects, packs,
	// stale_locks, gc_auto, remote, sidecar (only with a database path),
	// maintenance.
	Checks   []Check
	Main     MainFacts
	Manifest ManifestFacts
	Format   FormatFacts
	// Consistent is the verdict on db.yaml against the documents: nil when
	// there is nothing to compare (db.yaml is missing or invalid, or the
	// documents settle no format), else whether both name the same layout
	// and history mode. The manifest check is graded from it.
	Consistent *bool
	Objects    domain.ObjectStats
	// StaleLocks are the lock files at least StaleLockAge old, sorted by
	// path; never nil.
	StaleLocks []LockFile
	GCAuto     GCAutoFacts
	Remote     RemoteFacts
	// Sidecar is nil when the diagnosis had no database path.
	Sidecar *SidecarFacts
	// Maintenance is the inspector's record itself, nil when maintenance
	// never ran.
	Maintenance *domain.MaintenanceRecord
	// MaintenanceError is set when the maintenance record is unreadable.
	MaintenanceError string
}
