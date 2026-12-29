package domain

import "time"

// The outcomes of a maintenance run, the Status of a MaintenanceRecord and of
// the run's result. They are values of the record file and of the JSON
// output of `maintenance run`, so they never change.
const (
	MaintenanceOK     = "ok"
	MaintenanceFailed = "failed"
)

// ObjectStats describes the object database of a repository on disk: what
// `maintenance run` counts before and after it repacks, `doctor` grades and
// `serve` compares with its threshold.
//
// Invariants: the git adapter converts the struct of its record file to this
// one, and the CLI and the SDK convert this one to their output, so the
// fields keep their names, types and order.
// Concurrency: a plain value; every copy is independent.
type ObjectStats struct {
	LooseObjects int64
	LooseBytes   int64
	Packs        int64
	PackBytes    int64
	// IdxBytes is the size of the pack indexes. Reads binary search them on
	// disk; only whole-repository operations (verify, stats) load them.
	IdxBytes int64
	// PendingObjects counts what maintenance would consolidate: loose
	// objects plus the objects of every pack except the largest one (each
	// write stores its objects in a small pack of its own).
	PendingObjects int64
}

// MaintenanceRecord is what a maintenance run leaves in the git directory
// after it ran, successful or not (MaintenanceRecordFile), so that `doctor`
// and operators can tell when the repository was last maintained.
//
// Invariants: the git adapter writes it field by field as JSON, so the
// fields keep their names, types and order; a record of an earlier release
// reads the same way.
// Concurrency: a plain value; every copy is independent.
type MaintenanceRecord struct {
	// Version is the format version of the record, the one the run that
	// wrote it uses.
	Version int
	// Status is MaintenanceOK or MaintenanceFailed.
	Status string
	// Error is the text of the run's error; empty after a clean run.
	Error      string
	Strategy   string
	StartedAt  time.Time
	FinishedAt time.Time
	Before     ObjectStats
	After      ObjectStats
	// FsckRan reports that the connectivity check ran, FsckOK its verdict.
	FsckRan bool
	FsckOK  bool
	// LastSuccessAt is when the last clean run finished: this run's end
	// after a clean run, the previous record's value after a failed one
	// (zero when there was none or it could not be read).
	LastSuccessAt time.Time
}
