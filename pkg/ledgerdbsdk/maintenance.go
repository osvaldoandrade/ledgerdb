package ledgerdbsdk

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
)

// MaintainOptions configures Client.Maintain.
type MaintainOptions struct {
	// Full repacks everything into one pack instead of the incremental
	// geometric repack. It is much slower on large repositories.
	Full bool
	// Fsck checks object connectivity after repacking.
	Fsck bool
	// SkipIndex leaves the SQLite sidecar alone. By default the configured
	// index database is checkpointed and optimized when it exists.
	SkipIndex bool
	// LockTimeout bounds the wait for in-flight writers (2 minutes when 0).
	LockTimeout time.Duration
}

// ObjectStats describes the git object database on disk.
type ObjectStats struct {
	LooseObjects int64
	LooseBytes   int64
	Packs        int64
	PackBytes    int64
	// IdxBytes is the size of the pack indexes.
	IdxBytes int64
	// PendingObjects counts what maintenance would consolidate: loose
	// objects plus the objects outside the largest pack.
	PendingObjects int64
}

// MaintenanceStep reports one step of Client.Maintain.
type MaintenanceStep struct {
	Name string
	// Status is "ok", "skipped" or "failed".
	Status string
	// Detail says what the step did, why it was skipped, or its error.
	Detail   string
	Duration time.Duration
}

// MaintainResult is the outcome of Client.Maintain.
type MaintainResult struct {
	// Status is "ok" or "failed"; empty when the lock was not taken.
	Status string
	// Strategy is the repack strategy git used.
	Strategy   string
	StartedAt  time.Time
	FinishedAt time.Time
	// Before and After are the object counts before the first step and
	// after the last count that succeeded.
	Before ObjectStats
	After  ObjectStats
	// Steps are the steps that ran or were skipped, in order; after a
	// failure, the failed step is the last one.
	Steps []MaintenanceStep
	// FsckRan reports that the connectivity check ran, FsckOK its verdict
	// and FsckOutput what git printed.
	FsckRan    bool
	FsckOK     bool
	FsckOutput string
	// IndexMaintained is true when the SQLite sidecar was checkpointed and
	// optimized.
	IndexMaintained bool
}

// Maintain packs refs and objects, expires reflogs and prunes unreachable
// objects older than two weeks while it holds the exclusive repository
// lock: writers of this and other processes wait, and so do the reads of
// this process on the repository. With the lock released it then compacts
// the SQLite sidecar, which no git object depends on, so the writers wait
// only as long as git needs.
//
// Guarantees: the result reports what ran also when Maintain fails.
// Errors: ErrFsckFailed, wrapping the run's error, when the connectivity
// check finds problems; the maintenance run's others (see
// maintenanceapp.RunService.Run).
// Concurrency: safe from any goroutine; runs serialize on the repository
// lock.
//
// Time: O(1) | Space: O(1) here, plus the git commands, which walk every
// object of the repository.
func (c *Client) Maintain(ctx context.Context, opts MaintainOptions) (MaintainResult, error) {
	runOpts := maintenanceapp.RunOptions{Full: opts.Full, Fsck: opts.Fsck, LockTimeout: opts.LockTimeout}
	if !opts.SkipIndex {
		runOpts.DBPath = c.cfg.Index.DBPath
	}
	result, err := process().RunService(c.repoPath).Run(ctx, runOpts)
	out := toMaintainResult(result)
	if errors.Is(err, maintenanceapp.ErrFsckFailed) {
		return out, fmt.Errorf("%w: %w", ErrFsckFailed, err)
	}
	return out, err
}

// toMaintainResult returns result in the form of the SDK.
//
// Time: O(s) | Space: O(s), where s is the number of steps.
func toMaintainResult(result maintenanceapp.RunResult) MaintainResult {
	out := MaintainResult{
		Status:     result.Status,
		Strategy:   result.Strategy,
		StartedAt:  result.StartedAt,
		FinishedAt: result.FinishedAt,
		Before:     ObjectStats(result.Before),
		After:      ObjectStats(result.After),
		Steps:      make([]MaintenanceStep, len(result.Steps)),
	}
	for i, step := range result.Steps {
		out.Steps[i] = MaintenanceStep(step)
	}
	if fsck := result.Fsck; fsck != nil {
		out.FsckRan, out.FsckOK, out.FsckOutput = true, fsck.OK, fsck.Output
	}
	if sidecar := result.Sidecar; sidecar != nil {
		out.IndexMaintained = !sidecar.Skipped && sidecar.Optimized
	}
	return out
}

// DoctorStatus is the severity of a doctor check or report.
type DoctorStatus string

// The severities, from best to worst.
const (
	DoctorOK       DoctorStatus = "ok"
	DoctorWarn     DoctorStatus = "warn"
	DoctorCritical DoctorStatus = "critical"
)

// DoctorCheck is one line of the health report.
type DoctorCheck struct {
	Name    string
	Status  DoctorStatus
	Message string
}

// DoctorRemote compares refs/heads/main with refs/remotes/origin/main.
type DoctorRemote struct {
	// Present reports that origin's main is known locally.
	Present bool
	// Ahead and Behind count the commits main has that origin's main lacks,
	// and the other way round.
	Ahead  int
	Behind int
}

// DoctorIndex describes the SQLite sidecar relative to main.
type DoctorIndex struct {
	Path   string
	Exists bool
	// LastCommit is the commit the sidecar's rows correspond to.
	LastCommit string
	// BehindCommits is -1 when the lag could not be measured.
	BehindCommits int
}

// MaintenanceRecord is the last recorded maintenance run.
type MaintenanceRecord struct {
	Status   string
	Strategy string
	// Error is the text of the run's error; empty after a clean run.
	Error         string
	FinishedAt    time.Time
	LastSuccessAt time.Time
}

// DoctorReport is the outcome of Client.Doctor. Status is the worst check.
type DoctorReport struct {
	Status    DoctorStatus
	RepoPath  string
	CheckedAt time.Time
	// Checks are in a fixed order; see `ledgerdb doctor --help`.
	Checks []DoctorCheck
	// MainHash is the commit of refs/heads/main; empty without one.
	MainHash string
	Objects  ObjectStats
	// StaleLocks are the paths of the lock files old enough to be left over
	// by a write that crashed, sorted.
	StaleLocks []string
	Remote     DoctorRemote
	// Index is nil when the configured index database does not exist.
	Index *DoctorIndex
	// LastMaintenance is nil when maintenance never ran.
	LastMaintenance *MaintenanceRecord
}

// Check returns the check with the given name ("loose_objects", "sidecar",
// ...; see `ledgerdb doctor --help`).
//
// Time: O(c) | Space: O(1), where c is the number of checks.
func (r DoctorReport) Check(name string) (DoctorCheck, bool) {
	for _, check := range r.Checks {
		if check.Name == name {
			return check, true
		}
	}
	return DoctorCheck{}, false
}

// Doctor inspects the repository (read-only) and reports its health. The
// index sidecar is checked when the configured index database exists.
//
// Errors: "stat index database: <cause>" when the sidecar file cannot be
// examined; those of the diagnosis (see doctorapp.Service.Diagnose); a
// failed check is in the report, not an error.
// Concurrency: safe from any goroutine; takes no lock, so a write in flight
// shows as it stands on disk.
//
// Time: O(L·log L + c) | Space: O(L), plus the reads of the repository,
// where L is the number of lock files and c the commits walked to measure
// the lag of the sidecar (bounded; see doctorapp.Service.Diagnose).
func (c *Client) Doctor(ctx context.Context) (DoctorReport, error) {
	opts := doctorapp.Options{}
	if exists, err := indexDatabaseExists(c.cfg.Index.DBPath); err != nil {
		return DoctorReport{}, err
	} else if exists {
		opts.DBPath = c.cfg.Index.DBPath
	}
	report, err := process().DoctorService(c.repoPath).Diagnose(ctx, opts)
	if err != nil {
		return DoctorReport{}, err
	}
	return toDoctorReport(report), nil
}

// toDoctorReport returns report in the form of the SDK.
//
// Time: O(c + l) | Space: O(c + l), where c is the number of checks and l
// the number of stale locks.
func toDoctorReport(report doctorapp.Report) DoctorReport {
	out := DoctorReport{
		Status:     DoctorStatus(report.Status),
		RepoPath:   report.RepoPath,
		CheckedAt:  report.CheckedAt,
		Checks:     make([]DoctorCheck, len(report.Checks)),
		MainHash:   report.Main.Hash,
		Objects:    ObjectStats(report.Objects),
		StaleLocks: make([]string, len(report.StaleLocks)),
		Remote:     DoctorRemote{Present: report.Remote.Present, Ahead: report.Remote.Ahead, Behind: report.Remote.Behind},
	}
	for i, check := range report.Checks {
		out.Checks[i] = DoctorCheck{Name: check.Name, Status: DoctorStatus(check.Status), Message: check.Message}
	}
	for i, lock := range report.StaleLocks {
		out.StaleLocks[i] = lock.Path
	}
	if sidecar := report.Sidecar; sidecar != nil {
		out.Index = &DoctorIndex{
			Path:          sidecar.Path,
			Exists:        sidecar.Exists,
			LastCommit:    sidecar.LastCommit,
			BehindCommits: sidecar.BehindCommits,
		}
	}
	if record := report.Maintenance; record != nil {
		out.LastMaintenance = &MaintenanceRecord{
			Status:        record.Status,
			Strategy:      record.Strategy,
			Error:         record.Error,
			FinishedAt:    record.FinishedAt,
			LastSuccessAt: record.LastSuccessAt,
		}
	}
	return out
}

// indexDatabaseExists reports whether the configured sidecar file exists, so
// Doctor does not flag a sidecar the application never asked for. A blank
// path and a directory count as missing.
//
// Errors: "stat index database: <cause>" for a failure other than a
// missing file.
//
// Time: O(1) | Space: O(1), one stat.
func indexDatabaseExists(path string) (bool, error) {
	if strings.TrimSpace(path) == "" {
		return false, nil
	}
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("stat index database: %w", err)
	}
	return !info.IsDir(), nil
}
