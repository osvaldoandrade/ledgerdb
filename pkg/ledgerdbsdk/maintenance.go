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
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqlitemaint"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// ErrFsckFailed is returned by Maintain when the connectivity check reports
// problems; the result still carries the fsck output.
var ErrFsckFailed = errors.New("ledgerdb-sdk: git fsck reported problems")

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
	Name     string
	Status   string
	Detail   string
	Duration time.Duration
}

// MaintainResult is the outcome of Client.Maintain.
type MaintainResult struct {
	Status     string
	Strategy   string
	StartedAt  time.Time
	FinishedAt time.Time
	Before     ObjectStats
	After      ObjectStats
	Steps      []MaintenanceStep
	FsckRan    bool
	FsckOK     bool
	FsckOutput string
	// IndexMaintained is true when the SQLite sidecar was checkpointed and
	// optimized.
	IndexMaintained bool
}

// Maintain packs refs and objects, expires reflogs, prunes unreachable
// objects older than two weeks and compacts the SQLite sidecar, holding the
// exclusive repository lock (writers of this and other processes wait).
// Reads from this client wait while it runs.
func (c *Client) Maintain(ctx context.Context, opts MaintainOptions) (MaintainResult, error) {
	runOpts := maintenanceapp.RunOptions{Full: opts.Full, Fsck: opts.Fsck, LockTimeout: opts.LockTimeout}
	if !opts.SkipIndex {
		runOpts.DBPath = c.cfg.Index.DBPath
	}
	service := maintenanceapp.NewRunService(gitrepo.NewMaintainer(), sqlitemaint.New(), platform.RealClock{})
	result, err := service.Run(ctx, c.cfg.RepoPath, runOpts)
	out := toMaintainResult(result)
	if errors.Is(err, maintenanceapp.ErrFsckFailed) {
		return out, fmt.Errorf("%w: %w", ErrFsckFailed, err)
	}
	return out, err
}

func toObjectStats(stats maintenanceapp.ObjectStats) ObjectStats {
	return ObjectStats{
		LooseObjects:   stats.LooseObjects,
		LooseBytes:     stats.LooseBytes,
		Packs:          stats.Packs,
		PackBytes:      stats.PackBytes,
		IdxBytes:       stats.IdxBytes,
		PendingObjects: stats.PendingObjects,
	}
}

func toMaintainResult(result maintenanceapp.RunResult) MaintainResult {
	out := MaintainResult{
		Status:     result.Status,
		Strategy:   result.Strategy,
		StartedAt:  result.StartedAt,
		FinishedAt: result.FinishedAt,
		Before:     toObjectStats(result.Before),
		After:      toObjectStats(result.After),
		Steps:      make([]MaintenanceStep, 0, len(result.Steps)),
	}
	for _, step := range result.Steps {
		out.Steps = append(out.Steps, MaintenanceStep{Name: step.Name, Status: step.Status, Detail: step.Detail, Duration: step.Duration})
	}
	if result.Fsck != nil {
		out.FsckRan = true
		out.FsckOK = result.Fsck.OK
		out.FsckOutput = result.Fsck.Output
	}
	if result.Sidecar != nil {
		out.IndexMaintained = !result.Sidecar.Skipped && result.Sidecar.Optimized
	}
	return out
}

// DoctorStatus is the severity of a doctor check or report.
type DoctorStatus string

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
	Present bool
	Ahead   int
	Behind  int
}

// DoctorIndex describes the SQLite sidecar relative to main.
type DoctorIndex struct {
	Path       string
	Exists     bool
	LastCommit string
	// BehindCommits is -1 when the lag could not be measured.
	BehindCommits int
}

// MaintenanceRecord is the last recorded maintenance run.
type MaintenanceRecord struct {
	Status        string
	Strategy      string
	Error         string
	FinishedAt    time.Time
	LastSuccessAt time.Time
}

// DoctorReport is the outcome of Client.Doctor. Status is the worst check.
type DoctorReport struct {
	Status     DoctorStatus
	RepoPath   string
	CheckedAt  time.Time
	Checks     []DoctorCheck
	MainHash   string
	Objects    ObjectStats
	StaleLocks []string
	Remote     DoctorRemote
	// Index is nil when the configured index database does not exist.
	Index *DoctorIndex
	// LastMaintenance is nil when maintenance never ran.
	LastMaintenance *MaintenanceRecord
}

// Check returns the check with the given name ("loose_objects", "sidecar",
// ...; see `ledgerdb doctor --help`).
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
func (c *Client) Doctor(ctx context.Context) (DoctorReport, error) {
	opts := doctorapp.Options{}
	if exists, err := indexDatabaseExists(c.cfg.Index.DBPath); err != nil {
		return DoctorReport{}, err
	} else if exists {
		opts.DBPath = c.cfg.Index.DBPath
	}
	service := doctorapp.NewService(gitrepo.NewInspector(), sqlitemaint.New(), platform.RealClock{})
	report, err := service.Diagnose(ctx, c.cfg.RepoPath, opts)
	if err != nil {
		return DoctorReport{}, err
	}
	return toDoctorReport(report), nil
}

func toDoctorReport(report doctorapp.Report) DoctorReport {
	out := DoctorReport{
		Status:     DoctorStatus(report.Status),
		RepoPath:   report.RepoPath,
		CheckedAt:  report.CheckedAt,
		Checks:     make([]DoctorCheck, 0, len(report.Checks)),
		MainHash:   report.Main.Hash,
		Objects:    toObjectStats(report.Objects),
		StaleLocks: make([]string, 0, len(report.StaleLocks)),
		Remote:     DoctorRemote{Present: report.Remote.Present, Ahead: report.Remote.Ahead, Behind: report.Remote.Behind},
	}
	for _, check := range report.Checks {
		out.Checks = append(out.Checks, DoctorCheck{Name: check.Name, Status: DoctorStatus(check.Status), Message: check.Message})
	}
	for _, lock := range report.StaleLocks {
		out.StaleLocks = append(out.StaleLocks, lock.Path)
	}
	if report.Sidecar != nil {
		out.Index = &DoctorIndex{
			Path:          report.Sidecar.Path,
			Exists:        report.Sidecar.Exists,
			LastCommit:    report.Sidecar.LastCommit,
			BehindCommits: report.Sidecar.BehindCommits,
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
// Doctor does not flag a sidecar the application never asked for.
func indexDatabaseExists(path string) (bool, error) {
	if strings.TrimSpace(path) == "" {
		return false, nil
	}
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("stat index database: %w", err)
	}
	return !info.IsDir(), nil
}
