package maintenance

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
)

const (
	// DefaultLockTimeout bounds how long `maintenance run` waits for in-flight
	// writers to release the repository before giving up with ErrRepoBusy.
	DefaultLockTimeout = 2 * time.Minute
	// ReflogExpire keeps 90 days of ref history (git's default for reachable
	// entries), enough to recover from operator mistakes.
	ReflogExpire = "90.days.ago"
	// UnreachableExpire is the grace period before unreachable objects are
	// deleted. It protects objects written by concurrent git processes that
	// are not visible from any ref yet (git's own gc default).
	UnreachableExpire = "2.weeks.ago"
	// OrphanPackExpire is the age at which the repack step deletes a pack
	// file that has no index, or an index that has no pack file. git renames
	// a new pack file into place before its index, ledgerdb and go-git the
	// index before its pack file, so a younger one may belong to a pack that
	// is still being written.
	OrphanPackExpire = time.Hour
	// RecordVersion is the format version of the maintenance record file.
	RecordVersion = 1
)

// Step names reported in RunResult.Steps, in execution order.
const (
	StepPackRefs     = "pack-refs"
	StepReflogExpire = "reflog-expire"
	StepRepack       = "repack"
	StepPrune        = "prune"
	StepFsck         = "fsck"
	StepSidecar      = "sqlite"
)

// Step statuses.
const (
	StepOK      = "ok"
	StepSkipped = "skipped"
	StepFailed  = "failed"
)

// Run statuses recorded in the maintenance record.
const (
	RunOK     = "ok"
	RunFailed = "failed"
)

// ErrFsckFailed is returned when the optional connectivity check reports
// problems. The run result still carries the fsck output.
var ErrFsckFailed = errors.New("git fsck reported problems")

// RunOptions configures one maintenance run.
type RunOptions struct {
	// Full repacks everything into one pack (plus a cruft pack for recent
	// unreachable objects) instead of the cheap incremental repack.
	Full bool
	// Fsck runs a connectivity check after repacking.
	Fsck bool
	// DBPath, when set, also checkpoints and optimizes the SQLite sidecar.
	DBPath string
	// LockTimeout bounds the wait for the exclusive repository lock
	// (DefaultLockTimeout when zero).
	LockTimeout time.Duration
}

// ObjectStats describes the object database on disk.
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

// StepResult reports one maintenance step.
type StepResult struct {
	Name     string
	Status   string
	Detail   string
	Duration time.Duration
}

// FsckReport is the outcome of the connectivity check.
type FsckReport struct {
	OK     bool
	Output string
}

// SidecarReport is the outcome of the SQLite sidecar maintenance.
type SidecarReport struct {
	Path    string
	Skipped bool
	Reason  string
	// WAL checkpoint result: Busy is 1 when readers prevented a complete
	// checkpoint; LogFrames is -1 when the database is not in WAL mode. A
	// complete TRUNCATE checkpoint resets the log, so both counts read 0.
	Busy               int64
	LogFrames          int64
	CheckpointedFrames int64
	Optimized          bool
}

// RunResult is the outcome of RunService.Run.
type RunResult struct {
	RepoPath   string
	Status     string
	Strategy   string
	StartedAt  time.Time
	FinishedAt time.Time
	Before     ObjectStats
	After      ObjectStats
	Steps      []StepResult
	Fsck       *FsckReport
	Sidecar    *SidecarReport
	// OrphanPacksRemoved counts the pack files and indexes left without
	// their counterpart that the repack step deleted.
	OrphanPacksRemoved int
}

// Duration is the wall time of the run.
func (r RunResult) Duration() time.Duration {
	if r.FinishedAt.Before(r.StartedAt) {
		return 0
	}
	return r.FinishedAt.Sub(r.StartedAt)
}

// Record is persisted after every run (successful or not) so `doctor` and
// operators can tell when the repository was last maintained.
type Record struct {
	Version       int
	Status        string
	Error         string
	Strategy      string
	StartedAt     time.Time
	FinishedAt    time.Time
	Before        ObjectStats
	After         ObjectStats
	FsckRan       bool
	FsckOK        bool
	LastSuccessAt time.Time
}

// RunService performs routine repository maintenance: pack refs, expire
// reflogs, repack loose objects (and delete pack files and indexes left
// without their counterpart), prune expired unreachable objects, optionally
// check connectivity, and compact the SQLite sidecar.
type RunService struct {
	repo    RepoMaintainer
	sidecar SidecarMaintainer
	clock   Clock
}

// NewRunService builds a RunService. sidecar may be nil when DBPath is never
// used.
func NewRunService(repo RepoMaintainer, sidecar SidecarMaintainer, clock Clock) *RunService {
	return &RunService{repo: repo, sidecar: sidecar, clock: clock}
}

// Run executes the maintenance routine under the exclusive repository lock.
// The result is returned even on failure so callers can report progress; the
// record file is written in both cases.
func (s *RunService) Run(ctx context.Context, repoPath string, opts RunOptions) (RunResult, error) {
	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return RunResult{}, err
	}
	if s.repo == nil || s.clock == nil {
		return RunResult{}, errors.New("maintenance: missing dependencies")
	}
	timeout := opts.LockTimeout
	if timeout <= 0 {
		timeout = DefaultLockTimeout
	}

	result := RunResult{RepoPath: absRepoPath, StartedAt: s.clock.Now()}
	lock, err := s.repo.LockExclusive(ctx, absRepoPath, timeout)
	if err != nil {
		// Nothing ran: do not overwrite the previous record.
		return result, fmt.Errorf("lock repository for maintenance: %w", err)
	}
	runErr := s.runLocked(ctx, absRepoPath, opts, &result)
	if unlockErr := lock.Unlock(); unlockErr != nil && runErr == nil {
		runErr = fmt.Errorf("unlock repository: %w", unlockErr)
	}

	// The sidecar is independent of git objects: compact it after releasing
	// the repository so writers are blocked as briefly as possible.
	if runErr == nil && strings.TrimSpace(opts.DBPath) != "" {
		runErr = s.maintainSidecar(ctx, strings.TrimSpace(opts.DBPath), &result)
	}

	result.FinishedAt = s.clock.Now()
	result.Status = RunOK
	if runErr != nil {
		result.Status = RunFailed
	}
	// Record even a canceled run: the record is how operators learn that
	// maintenance was interrupted.
	if err := s.writeRecord(context.WithoutCancel(ctx), absRepoPath, result, runErr); err != nil && runErr == nil {
		runErr = err
	}
	return result, runErr
}

func (s *RunService) runLocked(ctx context.Context, repoPath string, opts RunOptions, result *RunResult) error {
	before, err := s.repo.ObjectStats(ctx, repoPath)
	if err != nil {
		return fmt.Errorf("count objects: %w", err)
	}
	result.Before = before
	result.After = before

	if err := s.step(result, StepPackRefs, func() (string, error) {
		return "", s.repo.PackRefs(ctx, repoPath)
	}); err != nil {
		return err
	}
	// Expire reflogs before repacking (like git gc) so objects only kept
	// alive by expired entries are treated as unreachable in the same run.
	if err := s.step(result, StepReflogExpire, func() (string, error) {
		return "expire=" + ReflogExpire, s.repo.ExpireReflogs(ctx, repoPath, ReflogExpire)
	}); err != nil {
		return err
	}
	if err := s.step(result, StepRepack, func() (string, error) {
		strategy, err := s.repo.Repack(ctx, repoPath, opts.Full, UnreachableExpire)
		result.Strategy = strategy
		if err != nil {
			return strategy, err
		}
		// Neither git repack nor compaction deletes a pack file or an index
		// left without its counterpart: neither lists them.
		removed, err := s.repo.RemoveOrphanPacks(ctx, repoPath, OrphanPackExpire)
		result.OrphanPacksRemoved = removed
		return repackDetail(strategy, removed), err
	}); err != nil {
		return err
	}

	afterRepack, err := s.repo.ObjectStats(ctx, repoPath)
	if err != nil {
		return fmt.Errorf("count objects: %w", err)
	}
	result.After = afterRepack
	if afterRepack.LooseObjects == 0 {
		// `git prune` walks every reachable object; skip it when repack left
		// nothing loose to prune (the common case for geometric repacks).
		s.skip(result, StepPrune, "no loose objects left")
	} else {
		if err := s.step(result, StepPrune, func() (string, error) {
			return "expire=" + UnreachableExpire, s.repo.PruneLoose(ctx, repoPath, UnreachableExpire)
		}); err != nil {
			return err
		}
		afterPrune, err := s.repo.ObjectStats(ctx, repoPath)
		if err != nil {
			return fmt.Errorf("count objects: %w", err)
		}
		result.After = afterPrune
	}

	if !opts.Fsck {
		s.skip(result, StepFsck, "not requested")
		return nil
	}
	var report FsckReport
	if err := s.step(result, StepFsck, func() (string, error) {
		var err error
		report, err = s.repo.CheckConnectivity(ctx, repoPath)
		return "", err
	}); err != nil {
		return err
	}
	result.Fsck = &report
	if !report.OK {
		last := &result.Steps[len(result.Steps)-1]
		last.Status = StepFailed
		last.Detail = report.Output
		if report.Output != "" {
			return fmt.Errorf("%w: %s", ErrFsckFailed, report.Output)
		}
		return ErrFsckFailed
	}
	return nil
}

func (s *RunService) maintainSidecar(ctx context.Context, dbPath string, result *RunResult) error {
	if s.sidecar == nil {
		return errors.New("maintenance: sqlite maintainer not configured")
	}
	var report SidecarReport
	err := s.step(result, StepSidecar, func() (string, error) {
		var err error
		report, err = s.sidecar.Maintain(ctx, dbPath)
		if report.Skipped {
			return report.Reason, errSkipped
		}
		return dbPath, err
	})
	if report.Path == "" {
		report.Path = dbPath
	}
	result.Sidecar = &report
	return err
}

// repackDetail describes the repack step: the strategy, followed by the
// number of pack files and indexes left without their counterpart it
// deleted, if any.
func repackDetail(strategy string, orphans int) string {
	switch orphans {
	case 0:
		return strategy
	case 1:
		return strategy + "; removed 1 pack file or index left without its counterpart"
	default:
		return fmt.Sprintf("%s; removed %d pack files and indexes left without their counterpart", strategy, orphans)
	}
}

// errSkipped lets a step body mark itself as skipped without failing.
var errSkipped = errors.New("skipped")

// step runs fn and appends its outcome to result.Steps. It returns fn's error
// wrapped with the step name.
func (s *RunService) step(result *RunResult, name string, fn func() (string, error)) error {
	start := s.clock.Now()
	detail, err := fn()
	entry := StepResult{Name: name, Status: StepOK, Detail: detail, Duration: s.clock.Now().Sub(start)}
	if errors.Is(err, errSkipped) {
		entry.Status = StepSkipped
		err = nil
	} else if err != nil {
		entry.Status = StepFailed
		entry.Detail = err.Error()
	}
	if entry.Duration < 0 {
		entry.Duration = 0
	}
	result.Steps = append(result.Steps, entry)
	if err != nil {
		return fmt.Errorf("maintenance %s: %w", name, err)
	}
	return nil
}

func (s *RunService) skip(result *RunResult, name, reason string) {
	result.Steps = append(result.Steps, StepResult{Name: name, Status: StepSkipped, Detail: reason})
}

func (s *RunService) writeRecord(ctx context.Context, repoPath string, result RunResult, runErr error) error {
	record := Record{
		Version:    RecordVersion,
		Status:     result.Status,
		Strategy:   result.Strategy,
		StartedAt:  result.StartedAt,
		FinishedAt: result.FinishedAt,
		Before:     result.Before,
		After:      result.After,
	}
	if result.Fsck != nil {
		record.FsckRan = true
		record.FsckOK = result.Fsck.OK
	}
	if runErr != nil {
		record.Error = runErr.Error()
		// Keep the last success visible after a failed run.
		if previous, ok, err := s.repo.ReadRecord(ctx, repoPath); err == nil && ok {
			record.LastSuccessAt = previous.LastSuccessAt
		}
	} else {
		record.LastSuccessAt = result.FinishedAt
	}
	if err := s.repo.WriteRecord(ctx, repoPath, record); err != nil {
		return fmt.Errorf("write maintenance record: %w", err)
	}
	return nil
}
