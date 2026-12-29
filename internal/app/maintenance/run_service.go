package maintenance

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Parameters of the maintenance run. They are handed to git, printed by
// `maintenance run --help` or stored in the record, so they never change.
const (
	// DefaultLockTimeout bounds how long `maintenance run` waits for
	// in-flight writers to release the repository before giving up with
	// domain.ErrRepoBusy.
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

// Step statuses of StepResult.Status.
const (
	StepOK      = "ok"
	StepSkipped = "skipped"
	StepFailed  = "failed"
)

// Run statuses of RunResult.Status and Record.Status.
const (
	RunOK     = "ok"
	RunFailed = "failed"
)

// RunOptions configures one maintenance run.
type RunOptions struct {
	// Full repacks everything into one pack (plus a cruft pack for recent
	// unreachable objects) instead of the cheap incremental repack.
	Full bool
	// Fsck runs a connectivity check after repacking.
	Fsck bool
	// DBPath, when not blank, also checkpoints and optimizes the SQLite
	// sidecar at that path.
	DBPath string
	// LockTimeout bounds the wait for the exclusive repository lock
	// (DefaultLockTimeout when zero or negative).
	LockTimeout time.Duration
}

// ObjectStats describes the object database on disk. The git adapter
// converts the struct of its record file to this one, so the fields keep
// their names, types and order.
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
	// Name is one of the Step* names.
	Name string
	// Status is StepOK, StepSkipped or StepFailed.
	Status string
	// Detail says what the step did, why it was skipped, or the text of its
	// error.
	Detail string
	// Duration is the time the step took; zero for a skipped step that did
	// not run, never negative.
	Duration time.Duration
}

// FsckReport is the outcome of the connectivity check.
type FsckReport struct {
	OK bool
	// Output is git's output, which names the problems when OK is false.
	Output string
}

// SidecarReport is the outcome of the SQLite sidecar maintenance.
type SidecarReport struct {
	Path string
	// Skipped reports that the sidecar was left alone, Reason why (a
	// database that does not exist).
	Skipped bool
	Reason  string
	// WAL checkpoint result: Busy is 1 when readers prevented a complete
	// checkpoint; LogFrames is -1 when the database is not in WAL mode. A
	// complete TRUNCATE checkpoint resets the log, so both counts read 0.
	Busy               int64
	LogFrames          int64
	CheckpointedFrames int64
	// Optimized reports that the query planner statistics were refreshed.
	Optimized bool
}

// RunResult is the outcome of RunService.Run.
type RunResult struct {
	// RepoPath is the repository the service is bound to, which the driver
	// resolved to an absolute path.
	RepoPath string
	// Status is RunOK or RunFailed; empty when the lock was not taken.
	Status string
	// Strategy is the repack strategy git used (see RepoMaintainer.Repack).
	Strategy   string
	StartedAt  time.Time
	FinishedAt time.Time
	// Before and After are the object counts before the first step and after
	// the last count that succeeded.
	Before ObjectStats
	After  ObjectStats
	// Steps are the steps that ran or were skipped, in order; after a
	// failure, the failed step is the last one.
	Steps []StepResult
	// Fsck is the connectivity report, nil when the check did not run.
	Fsck *FsckReport
	// Sidecar is the sidecar report, nil when the sidecar step did not run.
	Sidecar *SidecarReport
	// OrphanPacksRemoved counts the pack files and indexes left without
	// their counterpart that the repack step deleted.
	OrphanPacksRemoved int
}

// Duration is the wall time of the run: zero for a run that did not finish
// and when the clock stepped back.
func (r RunResult) Duration() time.Duration {
	return max(r.FinishedAt.Sub(r.StartedAt), 0)
}

// Record is persisted after every run, successful or not, so that `doctor`
// and operators can tell when the repository was last maintained.
type Record struct {
	// Version is RecordVersion when this release wrote it.
	Version int
	// Status is RunOK or RunFailed.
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

// RunService performs routine repository maintenance: pack refs, expire
// reflogs, repack loose objects (and delete pack files and indexes left
// without their counterpart), prune expired unreachable objects, optionally
// check connectivity, and compact the SQLite sidecar. Every run that took
// the lock leaves a Record.
//
// Invariants: the repository port is bound to repoPath too; the composition
// root builds both from the path the driver resolved.
// Concurrency: the fields are set by NewRunService and never change. Runs on
// one repository exclude each other and every LedgerDB writer through the
// exclusive repository lock; runs on different repositories are independent.
type RunService struct {
	repoPath string
	repo     RepoMaintainer
	sidecar  SidecarMaintainer
	clock    Clock
}

// NewRunService builds a RunService bound to the repository at repoPath,
// over a repository port bound to the same repository. A blank repoPath is
// kept as it is and refused by Run. sidecar may be nil when RunOptions.DBPath
// is never set; Run fails without repo or clock.
func NewRunService(repoPath string, repo RepoMaintainer, sidecar SidecarMaintainer, clock Clock) *RunService {
	return &RunService{repoPath: repoPath, repo: repo, sidecar: sidecar, clock: clock}
}

// Run maintains the repository the service is bound to under the exclusive
// repository lock and then, when opts.DBPath is not blank, compacts the
// sidecar at that path.
//
// Requires: the bound path is not blank; the service has its repository
// port and clock.
// Guarantees: the result names the bound path and is returned also on
// failure, with the steps run so far, so callers can report progress. Once
// the lock is taken it is released, and a Record is written even after a
// failure or a cancellation (with a context that is not cancelled: the
// record is how operators learn that maintenance was interrupted).
// Errors: domain.ErrRepoPathRequired for a blank bound path, then
// "maintenance: missing dependencies", each with a zero result; "lock
// repository for maintenance: <cause>" (the cause wraps domain.ErrRepoBusy
// on timeout) with only the path and start time, and no record; otherwise
// the first failure among the git steps (see runLocked), the unlock
// ("unlock repository: <cause>"), the sidecar (see maintainSidecar) and the
// record ("write maintenance record: <cause>"), each wrapping its cause. A
// record that cannot be written after a clean run leaves the result's status
// "ok"; the characterization tests pin it.
// Concurrency: see RunService.
// Why the sidecar runs after the unlock: it is independent of git objects,
// so writers are blocked only as long as git needs.
//
// Time: O(1) here, plus the git commands, which walk every object | Space:
// O(1).
func (s *RunService) Run(ctx context.Context, opts RunOptions) (RunResult, error) {
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return RunResult{}, err
	}
	if s.repo == nil || s.clock == nil {
		return RunResult{}, errors.New("maintenance: missing dependencies")
	}
	timeout := opts.LockTimeout
	if timeout <= 0 {
		timeout = DefaultLockTimeout
	}

	result := RunResult{RepoPath: s.repoPath, StartedAt: s.clock.Now()}
	lock, err := s.repo.LockExclusive(ctx, timeout)
	if err != nil {
		// Nothing ran: keep the previous record.
		return result, fmt.Errorf("lock repository for maintenance: %w", err)
	}
	runErr := s.runLocked(ctx, opts, &result)
	if unlockErr := lock.Unlock(); unlockErr != nil && runErr == nil {
		runErr = fmt.Errorf("unlock repository: %w", unlockErr)
	}
	if dbPath := strings.TrimSpace(opts.DBPath); runErr == nil && dbPath != "" {
		runErr = s.maintainSidecar(ctx, dbPath, &result)
	}

	result.FinishedAt = s.clock.Now()
	result.Status = RunOK
	if runErr != nil {
		result.Status = RunFailed
	}
	if err := s.writeRecord(context.WithoutCancel(ctx), result, runErr); err != nil && runErr == nil {
		runErr = err
	}
	return result, runErr
}

// runLocked runs the git steps in order, stopping at the first failure:
// count the objects, pack refs, expire reflogs, repack, count again, prune,
// fsck. It fills result as it goes.
//
// Requires: the exclusive repository lock is held.
// Guarantees: result.Before and result.After hold the counts that
// succeeded; result.Steps ends with the step that failed, if one did.
// Errors: "count objects: <cause>", "maintenance <step>: <cause>" or
// ErrFsckFailed (see fsck), each wrapping its cause.
// Concurrency: called by Run only, under the lock.
//
// Time: O(1) here, plus the git commands | Space: O(1).
func (s *RunService) runLocked(ctx context.Context, opts RunOptions, result *RunResult) error {
	if err := s.countObjects(ctx, result); err != nil {
		return err
	}
	result.Before = result.After

	steps := [...]struct {
		name string
		run  func() (string, error)
	}{
		{StepPackRefs, func() (string, error) { return "", s.repo.PackRefs(ctx) }},
		// Expire reflogs before repacking (like git gc), so objects only kept
		// alive by expired entries count as unreachable in the same run.
		{StepReflogExpire, func() (string, error) {
			return "expire=" + ReflogExpire, s.repo.ExpireReflogs(ctx, ReflogExpire)
		}},
		{StepRepack, func() (string, error) { return s.repack(ctx, opts.Full, result) }},
	}
	for _, st := range steps {
		if err := s.step(result, st.name, st.run); err != nil {
			return err
		}
	}
	if err := s.countObjects(ctx, result); err != nil {
		return err
	}
	if err := s.prune(ctx, result); err != nil {
		return err
	}
	return s.fsck(ctx, opts.Fsck, result)
}

// countObjects stores the current object counts in result.After, which a
// failure leaves as it was. Counting belongs to no step: its time is in no
// step's duration.
//
// Requires: the exclusive repository lock is held.
// Errors: "count objects: <cause>", wrapping the port's error.
//
// Time: O(1) here, plus the port's walk of the object directory | Space:
// O(1).
func (s *RunService) countObjects(ctx context.Context, result *RunResult) error {
	stats, err := s.repo.ObjectStats(ctx)
	if err != nil {
		return fmt.Errorf("count objects: %w", err)
	}
	result.After = stats
	return nil
}

// repack is the body of the repack step: it repacks, deletes the pack files
// and indexes left without their counterpart, and returns the step's detail,
// the strategy followed by what it deleted. result gets the strategy and the
// count of deleted files even when a call fails.
//
// Requires: the exclusive repository lock is held.
// Errors: the port's error as it is; step wraps it.
// Why the orphans are deleted here: neither git repack nor compaction
// deletes a pack file or an index left without its counterpart, since
// neither lists them; and a failed repack leaves the pack directory alone.
//
// Time: O(1) here, plus git's repack of every object (all of them when full,
// the loose ones and the small packs otherwise) | Space: O(1).
func (s *RunService) repack(ctx context.Context, full bool, result *RunResult) (string, error) {
	strategy, err := s.repo.Repack(ctx, full, UnreachableExpire)
	result.Strategy = strategy
	if err != nil {
		return strategy, err
	}
	removed, err := s.repo.RemoveOrphanPacks(ctx, OrphanPackExpire)
	result.OrphanPacksRemoved = removed
	switch removed {
	case 0:
		return strategy, err
	case 1:
		return strategy + "; removed 1 pack file or index left without its counterpart", err
	}
	return fmt.Sprintf("%s; removed %d pack files and indexes left without their counterpart", strategy, removed), err
}

// prune is the prune step: it deletes the unreachable loose objects older
// than UnreachableExpire and counts the objects again.
//
// Requires: the exclusive repository lock is held; result.After is the count
// taken after the repack.
// Errors: "maintenance prune: <cause>" or "count objects: <cause>".
// Why it may be skipped: `git prune` walks every reachable object, which is
// wasted when the repack left nothing loose (the common case for geometric
// repacks).
//
// Time: O(1) here, plus git's walk of every reachable object | Space: O(1).
func (s *RunService) prune(ctx context.Context, result *RunResult) error {
	if result.After.LooseObjects == 0 {
		s.skip(result, StepPrune, "no loose objects left")
		return nil
	}
	if err := s.step(result, StepPrune, func() (string, error) {
		return "expire=" + UnreachableExpire, s.repo.PruneLoose(ctx, UnreachableExpire)
	}); err != nil {
		return err
	}
	return s.countObjects(ctx, result)
}

// fsck is the fsck step, run when requested: it checks connectivity, keeps
// the report in result.Fsck, and turns the problems it reports into a failed
// step whose detail is git's output.
//
// Requires: the exclusive repository lock is held.
// Errors: "maintenance fsck: <cause>" when the check could not run;
// ErrFsckFailed itself when it found problems and git printed nothing, else
// ErrFsckFailed followed by git's output.
//
// Time: O(1) here, plus git's walk of every reachable object | Space: O(1).
func (s *RunService) fsck(ctx context.Context, requested bool, result *RunResult) error {
	if !requested {
		s.skip(result, StepFsck, "not requested")
		return nil
	}
	var report FsckReport
	if err := s.step(result, StepFsck, func() (string, error) {
		var err error
		report, err = s.repo.CheckConnectivity(ctx)
		return "", err
	}); err != nil {
		return err
	}
	result.Fsck = &report
	if report.OK {
		return nil
	}
	last := &result.Steps[len(result.Steps)-1]
	last.Status, last.Detail = StepFailed, report.Output
	if report.Output == "" {
		return ErrFsckFailed
	}
	return fmt.Errorf("%w: %s", ErrFsckFailed, report.Output)
}

// maintainSidecar is the sidecar step: it maintains the database at dbPath
// and stores the report, whose path is dbPath when the maintainer left it
// empty.
//
// Requires: dbPath is trimmed and not blank.
// Errors: "maintenance: sqlite maintainer not configured", and no step, when
// the service has no maintainer; "maintenance sqlite: <cause>" otherwise. A
// maintainer that answers "skipped" has its error dropped; the
// characterization tests pin it.
// Concurrency: Run calls it after releasing the repository lock; SQLite's
// own locking orders it with an index sync.
//
// Time: O(1) here, plus the checkpoint of the write-ahead log | Space: O(1).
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

// errSkipped is what a step body returns to be recorded as skipped, with its
// detail as the reason, instead of failed. It lets the sidecar step, which
// learns that it has nothing to do only after asking the maintainer, keep
// the timing of step.
var errSkipped = errors.New("skipped")

// step runs fn as the step called name and appends its outcome to
// result.Steps: ok with fn's detail, skipped when fn returns errSkipped (the
// detail is then the reason), or failed with the error's text as detail. The
// duration is the clock's distance across fn, never negative, so a clock
// that steps back reads as zero.
//
// Errors: fn's error wrapped as "maintenance <name>: <cause>"; nil when the
// step is ok or skipped.
// Concurrency: runs on Run's goroutine; result belongs to that run alone.
//
// Time: O(1) amortized, plus fn | Space: O(1) amortized.
func (s *RunService) step(result *RunResult, name string, fn func() (string, error)) error {
	start := s.clock.Now()
	detail, err := fn()
	entry := StepResult{Name: name, Status: StepOK, Detail: detail, Duration: max(s.clock.Now().Sub(start), 0)}
	switch {
	case errors.Is(err, errSkipped):
		entry.Status, err = StepSkipped, nil
	case err != nil:
		entry.Status, entry.Detail = StepFailed, err.Error()
	}
	result.Steps = append(result.Steps, entry)
	if err != nil {
		return fmt.Errorf("maintenance %s: %w", name, err)
	}
	return nil
}

// skip appends a step that did not run, with reason as its detail and no
// duration. Concurrency: as step.
//
// Time: O(1) amortized | Space: O(1) amortized.
func (s *RunService) skip(result *RunResult, name, reason string) {
	result.Steps = append(result.Steps, StepResult{Name: name, Status: StepSkipped, Detail: reason})
}

// writeRecord persists the record of the run described by result and
// runErr. After a failed run it reads the previous record to carry its last
// success over; a previous record that cannot be read counts as none.
//
// Errors: "write maintenance record: <cause>", wrapping the port's error.
// Concurrency: called by Run with a context that is not cancelled, after the
// lock is released; the port replaces the file atomically, so a reader
// (doctor) sees the old record or the new one.
//
// Time: O(1) here, plus reading and writing the record file | Space: O(1).
func (s *RunService) writeRecord(ctx context.Context, result RunResult, runErr error) error {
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
		record.FsckRan, record.FsckOK = true, result.Fsck.OK
	}
	if runErr == nil {
		record.LastSuccessAt = result.FinishedAt
	} else {
		record.Error = runErr.Error()
		if previous, ok, err := s.repo.ReadRecord(ctx); err == nil && ok {
			record.LastSuccessAt = previous.LastSuccessAt
		}
	}
	if err := s.repo.WriteRecord(ctx, record); err != nil {
		return fmt.Errorf("write maintenance record: %w", err)
	}
	return nil
}
