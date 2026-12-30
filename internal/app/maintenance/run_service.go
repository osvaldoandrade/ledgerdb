package maintenance

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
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
	// Status is domain.MaintenanceOK or domain.MaintenanceFailed; empty when
	// the lock was not taken.
	Status string
	// Strategy is the repack strategy git used (see Repacker.Repack).
	Strategy   string
	StartedAt  time.Time
	FinishedAt time.Time
	// Before and After are the object counts before the first step and after
	// the last count that succeeded.
	Before domain.ObjectStats
	After  domain.ObjectStats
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

// RunService performs routine repository maintenance: pack refs, expire
// reflogs, repack loose objects (and delete pack files and indexes left
// without their counterpart), prune expired unreachable objects, optionally
// check connectivity, and compact the SQLite sidecar. Every run that took
// the lock leaves a domain.MaintenanceRecord.
//
// Invariants: the repository ports are bound to repoPath too; the
// composition root builds them from the path the driver resolved. They are
// all nil or none is: one adapter (RunPorts.Repo) fills them.
// Concurrency: the fields are set by NewRunService and never change. Runs on
// one repository exclude each other and every LedgerDB writer through the
// exclusive repository lock; runs on different repositories are independent.
// Why a field per port of the repository: each step declares, next to its
// code, the small port it calls, and its field has that type, so the
// compiler keeps a step from calling the git plumbing of another.
type RunService struct {
	repoPath string
	locker   RepoLocker
	counter  ObjectCounter
	refs     RefPacker
	reflogs  ReflogExpirer
	packs    Repacker
	loose    LoosePruner
	checker  ConnectivityChecker
	records  RecordStore
	sidecar  SidecarMaintainer
	clock    chain.Clock
}

// NewRunService builds a RunService bound to the repository at repoPath,
// over ports whose repository port, which serves every step, is bound to the
// same repository. A blank repoPath is kept as it is and refused by Run.
// ports.Sidecar may be nil (see RunPorts); Run fails without ports.Repo or
// ports.Clock.
func NewRunService(repoPath string, ports RunPorts) *RunService {
	repo := ports.Repo
	return &RunService{
		repoPath: repoPath,
		locker:   repo,
		counter:  repo,
		refs:     repo,
		reflogs:  repo,
		packs:    repo,
		loose:    repo,
		checker:  repo,
		records:  repo,
		sidecar:  ports.Sidecar,
		clock:    ports.Clock,
	}
}

// RepoLocker keeps the writers of its repository out while the git steps of
// a run rewrite the object database: what Run calls before the first step.
type RepoLocker interface {
	// LockExclusive blocks the LedgerDB writers of the repository (and its
	// readers in this process) until Unlock is called. It fails with an
	// error that wraps domain.ErrRepoBusy when the lock is not taken before
	// timeout.
	LockExclusive(ctx context.Context, timeout time.Duration) (Unlocker, error)
}

// Unlocker releases a lock returned by RepoLocker.LockExclusive.
type Unlocker interface {
	Unlock() error
}

// Run maintains the repository the service is bound to under the exclusive
// repository lock and then, when opts.DBPath is not blank, compacts the
// sidecar at that path.
//
// Requires: the bound path is not blank; the service has its repository
// port and clock.
// Guarantees: the result names the bound path and is returned also on
// failure, with the steps run so far, so callers can report progress. Once
// the lock is taken it is released (see runLocked), and a record is written
// even after a failure or a cancellation (with a context that is not
// cancelled: the record is how operators learn that maintenance was
// interrupted).
// Errors: domain.ErrRepoPathRequired for a blank bound path, then an error
// for a service without its repository port or clock (no composition root
// builds a run without its ports: the characterization tests pin this
// error), each with a zero result; the locker's error, wrapped (it wraps
// domain.ErrRepoBusy on timeout), with only the path and start time, and no
// record; otherwise the first failure among the git steps (ErrFsckFailed
// among them) and the unlock, both when both failed (see runLocked), the
// sidecar (see maintainSidecar) and the record, each wrapping its cause and
// naming the failed step. A record that cannot be written after a clean run
// leaves the result's status "ok"; the characterization tests pin it.
// Concurrency: see RunService.
// Why the sidecar runs after the unlock: it is independent of git objects,
// so writers are blocked only as long as git needs.
// Why the record is written after the unlock, outside the lock: it says how
// the whole run ended, the unlock and the sidecar step included, and names
// the time they ended (the characterization tests pin its content and the
// order of the port calls). Two runs that overlap that far each replace the
// record whole, the later write last.
//
// Time: O(1) here, plus the git commands, which walk every object | Space:
// O(1).
func (s *RunService) Run(ctx context.Context, opts RunOptions) (RunResult, error) {
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return RunResult{}, err
	}
	if s.locker == nil || s.clock == nil {
		return RunResult{}, errors.New("maintenance: missing dependencies")
	}
	timeout := opts.LockTimeout
	if timeout <= 0 {
		timeout = DefaultLockTimeout
	}

	result := RunResult{RepoPath: s.repoPath, StartedAt: s.clock.Now()}
	lock, err := s.locker.LockExclusive(ctx, timeout)
	if err != nil {
		// Nothing ran: keep the previous record.
		return result, fmt.Errorf("lock repository for maintenance: %w", err)
	}
	runErr := s.runLocked(ctx, lock, opts, &result)
	if dbPath := strings.TrimSpace(opts.DBPath); runErr == nil && dbPath != "" {
		runErr = s.maintainSidecar(ctx, dbPath, &result)
	}

	result.FinishedAt = s.clock.Now()
	result.Status = domain.MaintenanceOK
	if runErr != nil {
		result.Status = domain.MaintenanceFailed
	}
	if err := s.writeRecord(context.WithoutCancel(ctx), result, runErr); err != nil && runErr == nil {
		runErr = err
	}
	return result, runErr
}

// RefPacker is what the pack-refs step calls.
type RefPacker interface {
	// PackRefs moves loose refs into packed-refs.
	PackRefs(ctx context.Context) error
}

// ReflogExpirer is what the reflog-expire step calls.
type ReflogExpirer interface {
	// ExpireReflogs drops the reflog entries older than expire (a git date).
	ExpireReflogs(ctx context.Context, expire string) error
}

// runLocked runs the git steps in order under lock, stopping at the first
// failure, and releases lock: count the objects, pack refs, expire reflogs,
// repack, count again, prune, fsck. It fills result as it goes.
//
// Requires: lock is the exclusive repository lock, held.
// Guarantees: lock is released when runLocked returns, also when a step
// panics (the panic goes on to the caller). result.Before and result.After
// hold the counts that succeeded; result.Steps ends with the step that
// failed, if one did.
// Errors: ErrFsckFailed (see fsck); otherwise the error of a count, of a
// step or of the unlock, each wrapping its cause and naming what failed.
// When a step failed and the unlock failed too, both errors are returned,
// joined (errors.Join: the step's text, a line break, the unlock's), and
// errors.Is matches either cause: a lock left behind keeps every writer
// out, so its error is not dropped for the step's.
// Concurrency: called by Run only; the steps run under the lock.
// Why the unlock is deferred: no return path, and no panic, can leave the
// repository locked.
//
// Time: O(1) here, plus the git commands | Space: O(1).
func (s *RunService) runLocked(ctx context.Context, lock Unlocker, opts RunOptions, result *RunResult) (err error) {
	defer func() {
		if unlockErr := lock.Unlock(); unlockErr != nil {
			err = errors.Join(err, fmt.Errorf("unlock repository: %w", unlockErr))
		}
	}()
	if err := s.countObjects(ctx, result); err != nil {
		return err
	}
	result.Before = result.After

	steps := [...]struct {
		name string
		run  func() (string, error)
	}{
		{StepPackRefs, func() (string, error) { return "", s.refs.PackRefs(ctx) }},
		// Expire reflogs before repacking (like git gc), so objects only kept
		// alive by expired entries count as unreachable in the same run.
		{StepReflogExpire, func() (string, error) {
			return "expire=" + ReflogExpire, s.reflogs.ExpireReflogs(ctx, ReflogExpire)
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

// ObjectCounter is what a run counts the object database with, before the
// first step and after the steps that change it.
//
// Requires: an implementation only reads, and passes over a file that goes
// away while it lists: it is safe beside any other operation on the
// repository, with or without the exclusive lock. A run calls it under the
// lock, where nothing else writes and the counts are exact; without the
// lock they are a snapshot that a concurrent write or repack may have
// passed, which is enough to decide whether maintenance is due.
type ObjectCounter interface {
	// ObjectStats counts the loose objects and pack files on disk.
	ObjectStats(ctx context.Context) (domain.ObjectStats, error)
}

// countObjects stores the current object counts in result.After, which a
// failure leaves as it was. Counting belongs to no step: its time is in no
// step's duration.
//
// Requires: the exclusive repository lock is held.
// Errors: the port's error, wrapped.
//
// Time: O(1) here, plus the port's walk of the object directory | Space:
// O(1).
func (s *RunService) countObjects(ctx context.Context, result *RunResult) error {
	stats, err := s.counter.ObjectStats(ctx)
	if err != nil {
		return fmt.Errorf("count objects: %w", err)
	}
	result.After = stats
	return nil
}

// Repacker is what the repack step calls.
type Repacker interface {
	// Repack packs loose objects and returns the strategy it chose, which it
	// names also when git fails to repack. full asks for a single pack of
	// everything reachable (expensive); otherwise the repack is incremental.
	// Unreachable objects younger than unreachableExpire are kept.
	Repack(ctx context.Context, full bool, unreachableExpire string) (string, error)
	// RemoveOrphanPacks deletes the pack files that have no index and the
	// indexes that have no pack file, last modified more than minAge ago,
	// with the companion files of their pack, and returns how many pack files
	// and indexes it deleted. No reader uses one without the other; a
	// deletion that removed only one of them (another process had the other
	// open) left them behind.
	RemoveOrphanPacks(ctx context.Context, minAge time.Duration) (int, error)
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
	strategy, err := s.packs.Repack(ctx, full, UnreachableExpire)
	result.Strategy = strategy
	if err != nil {
		return strategy, err
	}
	removed, err := s.packs.RemoveOrphanPacks(ctx, OrphanPackExpire)
	result.OrphanPacksRemoved = removed
	switch removed {
	case 0:
		return strategy, err
	case 1:
		return strategy + "; removed 1 pack file or index left without its counterpart", err
	}
	return fmt.Sprintf("%s; removed %d pack files and indexes left without their counterpart", strategy, removed), err
}

// LoosePruner is what the prune step calls.
type LoosePruner interface {
	// PruneLoose deletes the unreachable loose objects older than expire.
	PruneLoose(ctx context.Context, expire string) error
}

// prune is the prune step: it deletes the unreachable loose objects older
// than UnreachableExpire and counts the objects again.
//
// Requires: the exclusive repository lock is held; result.After is the count
// taken after the repack.
// Errors: those of step and of countObjects.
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
		return "expire=" + UnreachableExpire, s.loose.PruneLoose(ctx, UnreachableExpire)
	}); err != nil {
		return err
	}
	return s.countObjects(ctx, result)
}

// ConnectivityChecker is what the fsck step calls.
type ConnectivityChecker interface {
	// CheckConnectivity runs a connectivity-only fsck. Problems come in the
	// report (OK false); an error means the check could not run.
	CheckConnectivity(ctx context.Context) (FsckReport, error)
}

// fsck is the fsck step, run when requested: it checks connectivity, keeps
// the report in result.Fsck, and turns the problems it reports into a failed
// step whose detail is git's output.
//
// Requires: the exclusive repository lock is held.
// Errors: that of step when the check could not run; ErrFsckFailed itself
// when it found problems and git printed nothing, else ErrFsckFailed
// followed by git's output.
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
		report, err = s.checker.CheckConnectivity(ctx)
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
// Errors: an error of its own, and no step, when the service has no
// maintainer (no composition root builds one without: the characterization
// tests pin this error); that of step otherwise. A maintainer that reports
// a skip has its error dropped; the characterization tests pin it.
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
// Errors: fn's error, wrapped with the name of the step; nil when the step
// is ok or skipped.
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
func (s *RunService) skip(result *RunResult, name, reason string) {
	result.Steps = append(result.Steps, StepResult{Name: name, Status: StepSkipped, Detail: reason})
}

// RecordStore keeps the record of the last run, which Run writes when it
// ends and `doctor` reads.
type RecordStore interface {
	// ReadRecord returns the last maintenance record; ok is false when
	// maintenance never ran.
	ReadRecord(ctx context.Context) (domain.MaintenanceRecord, bool, error)
	// WriteRecord replaces the maintenance record atomically.
	WriteRecord(ctx context.Context, record domain.MaintenanceRecord) error
}

// writeRecord persists the record of the run described by result and
// runErr. After a failed run it reads the previous record to carry its last
// success over; a previous record that cannot be read counts as none.
//
// Errors: the error of RecordStore.WriteRecord, wrapped.
// Concurrency: called by Run with a context that is not cancelled, after the
// lock is released; the port replaces the file atomically, so a reader
// (doctor) sees the old record or the new one.
//
// Time: O(1) here, plus reading and writing the record file | Space: O(1).
func (s *RunService) writeRecord(ctx context.Context, result RunResult, runErr error) error {
	record := domain.MaintenanceRecord{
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
		if previous, ok, err := s.records.ReadRecord(ctx); err == nil && ok {
			record.LastSuccessAt = previous.LastSuccessAt
		}
	}
	if err := s.records.WriteRecord(ctx, record); err != nil {
		return fmt.Errorf("write maintenance record: %w", err)
	}
	return nil
}
