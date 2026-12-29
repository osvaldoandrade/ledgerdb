package maintenance

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// runTestClock is a chain.Clock that moves one second forward on every
// reading, from the zero time, so every step and every run lasts a positive
// time. These tests check only that durations are positive; the
// characterization tests, which pin their values, use fakeClock, moved by
// the cost of each port call instead. Not safe for concurrent use.
type runTestClock struct {
	now time.Time
}

// Now advances the clock by one second and returns the new time.
func (c *runTestClock) Now() time.Time {
	c.now = c.now.Add(time.Second)
	return c.now
}

// fakeRunUnlocker is the Unlocker of a fakeRunMaintainer: it logs "unlock"
// and clears the lock flag; it never fails.
type fakeRunUnlocker struct {
	m *fakeRunMaintainer
}

// Unlock logs the call and releases the maintainer's lock.
func (u fakeRunUnlocker) Unlock() error {
	u.m.calls = append(u.m.calls, "unlock")
	u.m.locked = false
	return nil
}

// fakeRunMaintainer records the order of calls and serves scripted stats.
// It differs from charMaintainer in what it checks rather than what it
// records: a git call made without the lock adds "UNLOCKED:<call>" to the
// log, and a call given an expiry other than the package's constant fails,
// so a test that compares the log also proves the lock discipline and the
// expiries. Like the git adapter's, it stands for a maintainer bound to the
// repository of the service, so no call names one. Not safe for concurrent
// use; RunService calls it from one goroutine.
type fakeRunMaintainer struct {
	calls      []string
	locked     bool
	lockErr    error
	repackErr  error
	full       bool
	stats      []domain.ObjectStats
	statsCalls int
	fsck       FsckReport
	previous   *domain.MaintenanceRecord
	written    *domain.MaintenanceRecord
	orphans    int
	orphansErr error
}

// requireLock logs name and, when the repository is not locked, the marker
// "UNLOCKED:"+name, which makes every comparison of the log fail.
func (f *fakeRunMaintainer) requireLock(name string) {
	f.calls = append(f.calls, name)
	if !f.locked {
		f.calls = append(f.calls, "UNLOCKED:"+name)
	}
}

// LockExclusive logs "lock" and locks the repository, unless lockErr fails
// it.
func (f *fakeRunMaintainer) LockExclusive(context.Context, time.Duration) (Unlocker, error) {
	f.calls = append(f.calls, "lock")
	if f.lockErr != nil {
		return nil, f.lockErr
	}
	f.locked = true
	return fakeRunUnlocker{m: f}, nil
}

// ObjectStats checks the lock and returns the scripted counts in turn, the
// last one again once they run out.
//
// Requires: stats is not empty; a count without one panics, and only a run
// that stops before counting may leave it empty.
func (f *fakeRunMaintainer) ObjectStats(context.Context) (domain.ObjectStats, error) {
	f.requireLock("stats")
	idx := f.statsCalls
	f.statsCalls++
	if idx >= len(f.stats) {
		idx = len(f.stats) - 1
	}
	return f.stats[idx], nil
}

// PackRefs checks the lock and succeeds.
func (f *fakeRunMaintainer) PackRefs(context.Context) error {
	f.requireLock(StepPackRefs)
	return nil
}

// ExpireReflogs checks the lock and fails unless expire is ReflogExpire.
func (f *fakeRunMaintainer) ExpireReflogs(_ context.Context, expire string) error {
	f.requireLock(StepReflogExpire)
	if expire != ReflogExpire {
		return errors.New("unexpected reflog expiry " + expire)
	}
	return nil
}

// Repack checks the lock, records whether the repack is full, fails unless
// unreachable is UnreachableExpire, and then fails with repackErr or names
// the strategy git would choose: "full-cruft" for a full repack,
// "geometric" otherwise. Unlike the git adapter it names no strategy when it
// fails; no test here reads one after a failure.
func (f *fakeRunMaintainer) Repack(_ context.Context, full bool, unreachable string) (string, error) {
	f.requireLock(StepRepack)
	f.full = full
	if unreachable != UnreachableExpire {
		return "", errors.New("unexpected unreachable expiry " + unreachable)
	}
	if f.repackErr != nil {
		return "", f.repackErr
	}
	if full {
		return "full-cruft", nil
	}
	return "geometric", nil
}

// RemoveOrphanPacks checks the lock under the name "orphans" (the removal
// belongs to the repack step and has no step name of its own), fails unless
// minAge is OrphanPackExpire, and returns the scripted count with
// orphansErr.
func (f *fakeRunMaintainer) RemoveOrphanPacks(_ context.Context, minAge time.Duration) (int, error) {
	f.requireLock("orphans")
	if minAge != OrphanPackExpire {
		return 0, fmt.Errorf("unexpected orphan pack expiry %v", minAge)
	}
	return f.orphans, f.orphansErr
}

// PruneLoose checks the lock and fails unless expire is UnreachableExpire.
func (f *fakeRunMaintainer) PruneLoose(_ context.Context, expire string) error {
	f.requireLock(StepPrune)
	if expire != UnreachableExpire {
		return errors.New("unexpected prune expiry " + expire)
	}
	return nil
}

// CheckConnectivity checks the lock and returns the scripted report.
func (f *fakeRunMaintainer) CheckConnectivity(context.Context) (FsckReport, error) {
	f.requireLock(StepFsck)
	return f.fsck, nil
}

// ReadRecord returns the previous record, when a test set one. It is not
// logged: these tests do not order it.
func (f *fakeRunMaintainer) ReadRecord(context.Context) (domain.MaintenanceRecord, bool, error) {
	if f.previous == nil {
		return domain.MaintenanceRecord{}, false, nil
	}
	return *f.previous, true, nil
}

// WriteRecord logs "record" and keeps a copy of record; it never fails.
func (f *fakeRunMaintainer) WriteRecord(_ context.Context, record domain.MaintenanceRecord) error {
	f.calls = append(f.calls, "record")
	f.written = &record
	return nil
}

// fakeRunSidecar is a SidecarMaintainer that records the database path it
// was given and returns the scripted report, without an error. With m set
// it also logs "sqlite" in the maintainer's log, followed by
// "LOCKED:sqlite" while the repository lock is still held.
type fakeRunSidecar struct {
	m      *fakeRunMaintainer
	report SidecarReport
	path   string
}

// Maintain records dbPath, logs the call when it shares a log, and returns
// the scripted report.
func (f *fakeRunSidecar) Maintain(_ context.Context, dbPath string) (SidecarReport, error) {
	f.path = dbPath
	if f.m != nil {
		f.m.calls = append(f.m.calls, "sqlite")
		if f.m.locked {
			f.m.calls = append(f.m.calls, "LOCKED:sqlite")
		}
	}
	return f.report, nil
}

// runStepNames renders steps as "name=status". It leaves the detail out,
// unlike charSteps: these tests pin the order and the outcome of the steps
// and leave their texts to the characterization tests.
//
// Time: O(n) | Space: O(n), where n is len(steps).
func runStepNames(steps []StepResult) []string {
	names := make([]string, 0, len(steps))
	for _, step := range steps {
		names = append(names, step.Name+"="+step.Status)
	}
	return names
}

// TestRunServiceHappyPathSkipsPruneWhenNothingLoose checks a default run on
// a repository that the repack leaves without loose objects: every git call
// runs under the lock and in order, prune and fsck are skipped, the strategy
// is incremental, the counts before and after are kept, the record of the
// success carries the end of the run, and the run lasts a positive time.
func TestRunServiceHappyPathSkipsPruneWhenNothingLoose(t *testing.T) {
	repo := &fakeRunMaintainer{stats: []domain.ObjectStats{{LooseObjects: 6000}, {LooseObjects: 0, Packs: 1}}}
	service := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: &runTestClock{}})

	result, err := service.Run(context.Background(), RunOptions{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	wantCalls := []string{"lock", "stats", StepPackRefs, StepReflogExpire, StepRepack, "orphans", "stats", "unlock", "record"}
	if !reflect.DeepEqual(repo.calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", repo.calls, wantCalls)
	}
	wantSteps := []string{"pack-refs=ok", "reflog-expire=ok", "repack=ok", "prune=skipped", "fsck=skipped"}
	if got := runStepNames(result.Steps); !reflect.DeepEqual(got, wantSteps) {
		t.Fatalf("steps = %v, want %v", got, wantSteps)
	}
	if result.Status != domain.MaintenanceOK || result.Strategy != "geometric" || repo.full {
		t.Fatalf("unexpected result: %+v (full=%v)", result, repo.full)
	}
	if result.Before.LooseObjects != 6000 || result.After.LooseObjects != 0 {
		t.Fatalf("unexpected before/after: %+v / %+v", result.Before, result.After)
	}
	if repo.written == nil || repo.written.Status != domain.MaintenanceOK || !repo.written.LastSuccessAt.Equal(result.FinishedAt) {
		t.Fatalf("unexpected record: %+v", repo.written)
	}
	if result.Duration() <= 0 {
		t.Fatalf("expected a positive duration, got %v", result.Duration())
	}
}

// TestRunServicePrunesRemainingLooseObjectsAndRecounts checks that Full asks
// git for a full repack, and that loose objects left after it are pruned
// and counted again, so After describes the repository after the prune.
func TestRunServicePrunesRemainingLooseObjectsAndRecounts(t *testing.T) {
	repo := &fakeRunMaintainer{stats: []domain.ObjectStats{{LooseObjects: 900}, {LooseObjects: 500}, {LooseObjects: 12}}}
	service := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: &runTestClock{}})

	result, err := service.Run(context.Background(), RunOptions{Full: true})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !repo.full || result.Strategy != "full-cruft" {
		t.Fatalf("full repack not requested: full=%v strategy=%q", repo.full, result.Strategy)
	}
	wantSteps := []string{"pack-refs=ok", "reflog-expire=ok", "repack=ok", "prune=ok", "fsck=skipped"}
	if got := runStepNames(result.Steps); !reflect.DeepEqual(got, wantSteps) {
		t.Fatalf("steps = %v, want %v", got, wantSteps)
	}
	if result.After.LooseObjects != 12 {
		t.Fatalf("after stats must be recounted after prune, got %+v", result.After)
	}
}

// TestRunServiceRepackReportsRemovedOrphanPacks checks the detail of the
// repack step for no, one and several removed orphan packs; that orphans
// are not removed after a failed repack; and that a failed removal fails
// the repack step with its error as detail and the strategy kept.
func TestRunServiceRepackReportsRemovedOrphanPacks(t *testing.T) {
	cases := []struct {
		orphans    int
		wantDetail string
	}{
		{0, "geometric"},
		{1, "geometric; removed 1 pack file or index left without its counterpart"},
		{3, "geometric; removed 3 pack files and indexes left without their counterpart"},
	}
	for _, tc := range cases {
		repo := &fakeRunMaintainer{stats: []domain.ObjectStats{{Packs: 7}, {Packs: 4}}, orphans: tc.orphans}
		result, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: &runTestClock{}}).Run(context.Background(), RunOptions{})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		repack := result.Steps[2]
		if repack.Name != StepRepack || repack.Status != StepOK || repack.Detail != tc.wantDetail {
			t.Fatalf("%d orphans: repack step %+v, want detail %q", tc.orphans, repack, tc.wantDetail)
		}
		if result.OrphanPacksRemoved != tc.orphans || result.Strategy != "geometric" {
			t.Fatalf("%d orphans: result reports %d removed, strategy %q", tc.orphans, result.OrphanPacksRemoved, result.Strategy)
		}
	}

	// A failed repack leaves the pack directory alone; a failed removal
	// fails the step like the repack itself.
	repo := &fakeRunMaintainer{stats: []domain.ObjectStats{{}}, repackErr: errors.New("disk full")}
	if _, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: &runTestClock{}}).Run(context.Background(), RunOptions{}); err == nil {
		t.Fatal("expected the repack failure")
	}
	for _, call := range repo.calls {
		if call == "orphans" {
			t.Fatalf("orphan packs removed after a failed repack: %v", repo.calls)
		}
	}
	repo = &fakeRunMaintainer{stats: []domain.ObjectStats{{}}, orphansErr: errors.New("read pack directory: permission denied")}
	result, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: &runTestClock{}}).Run(context.Background(), RunOptions{})
	if err == nil || result.Status != domain.MaintenanceFailed {
		t.Fatalf("expected a failed run, got err=%v status=%q", err, result.Status)
	}
	if last := result.Steps[len(result.Steps)-1]; last.Name != StepRepack || last.Status != StepFailed ||
		last.Detail != "read pack directory: permission denied" || result.Strategy != "geometric" {
		t.Fatalf("unexpected repack step %+v (strategy %q)", last, result.Strategy)
	}
}

// TestRunServiceLockBusyRunsNothing checks that a lock that cannot be taken
// runs nothing and writes no record, and that the error still matches the
// adapter's cause, through which the CLI maps a busy repository to its exit
// code.
func TestRunServiceLockBusyRunsNothing(t *testing.T) {
	busy := errors.New("repository is busy")
	repo := &fakeRunMaintainer{lockErr: busy, stats: []domain.ObjectStats{{}}}
	service := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: &runTestClock{}})

	_, err := service.Run(context.Background(), RunOptions{LockTimeout: time.Millisecond})
	if !errors.Is(err, busy) {
		t.Fatalf("expected busy error, got %v", err)
	}
	if !reflect.DeepEqual(repo.calls, []string{"lock"}) || repo.written != nil {
		t.Fatalf("nothing but the lock attempt may happen, got %v (record %+v)", repo.calls, repo.written)
	}
}

// TestRunServiceFailureReleasesLockAndKeepsLastSuccess checks that a failed
// step releases the lock and ends the steps, and that the failure is
// recorded with the last success of the previous record, which is how
// doctor still knows when maintenance last succeeded.
func TestRunServiceFailureReleasesLockAndKeepsLastSuccess(t *testing.T) {
	lastSuccess := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	repo := &fakeRunMaintainer{
		repackErr: errors.New("disk full"),
		stats:     []domain.ObjectStats{{LooseObjects: 10}},
		previous:  &domain.MaintenanceRecord{Status: domain.MaintenanceOK, LastSuccessAt: lastSuccess},
	}
	service := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: &runTestClock{}})

	result, err := service.Run(context.Background(), RunOptions{})
	if err == nil || result.Status != domain.MaintenanceFailed {
		t.Fatalf("expected failure, got err=%v status=%q", err, result.Status)
	}
	if repo.locked {
		t.Fatal("lock must be released after a failed step")
	}
	if got := runStepNames(result.Steps); !reflect.DeepEqual(got, []string{"pack-refs=ok", "reflog-expire=ok", "repack=failed"}) {
		t.Fatalf("unexpected steps %v", got)
	}
	if repo.written == nil || repo.written.Status != domain.MaintenanceFailed || repo.written.Error == "" {
		t.Fatalf("failure must be recorded, got %+v", repo.written)
	}
	if !repo.written.LastSuccessAt.Equal(lastSuccess) {
		t.Fatalf("last success must survive a failed run, got %v", repo.written.LastSuccessAt)
	}
}

// TestRunServiceReportsUnlockFailureAfterFailedStep checks the run in which
// a git step fails and the lock then cannot be released: the error names
// both, the step first, each cause stays matchable, and the record of the
// failed run says both, so that an operator who reads it learns that the
// repository may still be locked. The steps end at the one that failed, and
// the sidecar is left alone.
func TestRunServiceReportsUnlockFailureAfterFailedStep(t *testing.T) {
	diskFull := errors.New("disk full")
	stuck := errors.New("remove lock file: permission denied")
	repo := newCharMaintainer(domain.ObjectStats{LooseObjects: 10})
	repo.fail["repack"], repo.fail["unlock"] = diskFull, stuck
	sidecar := &charSidecar{m: repo}

	result, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Sidecar: sidecar, Clock: repo.clock}).Run(context.Background(), RunOptions{DBPath: "/data/index.db"})
	const want = "maintenance repack: disk full\nunlock repository: remove lock file: permission denied"
	if err == nil || err.Error() != want {
		t.Fatalf("error %q, want %q", err, want)
	}
	if !errors.Is(err, diskFull) || !errors.Is(err, stuck) {
		t.Fatalf("error %q must match the cause of the step and of the unlock", err)
	}
	if got := runStepNames(result.Steps); !reflect.DeepEqual(got, []string{"pack-refs=ok", "reflog-expire=ok", "repack=failed"}) || result.Status != domain.MaintenanceFailed || result.Sidecar != nil {
		t.Fatalf("status %q sidecar %+v steps %v", result.Status, result.Sidecar, got)
	}
	if last := repo.calls[len(repo.calls)-3:]; !reflect.DeepEqual(last, []string{"unlock", "read-record", "write-record"}) {
		t.Fatalf("calls after the failed step: %q", last)
	}
	if len(repo.written) != 1 || repo.written[0].Status != domain.MaintenanceFailed || repo.written[0].Error != want {
		t.Fatalf("record %+v, want a failed run whose error is %q", repo.written, want)
	}
}

// TestRunServiceReleasesLockWhenStepPanics checks that a git step that
// panics does not leave the repository locked: the unlock is deferred, so
// it runs while the panic unwinds, and the panic still reaches the caller.
// Nothing runs after the step: no later step, no record.
func TestRunServiceReleasesLockWhenStepPanics(t *testing.T) {
	repo := newCharMaintainer(domain.ObjectStats{LooseObjects: 10})
	repo.onRepack = func() { panic("repack blew up") }
	service := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: repo.clock})

	func() {
		defer func() {
			if got := recover(); got != "repack blew up" {
				t.Fatalf("recovered %v, want the panic of the step", got)
			}
		}()
		_, _ = service.Run(context.Background(), RunOptions{})
		t.Fatal("Run returned; the panic of the step must reach the caller")
	}()

	if repo.locked {
		t.Fatal("the repository is still locked after a step panicked")
	}
	wantCalls := []string{"lock 2m0s", "stats", "pack-refs", "reflog-expire 90.days.ago", "repack full=false expire=2.weeks.ago", "unlock"}
	if !reflect.DeepEqual(repo.calls, wantCalls) || len(repo.written) != 0 {
		t.Fatalf("calls %q, records %+v; want %q and no record", repo.calls, repo.written, wantCalls)
	}
}

// TestRunServiceFsckFailureIsReported checks that an fsck that finds
// problems fails the run with ErrFsckFailed, keeps its report in the
// result, marks its step failed, and is recorded as run and failed.
func TestRunServiceFsckFailureIsReported(t *testing.T) {
	repo := &fakeRunMaintainer{
		stats: []domain.ObjectStats{{LooseObjects: 1}, {}},
		fsck:  FsckReport{OK: false, Output: "missing blob 1234"},
	}
	service := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: &runTestClock{}})

	result, err := service.Run(context.Background(), RunOptions{Fsck: true})
	if !errors.Is(err, ErrFsckFailed) {
		t.Fatalf("expected ErrFsckFailed, got %v", err)
	}
	if result.Fsck == nil || result.Fsck.OK || result.Fsck.Output != "missing blob 1234" {
		t.Fatalf("unexpected fsck report %+v", result.Fsck)
	}
	if last := result.Steps[len(result.Steps)-1]; last.Name != StepFsck || last.Status != StepFailed {
		t.Fatalf("fsck step must be marked failed, got %+v", last)
	}
	if repo.written == nil || !repo.written.FsckRan || repo.written.FsckOK {
		t.Fatalf("fsck outcome must be recorded, got %+v", repo.written)
	}
}

// TestRunServiceSidecarRunsAfterUnlock checks that the sidecar is
// maintained after the repository lock is released, so writers wait only
// for git, with the trimmed database path, and that its report and the
// fsck report reach the result.
func TestRunServiceSidecarRunsAfterUnlock(t *testing.T) {
	repo := &fakeRunMaintainer{stats: []domain.ObjectStats{{}, {}}, fsck: FsckReport{OK: true}}
	sidecar := &fakeRunSidecar{m: repo, report: SidecarReport{Path: "/x/index.db", LogFrames: 3, CheckpointedFrames: 3, Optimized: true}}
	service := NewRunService(t.TempDir(), RunPorts{Repo: repo, Sidecar: sidecar, Clock: &runTestClock{}})

	result, err := service.Run(context.Background(), RunOptions{DBPath: " /x/index.db ", Fsck: true})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	wantCalls := []string{"lock", "stats", StepPackRefs, StepReflogExpire, StepRepack, "orphans", "stats", StepFsck, "unlock", "sqlite",
		"record"}
	if !reflect.DeepEqual(repo.calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", repo.calls, wantCalls)
	}
	if sidecar.path != "/x/index.db" || result.Sidecar == nil || !result.Sidecar.Optimized {
		t.Fatalf("unexpected sidecar report %+v (path %q)", result.Sidecar, sidecar.path)
	}
	if result.Fsck == nil || !result.Fsck.OK {
		t.Fatalf("expected passing fsck, got %+v", result.Fsck)
	}
}

// TestRunServiceSidecarSkippedIsNotAnError checks that a sidecar the
// maintainer skips (no database) is a skipped step with the reason as
// detail, not an error, and that its report carries the requested path.
func TestRunServiceSidecarSkippedIsNotAnError(t *testing.T) {
	repo := &fakeRunMaintainer{stats: []domain.ObjectStats{{}, {}}}
	sidecar := &fakeRunSidecar{report: SidecarReport{Skipped: true, Reason: "database not found"}}
	service := NewRunService(t.TempDir(), RunPorts{Repo: repo, Sidecar: sidecar, Clock: &runTestClock{}})

	result, err := service.Run(context.Background(), RunOptions{DBPath: "/missing.db"})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	last := result.Steps[len(result.Steps)-1]
	if last.Name != StepSidecar || last.Status != StepSkipped || last.Detail != "database not found" {
		t.Fatalf("unexpected sidecar step %+v", last)
	}
	if result.Sidecar == nil || result.Sidecar.Path != "/missing.db" {
		t.Fatalf("sidecar report must carry the path, got %+v", result.Sidecar)
	}
}

// TestRunServiceRequiresRepoPath checks that a blank repository path is
// refused.
func TestRunServiceRequiresRepoPath(t *testing.T) {
	service := NewRunService("  ", RunPorts{Repo: &fakeRunMaintainer{}, Clock: &runTestClock{}})
	if _, err := service.Run(context.Background(), RunOptions{}); err == nil {
		t.Fatal("expected an error for an empty repo path")
	}
}
