package maintenance

// Characterization tests: they pin what gc, the maintenance run and the
// snapshot compaction do today: the order and arguments of every port call,
// the complete results, the maintenance record, the snapshot transaction
// that is written, and the exact text of every error and issue. `ledgerdb
// maintenance` prints these values, `doctor` reads the record, and the SDK
// builds the same services, so a refactor of the package or of its wiring
// must keep them. New helpers carry the prefix "char"; the single-stream
// fakes come from snapshot_service_test.go, the codec fakes and the clock
// (fakes.Clock) from internal/testutil/fakes.

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// ---------------------------------------------------------------------------
// Maintenance run
// ---------------------------------------------------------------------------

// charStart is the instant every maintenance run of these tests starts at:
// the clock of newCharMaintainer begins there, and the expected timestamps
// are offsets from it. A fixed time.Time, shared so that they all name one
// origin; nothing writes it.
var charStart = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

// charCosts returns the time each port call of a charMaintainer takes on its
// clock, keyed by the call's name ("lock", "stats", ...). The values are
// distinct powers of two, so every sum of them names its terms. A function,
// so that a test that changes the cost of a call changes it for its own
// maintainer only.
func charCosts() map[string]time.Duration {
	return map[string]time.Duration{
		"lock":          1 * time.Second,
		"stats":         2 * time.Second,
		"pack-refs":     4 * time.Second,
		"reflog-expire": 8 * time.Second,
		"repack":        16 * time.Second,
		"orphans":       32 * time.Second,
		"prune":         64 * time.Second,
		"fsck":          128 * time.Second,
		"unlock":        256 * time.Second,
		"sqlite":        512 * time.Second,
		"read-record":   1024 * time.Second,
		"write-record":  2048 * time.Second,
	}
}

// charMaintainer is a RepoMaintainer that records every call with its
// arguments, moves the clock, and fails where the test says. Like the git
// adapter's, it stands for a maintainer bound to the repository of the
// service, so no call names one. Not safe for concurrent use; RunService
// calls it from one goroutine.
type charMaintainer struct {
	// clock stands still unless a port works: reading it any number of
	// times gives the same instant, so the timestamps and durations of a
	// result say which port calls happened between two readings and
	// nothing else.
	clock *fakes.Clock
	// costs is the time each call takes on clock: charCosts, with the
	// entries a test changed.
	costs map[string]time.Duration
	// fail maps a call ("lock", "stats#2", "pack-refs", ...) to its error.
	fail     map[string]error
	stats    []domain.ObjectStats
	strategy string
	orphans  int
	fsck     FsckReport
	previous *domain.MaintenanceRecord
	onRepack func()

	calls         []string
	statsCalls    int
	locked        bool
	written       []domain.MaintenanceRecord
	recordCtxErrs []error
}

// newCharMaintainer returns a maintainer whose clock starts at charStart,
// whose calls cost charCosts, whose ObjectStats calls return stats in turn
// (the last one again once they run out, zero counts when there are none),
// whose repack chooses "geometric", and that fails nowhere until a test
// fills fail.
func newCharMaintainer(stats ...domain.ObjectStats) *charMaintainer {
	return &charMaintainer{clock: &fakes.Clock{At: charStart}, costs: charCosts(), stats: stats, strategy: "geometric", fail: map[string]error{}}
}

// work is the body of every port call: it logs call, moves the clock by the
// cost of key, and returns the error fail scripts for key.
func (m *charMaintainer) work(key, call string) error {
	m.calls = append(m.calls, call)
	m.clock.At = m.clock.At.Add(m.costs[key])
	return m.fail[key]
}

// charUnlocker is the Unlocker of a charMaintainer: unlocking is a port call
// like the others (key "unlock"), so it is logged, takes time and can fail.
type charUnlocker struct{ m *charMaintainer }

// Unlock clears the lock flag, even when the call then fails, and goes
// through work.
func (u charUnlocker) Unlock() error {
	u.m.locked = false
	return u.m.work("unlock", "unlock")
}

// LockExclusive logs the timeout it was given and, unless "lock" fails,
// marks the repository locked.
func (m *charMaintainer) LockExclusive(_ context.Context, timeout time.Duration) (Unlocker, error) {
	if err := m.work("lock", "lock "+timeout.String()); err != nil {
		return nil, err
	}
	m.locked = true
	return charUnlocker{m: m}, nil
}

// ObjectStats returns the next scripted count. "stats" in fail fails every
// count, "stats#n" only the n-th.
func (m *charMaintainer) ObjectStats(context.Context) (domain.ObjectStats, error) {
	m.statsCalls++
	if err := m.work("stats", "stats"); err != nil {
		return domain.ObjectStats{}, err
	}
	if err := m.fail[fmt.Sprintf("stats#%d", m.statsCalls)]; err != nil {
		return domain.ObjectStats{}, err
	}
	if len(m.stats) == 0 {
		return domain.ObjectStats{}, nil
	}
	return m.stats[min(m.statsCalls, len(m.stats))-1], nil
}

// PackRefs is a port call without arguments to log or result to return.
func (m *charMaintainer) PackRefs(context.Context) error {
	return m.work("pack-refs", "pack-refs")
}

// ExpireReflogs logs the expiry it was given.
func (m *charMaintainer) ExpireReflogs(_ context.Context, expire string) error {
	return m.work("reflog-expire", "reflog-expire "+expire)
}

// Repack logs whether the repack is full and the expiry of unreachable
// objects, runs onRepack (a test cancels its context there), and returns
// the scripted strategy.
func (m *charMaintainer) Repack(_ context.Context, full bool, unreachableExpire string) (string, error) {
	err := m.work("repack", fmt.Sprintf("repack full=%v expire=%s", full, unreachableExpire))
	if m.onRepack != nil {
		m.onRepack()
	}
	// Like the git adapter, the strategy is named even when the repack fails.
	return m.strategy, err
}

// RemoveOrphanPacks logs the minimum age and returns the scripted count,
// also together with its error: the service keeps the count either way.
func (m *charMaintainer) RemoveOrphanPacks(_ context.Context, minAge time.Duration) (int, error) {
	return m.orphans, m.work("orphans", "orphans "+minAge.String())
}

// PruneLoose logs the expiry it was given.
func (m *charMaintainer) PruneLoose(_ context.Context, expire string) error {
	return m.work("prune", "prune "+expire)
}

// CheckConnectivity returns the scripted report, also together with its
// error.
func (m *charMaintainer) CheckConnectivity(context.Context) (FsckReport, error) {
	return m.fsck, m.work("fsck", "fsck")
}

// ReadRecord notes whether its context was already cancelled and returns
// the previous record, when a test set one.
func (m *charMaintainer) ReadRecord(ctx context.Context) (domain.MaintenanceRecord, bool, error) {
	m.recordCtxErrs = append(m.recordCtxErrs, ctx.Err())
	if err := m.work("read-record", "read-record"); err != nil {
		return domain.MaintenanceRecord{}, false, err
	}
	if m.previous == nil {
		return domain.MaintenanceRecord{}, false, nil
	}
	return *m.previous, true, nil
}

// WriteRecord notes whether its context was already cancelled and keeps
// record, unless "write-record" fails.
func (m *charMaintainer) WriteRecord(ctx context.Context, record domain.MaintenanceRecord) error {
	m.recordCtxErrs = append(m.recordCtxErrs, ctx.Err())
	if err := m.work("write-record", "write-record"); err != nil {
		return err
	}
	m.written = append(m.written, record)
	return nil
}

// charSidecar is a SidecarMaintainer on the same clock and call log.
type charSidecar struct {
	m            *charMaintainer
	report       SidecarReport
	err          error
	lockedDuring bool
}

// Maintain notes whether the repository lock is still held, logs the
// database path, and returns the scripted report and err. Its error comes
// from err alone: an entry "sqlite" in fail is ignored.
func (s *charSidecar) Maintain(_ context.Context, dbPath string) (SidecarReport, error) {
	s.lockedDuring = s.m.locked
	_ = s.m.work("sqlite", "sqlite "+dbPath)
	return s.report, s.err
}

// charSteps renders steps as "name=status[detail]" for readable tables.
// Unlike runStepNames it keeps the detail, which these tests pin.
//
// Time: O(n·d) | Space: O(n·d), where n is len(steps) and d the length of
// the longest detail.
func charSteps(steps []StepResult) []string {
	out := make([]string, 0, len(steps))
	for _, step := range steps {
		out = append(out, fmt.Sprintf("%s=%s[%s]", step.Name, step.Status, step.Detail))
	}
	return out
}

// charAbs returns the absolute form of path, the one a driver resolves a
// repository path to before it binds the services, and fails the test when
// there is none.
//
// Time: O(p) | Space: O(p), where p is the length of the absolute path; a
// relative path costs one os.Getwd as well.
func charAbs(t *testing.T, path string) string {
	t.Helper()
	abs, err := filepath.Abs(path)
	if err != nil {
		t.Fatalf("Abs(%q): %v", path, err)
	}
	return abs
}

// TestCharRunConstants pins the exported values of the maintenance run: the
// expiry periods handed to git, the lock timeout, the record version, and the
// step names and statuses that `maintenance run` prints and stores. A
// refactor that retuned or renamed one would change behaviour on disk or
// output without failing to build.
func TestCharRunConstants(t *testing.T) {
	strs := []struct{ got, want string }{
		{ReflogExpire, "90.days.ago"},
		{UnreachableExpire, "2.weeks.ago"},
		{StepPackRefs, "pack-refs"},
		{StepReflogExpire, "reflog-expire"},
		{StepRepack, "repack"},
		{StepPrune, "prune"},
		{StepFsck, "fsck"},
		{StepSidecar, "sqlite"},
		{StepOK, "ok"},
		{StepSkipped, "skipped"},
		{StepFailed, "failed"},
		{domain.MaintenanceOK, "ok"},
		{domain.MaintenanceFailed, "failed"},
		{ErrFsckFailed.Error(), "git fsck reported problems"},
	}
	for _, tc := range strs {
		if tc.got != tc.want {
			t.Errorf("got %q, want %q", tc.got, tc.want)
		}
	}
	if DefaultLockTimeout != 2*time.Minute || OrphanPackExpire != time.Hour || RecordVersion != 1 {
		t.Errorf("DefaultLockTimeout=%v OrphanPackExpire=%v RecordVersion=%d", DefaultLockTimeout, OrphanPackExpire, RecordVersion)
	}
}

// TestCharRunFullResultAndRecord pins a complete run with every optional step
// (full repack, prune, fsck, sidecar): the port calls in order with their
// arguments, the whole result (it names the bound repository path) and the
// whole record. The timestamps say when the clock is read: the start before
// the lock is taken, the end after the sidecar step and before the record is
// written; each step lasts exactly its own port calls (the repack step
// includes the removal of orphan packs, and counting objects belongs to no
// step). The sidecar runs after the lock is released.
func TestCharRunFullResultAndRecord(t *testing.T) {
	before := domain.ObjectStats{LooseObjects: 900, LooseBytes: 9000, Packs: 7, PackBytes: 70000, IdxBytes: 700, PendingObjects: 950}
	afterRepack := domain.ObjectStats{LooseObjects: 40, LooseBytes: 400, Packs: 2, PackBytes: 60000, IdxBytes: 600, PendingObjects: 40}
	afterPrune := domain.ObjectStats{LooseObjects: 3, LooseBytes: 30, Packs: 2, PackBytes: 60000, IdxBytes: 600, PendingObjects: 3}
	repo := newCharMaintainer(before, afterRepack, afterPrune)
	repo.strategy, repo.orphans = "full-cruft", 2
	repo.fsck = FsckReport{OK: true, Output: "checked 1000 objects"}
	sidecarReport := SidecarReport{Path: "/data/index.db", LogFrames: 12, CheckpointedFrames: 12, Optimized: true}
	sidecar := &charSidecar{m: repo, report: sidecarReport}
	repoPath := charAbs(t, t.TempDir())

	result, err := NewRunService(repoPath, RunPorts{Repo: repo, Sidecar: sidecar, Clock: repo.clock}).Run(context.Background(), RunOptions{
		Full: true, Fsck: true, DBPath: "  /data/index.db\n", LockTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	wantCalls := []string{
		"lock 5s",
		"stats",
		"pack-refs",
		"reflog-expire 90.days.ago",
		"repack full=true expire=2.weeks.ago",
		"orphans 1h0m0s",
		"stats",
		"prune 2.weeks.ago",
		"stats",
		"fsck",
		"unlock",
		"sqlite /data/index.db",
		"write-record",
	}
	if !reflect.DeepEqual(repo.calls, wantCalls) {
		t.Fatalf("calls\n got %q\nwant %q", repo.calls, wantCalls)
	}
	if sidecar.lockedDuring {
		t.Fatal("the sidecar must be maintained after the repository lock is released")
	}

	// 1027s = lock 1 + stats 2 + pack-refs 4 + reflog 8 + repack 16 + orphans 32
	// + stats 2 + prune 64 + stats 2 + fsck 128 + unlock 256 + sqlite 512.
	finished := charStart.Add(1027 * time.Second)
	wantResult := RunResult{
		RepoPath:   repoPath,
		Status:     "ok",
		Strategy:   "full-cruft",
		StartedAt:  charStart,
		FinishedAt: finished,
		Before:     before,
		After:      afterPrune,
		Steps: []StepResult{
			{Name: "pack-refs", Status: "ok", Detail: "", Duration: 4 * time.Second},
			{Name: "reflog-expire", Status: "ok", Detail: "expire=90.days.ago", Duration: 8 * time.Second},
			{Name: "repack", Status: "ok", Detail: "full-cruft; removed 2 pack files and indexes left without their counterpart", Duration: 48 * time.Second},
			{Name: "prune", Status: "ok", Detail: "expire=2.weeks.ago", Duration: 64 * time.Second},
			{Name: "fsck", Status: "ok", Detail: "", Duration: 128 * time.Second},
			{Name: "sqlite", Status: "ok", Detail: "/data/index.db", Duration: 512 * time.Second},
		},
		Fsck:               &FsckReport{OK: true, Output: "checked 1000 objects"},
		Sidecar:            &sidecarReport,
		OrphanPacksRemoved: 2,
	}
	if !reflect.DeepEqual(result, wantResult) {
		t.Fatalf("result\n got %+v\nwant %+v", result, wantResult)
	}
	if result.Duration() != 1027*time.Second {
		t.Fatalf("Duration() = %v, want 17m7s", result.Duration())
	}

	wantRecord := domain.MaintenanceRecord{
		Version:       1,
		Status:        "ok",
		Strategy:      "full-cruft",
		StartedAt:     charStart,
		FinishedAt:    finished,
		Before:        before,
		After:         afterPrune,
		FsckRan:       true,
		FsckOK:        true,
		LastSuccessAt: finished,
	}
	if len(repo.written) != 1 || !reflect.DeepEqual(repo.written[0], wantRecord) {
		t.Fatalf("record\n got %+v\nwant %+v", repo.written, wantRecord)
	}
}

// TestCharRunDefaultResult pins the run with default options on a repository
// where the repack leaves nothing loose: an incremental repack, the prune
// step skipped with its reason (and no second count), fsck skipped with its
// reason, no sidecar, and skipped steps without duration. It also pins the
// lock timeout: two minutes unless a positive one is given.
func TestCharRunDefaultResult(t *testing.T) {
	before := domain.ObjectStats{LooseObjects: 6000, Packs: 3}
	after := domain.ObjectStats{Packs: 1}
	repo := newCharMaintainer(before, after)
	repoPath := charAbs(t, t.TempDir())

	result, err := NewRunService(repoPath, RunPorts{Repo: repo, Clock: repo.clock}).Run(context.Background(), RunOptions{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	wantCalls := []string{
		"lock 2m0s", "stats", "pack-refs", "reflog-expire 90.days.ago", "repack full=false expire=2.weeks.ago",
		"orphans 1h0m0s", "stats", "unlock", "write-record",
	}
	if !reflect.DeepEqual(repo.calls, wantCalls) {
		t.Fatalf("calls\n got %q\nwant %q", repo.calls, wantCalls)
	}
	// 321s = lock 1 + stats 2 + pack-refs 4 + reflog 8 + repack 16 + orphans 32
	// + stats 2 + unlock 256.
	finished := charStart.Add(321 * time.Second)
	wantResult := RunResult{
		RepoPath:   repoPath,
		Status:     "ok",
		Strategy:   "geometric",
		StartedAt:  charStart,
		FinishedAt: finished,
		Before:     before,
		After:      after,
		Steps: []StepResult{
			{Name: "pack-refs", Status: "ok", Duration: 4 * time.Second},
			{Name: "reflog-expire", Status: "ok", Detail: "expire=90.days.ago", Duration: 8 * time.Second},
			{Name: "repack", Status: "ok", Detail: "geometric", Duration: 48 * time.Second},
			{Name: "prune", Status: "skipped", Detail: "no loose objects left"},
			{Name: "fsck", Status: "skipped", Detail: "not requested"},
		},
	}
	if !reflect.DeepEqual(result, wantResult) {
		t.Fatalf("result\n got %+v\nwant %+v", result, wantResult)
	}
	wantRecord := domain.MaintenanceRecord{Version: 1, Status: "ok", Strategy: "geometric", StartedAt: charStart, FinishedAt: finished, Before: before, After: after, LastSuccessAt: finished}
	if len(repo.written) != 1 || !reflect.DeepEqual(repo.written[0], wantRecord) {
		t.Fatalf("record\n got %+v\nwant %+v", repo.written, wantRecord)
	}

	for timeout, want := range map[time.Duration]string{
		0:                "lock 2m0s",
		-time.Second:     "lock 2m0s",
		time.Millisecond: "lock 1ms",
		time.Hour:        "lock 1h0m0s",
	} {
		repo := newCharMaintainer(before, after)
		if _, err := NewRunService(repoPath, RunPorts{Repo: repo, Clock: repo.clock}).Run(context.Background(), RunOptions{LockTimeout: timeout}); err != nil {
			t.Fatalf("timeout %v: %v", timeout, err)
		}
		if repo.calls[0] != want {
			t.Fatalf("timeout %v: first call %q, want %q", timeout, repo.calls[0], want)
		}
	}
}

// TestCharRunPortErrors pins what a failure of each git port does to the
// run: the error text (the step name, or "count objects", in front of the
// cause, which stays matchable), the steps reported up to the failed one
// with the cause as its detail, the strategy and object counts known so far,
// and what still happens afterwards: the lock is released, the sidecar is
// left alone, and the failure is recorded.
func TestCharRunPortErrors(t *testing.T) {
	boom := errors.New("boom")
	s0, s1, s2 := domain.ObjectStats{LooseObjects: 10}, domain.ObjectStats{LooseObjects: 5}, domain.ObjectStats{LooseObjects: 1}
	okHead := []string{"pack-refs=ok[]", "reflog-expire=ok[expire=90.days.ago]"}
	with := func(steps ...string) []string { return append(append([]string{}, okHead...), steps...) }
	cases := []struct {
		fail     string
		errText  string
		steps    []string
		strategy string
		orphans  int
		before   domain.ObjectStats
		after    domain.ObjectStats
		calls    []string // between "lock 2m0s" and "unlock"
	}{
		{"stats#1", "count objects: boom", nil, "", 0, domain.ObjectStats{}, domain.ObjectStats{},
			[]string{"stats"}},
		{"pack-refs", "maintenance pack-refs: boom", []string{"pack-refs=failed[boom]"}, "", 0, s0, s0,
			[]string{"stats", "pack-refs"}},
		{"reflog-expire", "maintenance reflog-expire: boom", []string{"pack-refs=ok[]", "reflog-expire=failed[boom]"}, "", 0, s0, s0,
			[]string{"stats", "pack-refs", "reflog-expire 90.days.ago"}},
		{"repack", "maintenance repack: boom", with("repack=failed[boom]"), "geometric", 0, s0, s0,
			[]string{"stats", "pack-refs", "reflog-expire 90.days.ago", "repack full=false expire=2.weeks.ago"}},
		{"orphans", "maintenance repack: boom", with("repack=failed[boom]"), "geometric", 4, s0, s0,
			[]string{"stats", "pack-refs", "reflog-expire 90.days.ago", "repack full=false expire=2.weeks.ago", "orphans 1h0m0s"}},
		{"stats#2", "count objects: boom", with("repack=ok[geometric; removed 4 pack files and indexes left without their counterpart]"), "geometric", 4, s0, s0,
			[]string{"stats", "pack-refs", "reflog-expire 90.days.ago", "repack full=false expire=2.weeks.ago", "orphans 1h0m0s", "stats"}},
		{"prune", "maintenance prune: boom", with("repack=ok[geometric; removed 4 pack files and indexes left without their counterpart]", "prune=failed[boom]"), "geometric", 4, s0, s1,
			[]string{"stats", "pack-refs", "reflog-expire 90.days.ago", "repack full=false expire=2.weeks.ago", "orphans 1h0m0s", "stats", "prune 2.weeks.ago"}},
		{"stats#3", "count objects: boom", with("repack=ok[geometric; removed 4 pack files and indexes left without their counterpart]", "prune=ok[expire=2.weeks.ago]"), "geometric", 4, s0, s1,
			[]string{"stats", "pack-refs", "reflog-expire 90.days.ago", "repack full=false expire=2.weeks.ago", "orphans 1h0m0s", "stats", "prune 2.weeks.ago", "stats"}},
		{"fsck", "maintenance fsck: boom", with("repack=ok[geometric; removed 4 pack files and indexes left without their counterpart]", "prune=ok[expire=2.weeks.ago]", "fsck=failed[boom]"), "geometric", 4, s0, s2,
			[]string{"stats", "pack-refs", "reflog-expire 90.days.ago", "repack full=false expire=2.weeks.ago", "orphans 1h0m0s", "stats", "prune 2.weeks.ago", "stats", "fsck"}},
	}
	for _, tc := range cases {
		t.Run(tc.fail, func(t *testing.T) {
			repo := newCharMaintainer(s0, s1, s2)
			repo.orphans = 4
			repo.fsck = FsckReport{OK: true}
			repo.fail[tc.fail] = boom
			sidecar := &charSidecar{m: repo}

			result, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Sidecar: sidecar, Clock: repo.clock}).Run(context.Background(), RunOptions{Fsck: true, DBPath: "/data/index.db"})
			if err == nil || err.Error() != tc.errText || !errors.Is(err, boom) {
				t.Fatalf("error %q, want %q wrapping the cause", err, tc.errText)
			}
			if got := charSteps(result.Steps); !reflect.DeepEqual(got, append([]string{}, tc.steps...)) && (len(got) != 0 || len(tc.steps) != 0) {
				t.Fatalf("steps\n got %q\nwant %q", got, tc.steps)
			}
			if result.Status != "failed" || result.Strategy != tc.strategy || result.OrphanPacksRemoved != tc.orphans {
				t.Fatalf("status %q strategy %q orphans %d; want failed, %q, %d", result.Status, result.Strategy, result.OrphanPacksRemoved, tc.strategy, tc.orphans)
			}
			if result.Before != tc.before || result.After != tc.after {
				t.Fatalf("before %+v after %+v; want %+v and %+v", result.Before, result.After, tc.before, tc.after)
			}
			if result.Fsck != nil || result.Sidecar != nil {
				t.Fatalf("fsck %+v sidecar %+v must be absent after a failure", result.Fsck, result.Sidecar)
			}
			wantCalls := append([]string{"lock 2m0s"}, tc.calls...)
			wantCalls = append(wantCalls, "unlock", "read-record", "write-record")
			if !reflect.DeepEqual(repo.calls, wantCalls) {
				t.Fatalf("calls\n got %q\nwant %q", repo.calls, wantCalls)
			}
			wantRecord := domain.MaintenanceRecord{
				Version: 1, Status: "failed", Error: tc.errText, Strategy: tc.strategy,
				StartedAt: result.StartedAt, FinishedAt: result.FinishedAt, Before: tc.before, After: tc.after,
			}
			if len(repo.written) != 1 || !reflect.DeepEqual(repo.written[0], wantRecord) {
				t.Fatalf("record\n got %+v\nwant %+v", repo.written, wantRecord)
			}
		})
	}
}

// TestCharRunFsckOutcomes pins the connectivity check that finds problems:
// the step is rewritten to failed with git's output as its detail, the
// report stays in the result, the record says fsck ran and failed, and the
// error is ErrFsckFailed followed by the output, or the bare sentinel when
// git printed nothing.
func TestCharRunFsckOutcomes(t *testing.T) {
	cases := []struct {
		name    string
		output  string
		errText string
		same    bool
	}{
		{"with output", "missing blob 1234\ndangling commit 5678", "git fsck reported problems: missing blob 1234\ndangling commit 5678", false},
		{"without output", "", "git fsck reported problems", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := newCharMaintainer(domain.ObjectStats{LooseObjects: 1}, domain.ObjectStats{})
			repo.fsck = FsckReport{OK: false, Output: tc.output}
			sidecar := &charSidecar{m: repo}

			result, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Sidecar: sidecar, Clock: repo.clock}).Run(context.Background(), RunOptions{Fsck: true, DBPath: "/data/index.db"})
			if err == nil || err.Error() != tc.errText || !errors.Is(err, ErrFsckFailed) || tc.same != (err == ErrFsckFailed) {
				t.Fatalf("error %q (sentinel itself: %v), want %q", err, err == ErrFsckFailed, tc.errText)
			}
			wantSteps := []string{"pack-refs=ok[]", "reflog-expire=ok[expire=90.days.ago]", "repack=ok[geometric]", "prune=skipped[no loose objects left]", "fsck=failed[" + tc.output + "]"}
			if got := charSteps(result.Steps); !reflect.DeepEqual(got, wantSteps) {
				t.Fatalf("steps\n got %q\nwant %q", got, wantSteps)
			}
			if result.Status != "failed" || result.Fsck == nil || *result.Fsck != (FsckReport{Output: tc.output}) || result.Sidecar != nil {
				t.Fatalf("status %q fsck %+v sidecar %+v", result.Status, result.Fsck, result.Sidecar)
			}
			if len(repo.written) != 1 || !repo.written[0].FsckRan || repo.written[0].FsckOK || repo.written[0].Error != tc.errText {
				t.Fatalf("record %+v", repo.written)
			}
		})
	}
}

// TestCharRunLockFailure pins the run that cannot take the repository lock:
// the error names the lock and keeps the cause (the CLI maps the adapter's
// "repository busy" to its own exit code through it), nothing else is called,
// no record is written, and the result carries only the bound path and the
// start time, without a status.
func TestCharRunLockFailure(t *testing.T) {
	busy := errors.New("repository is busy")
	repo := newCharMaintainer(domain.ObjectStats{})
	repo.fail["lock"] = busy
	sidecar := &charSidecar{m: repo}
	repoPath := charAbs(t, t.TempDir())

	result, err := NewRunService(repoPath, RunPorts{Repo: repo, Sidecar: sidecar, Clock: repo.clock}).Run(context.Background(), RunOptions{Fsck: true, DBPath: "/data/index.db"})
	if err == nil || err.Error() != "lock repository for maintenance: repository is busy" || !errors.Is(err, busy) {
		t.Fatalf("error %q", err)
	}
	if want := (RunResult{RepoPath: repoPath, StartedAt: charStart}); !reflect.DeepEqual(result, want) {
		t.Fatalf("result\n got %+v\nwant %+v", result, want)
	}
	if !reflect.DeepEqual(repo.calls, []string{"lock 2m0s"}) || len(repo.written) != 0 {
		t.Fatalf("calls %q, records %+v", repo.calls, repo.written)
	}
}

// TestCharRunUnlockErrors pins what a failing unlock means: after a clean git
// run it becomes the error of the run ("unlock repository: ..."), the run is
// recorded as failed and the sidecar is not touched; after a failed step the
// step's error and the unlock error are returned together, joined, the
// step's first. (Until the unlock was deferred, the unlock error was dropped
// there, and a lock left behind went unreported.)
func TestCharRunUnlockErrors(t *testing.T) {
	unlockErr := errors.New("remove lock file: permission denied")

	repo := newCharMaintainer(domain.ObjectStats{LooseObjects: 1}, domain.ObjectStats{})
	repo.fail["unlock"] = unlockErr
	sidecar := &charSidecar{m: repo}
	result, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Sidecar: sidecar, Clock: repo.clock}).Run(context.Background(), RunOptions{DBPath: "/data/index.db"})
	if err == nil || err.Error() != "unlock repository: remove lock file: permission denied" || !errors.Is(err, unlockErr) {
		t.Fatalf("error %q", err)
	}
	wantSteps := []string{"pack-refs=ok[]", "reflog-expire=ok[expire=90.days.ago]", "repack=ok[geometric]", "prune=skipped[no loose objects left]", "fsck=skipped[not requested]"}
	if got := charSteps(result.Steps); !reflect.DeepEqual(got, wantSteps) || result.Status != "failed" || result.Sidecar != nil {
		t.Fatalf("status %q sidecar %+v steps %q", result.Status, result.Sidecar, got)
	}
	if last := repo.calls[len(repo.calls)-3:]; !reflect.DeepEqual(last, []string{"unlock", "read-record", "write-record"}) {
		t.Fatalf("calls after the git steps: %q", last)
	}
	if len(repo.written) != 1 || repo.written[0].Error != "unlock repository: remove lock file: permission denied" {
		t.Fatalf("record %+v", repo.written)
	}

	repo = newCharMaintainer(domain.ObjectStats{LooseObjects: 1})
	diskFull := errors.New("disk full")
	repo.fail["repack"] = diskFull
	repo.fail["unlock"] = unlockErr
	_, err = NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: repo.clock}).Run(context.Background(), RunOptions{})
	if err == nil || err.Error() != "maintenance repack: disk full\nunlock repository: remove lock file: permission denied" || !errors.Is(err, diskFull) || !errors.Is(err, unlockErr) {
		t.Fatalf("error %q, want the step's error joined with the unlock's", err)
	}
}

// TestCharRunSidecarOutcomes pins the sidecar step in each of its outcomes:
// done (the database path as detail), skipped by the maintainer (its reason
// as detail, no error), failed, and requested from a service built without a
// maintainer (an error and no step). The report always carries a path: the
// maintainer's, or the trimmed option when it left it empty. A blank DBPath
// means no sidecar step.
//
// One behaviour looks like an oversight and is pinned as it is: a maintainer
// that answers "skipped" together with an error has the error discarded.
func TestCharRunSidecarOutcomes(t *testing.T) {
	boom := errors.New("database is locked")
	cases := []struct {
		name        string
		report      SidecarReport
		err         error
		noSidecar   bool
		dbPath      string
		errText     string
		step        string // "" when there is no sidecar step
		wantSidecar *SidecarReport
	}{
		{name: "done", report: SidecarReport{LogFrames: 3, CheckpointedFrames: 3, Optimized: true}, dbPath: " /x/index.db ",
			step: "sqlite=ok[/x/index.db]", wantSidecar: &SidecarReport{Path: "/x/index.db", LogFrames: 3, CheckpointedFrames: 3, Optimized: true}},
		{name: "done, path named by the maintainer", report: SidecarReport{Path: "/resolved/index.db", Optimized: true}, dbPath: "/x/index.db",
			step: "sqlite=ok[/x/index.db]", wantSidecar: &SidecarReport{Path: "/resolved/index.db", Optimized: true}},
		{name: "skipped", report: SidecarReport{Skipped: true, Reason: "database not found"}, dbPath: "/missing.db",
			step: "sqlite=skipped[database not found]", wantSidecar: &SidecarReport{Path: "/missing.db", Skipped: true, Reason: "database not found"}},
		{name: "skipped with an error", report: SidecarReport{Skipped: true, Reason: "database not found"}, err: boom, dbPath: "/missing.db",
			step: "sqlite=skipped[database not found]", wantSidecar: &SidecarReport{Path: "/missing.db", Skipped: true, Reason: "database not found"}},
		{name: "failed", err: boom, dbPath: "/x/index.db", errText: "maintenance sqlite: database is locked",
			step: "sqlite=failed[database is locked]", wantSidecar: &SidecarReport{Path: "/x/index.db"}},
		{name: "no maintainer", noSidecar: true, dbPath: "/x/index.db", errText: "maintenance: sqlite maintainer not configured"},
		{name: "blank path", dbPath: " \t"},
		{name: "blank path without maintainer", noSidecar: true, dbPath: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := newCharMaintainer(domain.ObjectStats{})
			repoPath := t.TempDir()
			service := NewRunService(repoPath, RunPorts{Repo: repo, Clock: repo.clock})
			if !tc.noSidecar {
				service = NewRunService(repoPath, RunPorts{Repo: repo, Sidecar: &charSidecar{m: repo, report: tc.report, err: tc.err}, Clock: repo.clock})
			}
			result, err := service.Run(context.Background(), RunOptions{DBPath: tc.dbPath})

			wantStatus := "ok"
			if tc.errText != "" {
				wantStatus = "failed"
				if err == nil || err.Error() != tc.errText {
					t.Fatalf("error %q, want %q", err, tc.errText)
				}
			} else if err != nil {
				t.Fatalf("Run: %v", err)
			}
			wantSteps := []string{"pack-refs=ok[]", "reflog-expire=ok[expire=90.days.ago]", "repack=ok[geometric]", "prune=skipped[no loose objects left]", "fsck=skipped[not requested]"}
			if tc.step != "" {
				wantSteps = append(wantSteps, tc.step)
			}
			if got := charSteps(result.Steps); !reflect.DeepEqual(got, wantSteps) {
				t.Fatalf("steps\n got %q\nwant %q", got, wantSteps)
			}
			if result.Status != wantStatus || !reflect.DeepEqual(result.Sidecar, tc.wantSidecar) {
				t.Fatalf("status %q sidecar %+v; want %q and %+v", result.Status, result.Sidecar, wantStatus, tc.wantSidecar)
			}
			if len(repo.written) != 1 || repo.written[0].Status != wantStatus || repo.written[0].Error != tc.errText {
				t.Fatalf("record %+v", repo.written)
			}
		})
	}
}

// TestCharRunRecord pins the maintenance record around failures: a failed run
// keeps the last success of the previous record (read only then), or the
// zero time when there is none or it cannot be read; a record that cannot be
// written fails a clean run with "write maintenance record: ..." but does
// not replace the error of a run that already failed; and the record of a
// cancelled run is still read and written, with a context that is not
// cancelled.
//
// One behaviour looks like an oversight and is pinned as it is: when only
// the record write fails, the result returned with the error still says
// Status "ok".
func TestCharRunRecord(t *testing.T) {
	lastSuccess := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	diskFull := errors.New("disk full")

	t.Run("a failed run keeps the last success", func(t *testing.T) {
		repo := newCharMaintainer(domain.ObjectStats{})
		repo.fail["repack"] = diskFull
		repo.previous = &domain.MaintenanceRecord{Version: 1, Status: domain.MaintenanceOK, Strategy: "full-cruft", LastSuccessAt: lastSuccess, FsckRan: true, FsckOK: true}
		if _, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: repo.clock}).Run(context.Background(), RunOptions{}); err == nil {
			t.Fatal("expected the repack failure")
		}
		// Only the last success is carried over; the rest describes this run.
		if len(repo.written) != 1 || !repo.written[0].LastSuccessAt.Equal(lastSuccess) || repo.written[0].FsckRan || repo.written[0].Strategy != "geometric" {
			t.Fatalf("record %+v", repo.written)
		}
	})

	t.Run("a failed run without readable history has no last success", func(t *testing.T) {
		for _, readErr := range []error{nil, errors.New("unexpected end of JSON input")} {
			repo := newCharMaintainer(domain.ObjectStats{})
			repo.fail["repack"] = diskFull
			if readErr != nil {
				repo.previous = &domain.MaintenanceRecord{LastSuccessAt: lastSuccess}
				repo.fail["read-record"] = readErr
			}
			_, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: repo.clock}).Run(context.Background(), RunOptions{})
			if err == nil || err.Error() != "maintenance repack: disk full" {
				t.Fatalf("read error %v: run error %q", readErr, err)
			}
			if len(repo.written) != 1 || !repo.written[0].LastSuccessAt.IsZero() {
				t.Fatalf("read error %v: record %+v", readErr, repo.written)
			}
		}
	})

	t.Run("a clean run does not read the previous record", func(t *testing.T) {
		repo := newCharMaintainer(domain.ObjectStats{})
		repo.previous = &domain.MaintenanceRecord{LastSuccessAt: lastSuccess}
		result, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: repo.clock}).Run(context.Background(), RunOptions{})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		for _, call := range repo.calls {
			if call == "read-record" {
				t.Fatalf("calls %q", repo.calls)
			}
		}
		if !repo.written[0].LastSuccessAt.Equal(result.FinishedAt) {
			t.Fatalf("record %+v", repo.written)
		}
	})

	t.Run("record write fails after a clean run", func(t *testing.T) {
		repo := newCharMaintainer(domain.ObjectStats{})
		repo.fail["write-record"] = diskFull
		result, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: repo.clock}).Run(context.Background(), RunOptions{})
		if err == nil || err.Error() != "write maintenance record: disk full" || !errors.Is(err, diskFull) {
			t.Fatalf("error %q", err)
		}
		if result.Status != "ok" {
			t.Fatalf("status %q: today the result of this failure still says ok", result.Status)
		}
	})

	t.Run("record write fails after a failed run", func(t *testing.T) {
		repo := newCharMaintainer(domain.ObjectStats{})
		repo.fail["pack-refs"] = errors.New("boom")
		repo.fail["write-record"] = diskFull
		result, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: repo.clock}).Run(context.Background(), RunOptions{})
		if err == nil || err.Error() != "maintenance pack-refs: boom" || errors.Is(err, diskFull) || result.Status != "failed" {
			t.Fatalf("error %q status %q", err, result.Status)
		}
	})

	t.Run("a cancelled run is recorded", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		repo := newCharMaintainer(domain.ObjectStats{})
		repo.onRepack = cancel
		repo.fail["repack"] = context.Canceled
		result, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: repo.clock}).Run(ctx, RunOptions{})
		if err == nil || err.Error() != "maintenance repack: context canceled" || !errors.Is(err, context.Canceled) {
			t.Fatalf("error %q", err)
		}
		if !reflect.DeepEqual(repo.recordCtxErrs, []error{nil, nil}) {
			t.Fatalf("the record must be read and written with a live context, got %v", repo.recordCtxErrs)
		}
		if len(repo.written) != 1 || repo.written[0].Status != "failed" || repo.written[0].Error != "maintenance repack: context canceled" || result.Status != "failed" {
			t.Fatalf("record %+v, status %q", repo.written, result.Status)
		}
	})
}

// TestCharRunRejectsBadSetup pins the two errors that stop a run before any
// port is called, and their order: a blank bound path first, then a service
// built without repository port or clock. The result is the zero value.
func TestCharRunRejectsBadSetup(t *testing.T) {
	ctx := context.Background()
	repo := newCharMaintainer(domain.ObjectStats{})

	for name, service := range map[string]*RunService{
		"complete service": NewRunService(" \t", RunPorts{Repo: repo, Clock: repo.clock}),
		"without ports":    NewRunService(" \t", RunPorts{}),
	} {
		result, err := service.Run(ctx, RunOptions{})
		if err != domain.ErrRepoPathRequired || !reflect.DeepEqual(result, RunResult{}) {
			t.Fatalf("%s: result %+v, err %v", name, result, err)
		}
	}
	for name, service := range map[string]*RunService{
		"without repository": NewRunService(t.TempDir(), RunPorts{Clock: repo.clock}),
		"without clock":      NewRunService(t.TempDir(), RunPorts{Repo: repo}),
	} {
		result, err := service.Run(ctx, RunOptions{})
		if err == nil || err.Error() != "maintenance: missing dependencies" || !reflect.DeepEqual(result, RunResult{}) {
			t.Fatalf("%s: result %+v, err %v", name, result, err)
		}
	}
	if len(repo.calls) != 0 {
		t.Fatalf("ports were called: %q", repo.calls)
	}
}

// TestCharRunDurations pins the two places where a clock that runs backwards
// is absorbed: a step never reports a negative duration, and neither does
// RunResult.Duration, which is otherwise the distance between start and
// finish (zero for a run that never finished).
func TestCharRunDurations(t *testing.T) {
	repo := newCharMaintainer(domain.ObjectStats{})
	repo.costs["pack-refs"] = -10 * time.Second
	result, err := NewRunService(t.TempDir(), RunPorts{Repo: repo, Clock: repo.clock}).Run(context.Background(), RunOptions{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if step := result.Steps[0]; step.Name != "pack-refs" || step.Status != "ok" || step.Duration != 0 {
		t.Fatalf("step %+v, want a zero duration", step)
	}

	cases := []struct {
		name              string
		started, finished time.Time
		want              time.Duration
	}{
		{"finished after it started", charStart, charStart.Add(90 * time.Second), 90 * time.Second},
		{"same instant", charStart, charStart, 0},
		{"finished before it started", charStart, charStart.Add(-time.Second), 0},
		{"never finished", charStart, time.Time{}, 0},
		{"zero result", time.Time{}, time.Time{}, 0},
	}
	for _, tc := range cases {
		if got := (RunResult{StartedAt: tc.started, FinishedAt: tc.finished}).Duration(); got != tc.want {
			t.Errorf("%s: Duration() = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// ---------------------------------------------------------------------------
// GC
// ---------------------------------------------------------------------------

// TestCharGCErrors pins that GC stops on a blank bound path before the
// executor is called and that the executor's error is returned as it is: the
// CLI maps the adapter's "repository busy" and usage errors to exit codes by
// identity, so a wrapper added here would change them.
func TestCharGCErrors(t *testing.T) {
	executor := &fakeGCExecutor{prune: "untouched"}
	for _, repoPath := range []string{"", " \t"} {
		if err := NewGCService(repoPath, executor).GC(context.Background(), GCOptions{Prune: "now"}); err != domain.ErrRepoPathRequired {
			t.Fatalf("path %q: error %v", repoPath, err)
		}
	}
	if executor.prune != "untouched" {
		t.Fatalf("the executor was called with the expiry %q", executor.prune)
	}

	busy := errors.New("repository is busy")
	if err := NewGCService(t.TempDir(), &fakeGCExecutor{err: busy}).GC(context.Background(), GCOptions{}); err != busy {
		t.Fatalf("error %v, want the executor's error itself", err)
	}
}

// ---------------------------------------------------------------------------
// Snapshot
// ---------------------------------------------------------------------------

// The id and the time (Unix nanoseconds) of every snapshot that
// charRealSnapshotService writes: its id generator and clock are fixed to
// them, so the snapshot transaction, its bytes and its hash are known in
// advance.
const (
	charSnapshotID    = "01HSNAPSHOT000000000000000"
	charSnapshotNanos = 1_800_000_000_000_000_001
)

// charStream is one stream of a charStore: the hash its HEAD names and its
// transaction files, oldest first.
type charStream struct {
	head  string
	blobs []chain.TxBlob
}

// charStore is a read and write store over several streams of real TxV3
// transactions whose walk visits nothing: a snapshot run loads each of its
// streams whole, chain.Load's fallback for a walk that links no chain, as
// it did when the store could not walk at all. It records the writes it
// receives and runs onWrite after each one (a test cancels its context
// there). Like the git adapter's, it stands for a store bound to the
// repository of the service, so no call names one. It is not
// memstore.Store: the ids and times add gives its transactions feed the
// bytes and the hash these tests pin, its walk sees nothing, and it keeps
// every write. Not safe for concurrent use; the service visits the streams
// one at a time.
type charStore struct {
	t       *testing.T
	streams map[string]*charStream
	ts      int64
	writes  []chain.TxWrite
	onWrite func()
}

// newCharStore returns an empty store whose transaction times start after
// 1.7e18 ns (November 2023) and grow by 1000 ns per transaction.
func newCharStore(t *testing.T) *charStore {
	return &charStore{t: t, streams: map[string]*charStream{}, ts: 1_700_000_000_000_000_000}
}

// add appends tx to the stream, filling in id, time, document and parent:
// an id and a time from the store's sequence, the document users/doc1, and
// the stream's head. The id format and the sequence feed the bytes of every
// transaction, and so the hash TestCharSnapshotWritesExactTransaction pins.
// It fails the test when tx does not encode.
//
// Time: O(s) | Space: O(s), where s is the encoded size of tx.
func (s *charStore) add(streamPath string, tx domain.Transaction) {
	s.t.Helper()
	stream := s.streams[streamPath]
	if stream == nil {
		stream = &charStream{}
		s.streams[streamPath] = stream
	}
	s.ts += 1000
	tx.TxID = fmt.Sprintf("01SEED%020d", s.ts%1_000_000_000)
	tx.Timestamp = s.ts
	tx.Collection, tx.DocID = "users", "doc1"
	tx.ParentHash = stream.head
	data, err := txv3.Encode(tx)
	if err != nil {
		s.t.Fatalf("encode: %v", err)
	}
	stream.blobs = append(stream.blobs, chain.TxBlob{Path: fmt.Sprintf("%s/tx/%d_%s.txpb", streamPath, tx.Timestamp, tx.Op), Bytes: data})
	stream.head = hash.SHA256{}.SumHex(data)
}

// fill writes a put followed by patches patches to the stream: the put sets
// {"n":0} and the patches set n to 1, 2, ..., so a read of the stream
// replays patches+1 transactions.
//
// Time: O(k·s) | Space: O(k·s), where k is patches and s the encoded size
// of one transaction.
func (s *charStore) fill(streamPath string, patches int) {
	s.t.Helper()
	s.add(streamPath, domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"n":0}`)})
	for i := 1; i <= patches; i++ {
		s.add(streamPath, domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))})
	}
}

// LoadStreamHead returns the stream's head, or "" for a stream the store
// does not hold, which the service reports as head_missing.
func (s *charStore) LoadStreamHead(_ context.Context, streamPath string) (string, error) {
	stream := s.streams[streamPath]
	if stream == nil {
		return "", nil
	}
	return stream.head, nil
}

// LoadStreamTxs returns the stream's files, oldest first, or none for a
// stream the store does not hold.
func (s *charStore) LoadStreamTxs(_ context.Context, streamPath string) ([]chain.TxBlob, error) {
	stream := s.streams[streamPath]
	if stream == nil {
		return nil, nil
	}
	return stream.blobs, nil
}

// WalkStreamTxs visits nothing and returns nil, so chain.Load reads the
// whole stream through LoadStreamHead and LoadStreamTxs.
func (s *charStore) WalkStreamTxs(context.Context, string, chain.WalkOptions, func(chain.TxBlob) (bool, error)) error {
	return nil
}

// PutTx records write, runs onWrite, and answers with the hash and id of
// the written transaction. It never fails and changes no stream: a run
// visits each stream once.
func (s *charStore) PutTx(_ context.Context, write chain.TxWrite) (chain.PutResult, error) {
	s.writes = append(s.writes, write)
	if s.onWrite != nil {
		s.onWrite()
	}
	return chain.PutResult{TxHash: write.TxHash, TxID: write.Tx.TxID}, nil
}

// charRealSnapshotService wires the production codecs around store, with a
// fixed clock and id generator (charSnapshotNanos, charSnapshotID), in a
// service bound to repoPath; its lister lists streams in the given order.
func charRealSnapshotService(repoPath string, store *charStore, streams []string, mode domain.HistoryMode) *SnapshotService {
	return NewSnapshotService(
		repoPath,
		SnapshotPorts{Streams: fakeStreamLister{streams: streams}, Read: store, Write: store},
		chain.Codecs{
			Canonicalizer: canonicaljson.Canonicalizer{},
			Encoder:       txv3.Encoder{},
			Decoder:       txv3.Decoder{},
			Patcher:       jsonpatch.Patcher{},
			Hasher:        hash.SHA256{},
			Clock:         fakes.Clock{At: time.Unix(0, charSnapshotNanos)},
			IDs:           fakes.IDs{ID: charSnapshotID},
		},
		mode,
	)
}

// TestCharSnapshotErrorTextsAndIssueCodes pins the words of the two option
// errors and the issue codes a snapshot reports, which moved to package
// chain with their names and values. The codes are keys of the JSON output
// of `maintenance snapshot`.
func TestCharSnapshotErrorTextsAndIssueCodes(t *testing.T) {
	cases := []struct{ got, want string }{
		{ErrInvalidThreshold.Error(), "threshold must be greater than zero"},
		{ErrInvalidMax.Error(), "max must be zero or greater"},
		{chain.IssueHeadRead, "head_read"},
		{chain.IssueHeadMissing, "head_missing"},
		{chain.IssueTxRead, "tx_read"},
		{chain.IssueTxMissing, "tx_missing"},
		{chain.IssueTxDecode, "tx_decode"},
		{chain.IssueTxInvalid, "tx_invalid"},
		{chain.IssueChain, "chain_invalid"},
		{chain.IssueRehydrate, "rehydrate_failed"},
		{chain.IssueCanonicalize, "canonicalize_failed"},
		{chain.IssueWriteSnapshot, "write_failed"},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("got %q, want %q", tc.got, tc.want)
		}
	}
}

// TestCharSnapshotWritesExactTransaction pins the transaction a snapshot
// writes, with the production codecs: a MERGE that carries the canonical
// JSON of the rebuilt document, the collection, document id and schema
// version of the head transaction, the id and time of the injected
// generator and clock, and the head as its parent. In amend mode the parent
// is empty. In every mode the write is conditional on the head that was read,
// names the history mode the service normalized (an unset or unknown mode is
// append), from which the store derives the file and the commit, and carries
// no state entry; it names no repository, since the store it goes to is bound
// to the one of the service. The bytes and the hash are those of the TxV3
// encoding of that transaction; the hash of the append-mode snapshot is
// pinned as a constant so that a change in any codec on the way shows up.
func TestCharSnapshotWritesExactTransaction(t *testing.T) {
	const stream = "documents/users/DOC_deadbeef"
	build := func(t *testing.T) *charStore {
		store := newCharStore(t)
		store.add(stream, domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(`{"b":1,"a":{"y":2,"x":1.50}}`), SchemaVersion: "v7"})
		store.add(stream, domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(`[{"op":"replace","path":"/b","value":2}]`), SchemaVersion: "v8"})
		return store
	}
	cases := []struct {
		name       string
		mode       domain.HistoryMode
		wantParent bool
		wantHash   string
		// wantMode is the HistoryMode of the write: the normalized mode.
		wantMode domain.HistoryMode
	}{
		{"append", domain.HistoryModeAppend, true, "693f80d7a420d3dba34d3a5862fe02c297a26e47c1752dc30d1836ea7641e15f", domain.HistoryModeAppend},
		{"amend", domain.HistoryModeAmend, false, "", domain.HistoryModeAmend},
		{"unset mode means append", "", true, "", domain.HistoryModeAppend},
		{"unknown mode means append", "rewrite", true, "", domain.HistoryModeAppend},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := build(t)
			head := store.streams[stream].head

			result, err := charRealSnapshotService(charAbs(t, t.TempDir()), store, []string{stream}, tc.mode).Snapshot(context.Background(), SnapshotOptions{Threshold: 1})
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}
			if want := (SnapshotResult{Streams: 1, Processed: 1, Snapshotted: 1}); !reflect.DeepEqual(result, want) {
				t.Fatalf("result %+v, want %+v", result, want)
			}

			wantTx := domain.Transaction{
				TxID:          charSnapshotID,
				Timestamp:     charSnapshotNanos,
				Collection:    "users",
				DocID:         "doc1",
				Op:            domain.TxOpMerge,
				Snapshot:      []byte(`{"a":{"x":1.50,"y":2},"b":2}`),
				SchemaVersion: "v8",
			}
			if tc.wantParent {
				wantTx.ParentHash = head
			}
			wantBytes, err := txv3.Encode(wantTx)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			wantWrite := chain.TxWrite{
				StreamPath:         stream,
				TxBytes:            wantBytes,
				TxHash:             hash.SHA256{}.SumHex(wantBytes),
				Tx:                 wantTx,
				HistoryMode:        tc.wantMode,
				ExpectedStreamHead: head,
			}
			if len(store.writes) != 1 || !reflect.DeepEqual(store.writes[0], wantWrite) {
				t.Fatalf("write\n got %+v\nwant %+v", store.writes, wantWrite)
			}
			if tc.wantHash != "" && store.writes[0].TxHash != tc.wantHash {
				t.Fatalf("snapshot tx hash %s, want %s", store.writes[0].TxHash, tc.wantHash)
			}
		})
	}
}

// TestCharSnapshotCounts pins the result of a run over six streams for each
// combination of options: which streams are snapshotted (more transactions
// to replay than the threshold), skipped (at or below it), reported as
// issues, and where Max stops the run. Truncated means the run stopped with
// streams left unexamined, whatever they hold: it is false when the limit is
// reached on the last stream and true when only short streams remained. In
// a dry run the planned snapshots count against Max and nothing is written.
func TestCharSnapshotCounts(t *testing.T) {
	const a, b, c, d, e, f = "documents/users/DOC_a", "documents/users/DOC_b", "documents/users/DOC_c",
		"documents/users/DOC_d", "documents/users/DOC_e", "documents/users/DOC_f"
	build := func(t *testing.T) *charStore {
		store := newCharStore(t)
		store.fill(a, 2) // 3 transactions to replay
		store.fill(b, 1) // 2
		// c has no HEAD.
		store.fill(d, 3) // 4
		store.fill(e, 2) // 3
		store.fill(f, 0) // 1
		return store
	}
	all := []string{a, b, c, d, e, f}
	missing := []chain.Issue{{StreamPath: c, Code: "head_missing", Message: "HEAD not found"}}
	cases := []struct {
		name    string
		streams []string
		opts    SnapshotOptions
		want    SnapshotResult
		written []string
	}{
		{"no limit", all, SnapshotOptions{Threshold: 2},
			SnapshotResult{Streams: 6, Processed: 6, Snapshotted: 3, Skipped: 2, Issues: missing}, []string{a, d, e}},
		{"threshold is inclusive", all, SnapshotOptions{Threshold: 3},
			SnapshotResult{Streams: 6, Processed: 6, Snapshotted: 1, Skipped: 4, Issues: missing}, []string{d}},
		{"threshold above every stream", all, SnapshotOptions{Threshold: 4},
			SnapshotResult{Streams: 6, Processed: 6, Skipped: 5, Issues: missing}, nil},
		{"max stops before the next stream", all, SnapshotOptions{Threshold: 2, Max: 2},
			SnapshotResult{Streams: 6, Processed: 4, Snapshotted: 2, Skipped: 1, Truncated: true, Issues: missing}, []string{a, d}},
		{"max reached with only a short stream left", all, SnapshotOptions{Threshold: 2, Max: 3},
			SnapshotResult{Streams: 6, Processed: 5, Snapshotted: 3, Skipped: 1, Truncated: true, Issues: missing}, []string{a, d, e}},
		{"max reached on the last stream", []string{a, b, c, d, e}, SnapshotOptions{Threshold: 2, Max: 3},
			SnapshotResult{Streams: 5, Processed: 5, Snapshotted: 3, Skipped: 1, Issues: missing}, []string{a, d, e}},
		{"max above the work", all, SnapshotOptions{Threshold: 2, Max: 10},
			SnapshotResult{Streams: 6, Processed: 6, Snapshotted: 3, Skipped: 2, Issues: missing}, []string{a, d, e}},
		{"dry run", all, SnapshotOptions{Threshold: 2, DryRun: true},
			SnapshotResult{Streams: 6, Processed: 6, Planned: 3, Skipped: 2, DryRun: true, Issues: missing}, nil},
		{"dry run with max", all, SnapshotOptions{Threshold: 2, Max: 2, DryRun: true},
			SnapshotResult{Streams: 6, Processed: 4, Planned: 2, Skipped: 1, Truncated: true, DryRun: true, Issues: missing}, nil},
		{"no streams", nil, SnapshotOptions{Threshold: 1},
			SnapshotResult{}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := build(t)
			result, err := charRealSnapshotService(t.TempDir(), store, tc.streams, domain.HistoryModeAppend).Snapshot(context.Background(), tc.opts)
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}
			if !reflect.DeepEqual(result, tc.want) {
				t.Fatalf("result\n got %+v\nwant %+v", result, tc.want)
			}
			var written []string
			for _, write := range store.writes {
				written = append(written, write.StreamPath)
			}
			if !reflect.DeepEqual(written, tc.written) {
				t.Fatalf("snapshots written to %q, want %q", written, tc.written)
			}
		})
	}
}

// charWalkerStore is a single-stream store whose lazy walk always fails. Its
// walk replaces the one of the embedded fakeSnapshotStore, which visits
// nothing, so the service fails on the walk instead of loading the stream,
// and walkErr alone decides the issue; the embedded, empty fakeSnapshotStore
// only completes the chain.StreamStore. Like it, it stands for a store bound
// to the repository of the service.
type charWalkerStore struct {
	fakeSnapshotStore
	walkErr error
}

// WalkStreamTxs fails with walkErr without visiting anything.
func (s *charWalkerStore) WalkStreamTxs(context.Context, string, chain.WalkOptions, func(chain.TxBlob) (bool, error)) error {
	return s.walkErr
}

// TestCharSnapshotIssues pins the issue (code and exact message) a stream
// gets for every way its snapshot can fail, from reading the stream to
// writing the transaction, and that such a stream counts as processed and
// as nothing else. A dry run reports the same issues except the one of the
// write it does not make.
//
// One code looks like an oversight and is pinned as it is: a HEAD that
// cannot be read is reported as "tx_read"; the code "head_read"
// (chain.IssueHeadRead, which integrity reports) is never produced by a
// snapshot.
func TestCharSnapshotIssues(t *testing.T) {
	put := domain.Transaction{TxID: "t1", Timestamp: 1, Collection: "users", DocID: "doc1", Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`)}
	patch := domain.Transaction{TxID: "t2", Timestamp: 2, Collection: "users", DocID: "doc1", Op: domain.TxOpPatch, Patch: []byte(`[{"op":"replace","path":"/a","value":2}]`), ParentHash: "h1"}
	blob1 := chain.TxBlob{Path: "s/tx/1_put.txpb", Bytes: []byte("tx1")}
	blob2 := chain.TxBlob{Path: "s/tx/2_patch.txpb", Bytes: []byte("tx2")}

	// setup is the healthy stream of two transactions; each case breaks one
	// thing in it.
	type setup struct {
		store         *fakeSnapshotStore
		reader        chain.StreamStore
		decoder       fakes.MapDecoder
		patcher       fakes.Patcher
		canonicalizer fakes.Canonicalizer
		encoder       *fakes.Encoder
		idGen         fakes.IDs
	}
	cases := []struct {
		name      string
		mutate    func(*setup)
		code      string
		message   string
		writeOnly bool // the failure is the write itself: a dry run plans instead
	}{
		{"HEAD cannot be read", func(s *setup) { s.store.headErr = errors.New("read HEAD: boom") },
			"tx_read", "read HEAD: boom", false},
		{"no HEAD", func(s *setup) { s.store.head = "" },
			"head_missing", "HEAD not found", false},
		{"walking store without the stream", func(s *setup) { s.reader = &charWalkerStore{walkErr: domain.ErrDocNotFound} },
			"head_missing", "HEAD not found", false},
		{"walking store that fails", func(s *setup) { s.reader = &charWalkerStore{walkErr: errors.New("open pack: boom")} },
			"tx_read", "open pack: boom", false},
		{"transactions cannot be read", func(s *setup) { s.store.blobErr = errors.New("read tx tree: boom") },
			"tx_read", "read tx tree: boom", false},
		{"HEAD without transactions", func(s *setup) { s.store.blobs = nil },
			"tx_missing", "no tx blobs found", false},
		{"transaction does not decode", func(s *setup) { s.decoder.Err = errors.New("bad wire format") },
			"tx_decode", "decode tx s/tx/1_put.txpb: bad wire format", false},
		{"transaction is invalid", func(s *setup) {
			invalid := patch
			invalid.Collection = ""
			s.decoder.Txs["tx2"] = invalid
		}, "tx_invalid", "invalid tx s/tx/2_patch.txpb: collection is required", false},
		{"parent is missing", func(s *setup) { s.store.blobs = []chain.TxBlob{blob2} },
			"chain_invalid", "missing tx h1", false},
		{"HEAD names no transaction", func(s *setup) { s.store.head = "h9" },
			"chain_invalid", "missing tx h9", false},
		{"two files with the same content", func(s *setup) {
			s.store.blobs = []chain.TxBlob{blob1, blob2, {Path: "s/tx/3_put.txpb", Bytes: []byte("tx1")}}
		}, "chain_invalid", "duplicate tx hash h1", false},
		{"patch does not apply", func(s *setup) { s.patcher.Err = errors.New("apply patch: missing path") },
			"rehydrate_failed", "apply patch: missing path", false},
		{"rebuilt document is empty", func(s *setup) { s.patcher.Out = nil },
			"rehydrate_failed", "document not found", false},
		{"document is not canonical JSON", func(s *setup) { s.canonicalizer.Err = errors.New("invalid JSON: duplicate key") },
			"canonicalize_failed", "invalid JSON: duplicate key", false},
		{"no transaction id", func(s *setup) { s.idGen.Err = errors.New("entropy source: boom") },
			"write_failed", "entropy source: boom", false},
		{"transaction does not encode", func(s *setup) { s.encoder.Err = errors.New("payload is required") },
			"write_failed", "payload is required", false},
		{"HEAD moved before the write", func(s *setup) { s.store.writeErr = domain.ErrHeadChanged },
			"write_failed", "stream head changed", true},
	}
	for _, tc := range cases {
		for _, dryRun := range []bool{false, true} {
			name := tc.name
			if dryRun {
				name += "/dry run"
			}
			t.Run(name, func(t *testing.T) {
				s := &setup{
					store:         &fakeSnapshotStore{head: "h2", blobs: []chain.TxBlob{blob1, blob2}},
					decoder:       fakes.MapDecoder{Txs: map[string]domain.Transaction{"tx1": put, "tx2": patch}},
					patcher:       fakes.Patcher{Out: []byte(`{"a":2}`)},
					canonicalizer: fakes.Canonicalizer{Out: []byte(`{"a":2}`)},
					encoder:       &fakes.Encoder{Out: []byte("encoded")},
					idGen:         fakes.IDs{ID: "01HSNAP"},
				}
				s.reader = s.store
				tc.mutate(s)
				service := NewSnapshotService(
					t.TempDir(),
					SnapshotPorts{Streams: fakeStreamLister{streams: []string{testStream}}, Read: s.reader, Write: s.store},
					chain.Codecs{
						Canonicalizer: s.canonicalizer,
						Encoder:       s.encoder,
						Decoder:       s.decoder,
						Patcher:       s.patcher,
						Hasher:        fakes.MapHasher{Values: map[string]string{"tx1": "h1", "tx2": "h2", "encoded": "h3"}},
						Clock:         fakes.Clock{At: time.Unix(0, 123)},
						IDs:           s.idGen,
					},
					domain.HistoryModeAppend,
				)

				result, err := service.Snapshot(context.Background(), SnapshotOptions{Threshold: 1, DryRun: dryRun})
				if err != nil {
					t.Fatalf("Snapshot: %v", err)
				}
				want := SnapshotResult{Streams: 1, Processed: 1, DryRun: dryRun,
					Issues: []chain.Issue{{StreamPath: testStream, Code: tc.code, Message: tc.message}}}
				if dryRun && tc.writeOnly {
					want = SnapshotResult{Streams: 1, Processed: 1, Planned: 1, DryRun: true}
				}
				if !reflect.DeepEqual(result, want) {
					t.Fatalf("result\n got %+v\nwant %+v", result, want)
				}
			})
		}
	}
}

// TestCharSnapshotValidatesOptionsInOrder pins the errors for bad input and
// their order: the threshold first, then the maximum, then the bound
// repository path, each before the streams are listed; and that a failing
// lister ends the run with its own error and a zero result.
func TestCharSnapshotValidatesOptionsInOrder(t *testing.T) {
	listErr := errors.New("list streams: boom")
	lister := fakeStreamLister{err: listErr}
	cases := []struct {
		name     string
		repoPath string
		opts     SnapshotOptions
		want     error
	}{
		{"zero threshold wins over everything", "", SnapshotOptions{Threshold: 0, Max: -1}, ErrInvalidThreshold},
		{"negative threshold", "repo", SnapshotOptions{Threshold: -5}, ErrInvalidThreshold},
		{"negative max wins over the path", " ", SnapshotOptions{Threshold: 1, Max: -1}, ErrInvalidMax},
		{"blank path", " \t", SnapshotOptions{Threshold: 1}, domain.ErrRepoPathRequired},
		{"lister fails", "repo", SnapshotOptions{Threshold: 1}, listErr},
	}
	for _, tc := range cases {
		service := NewSnapshotService(tc.repoPath, SnapshotPorts{Streams: lister, Read: &fakeSnapshotStore{}, Write: &fakeSnapshotStore{}}, fakeCodecs(), domain.HistoryModeAppend)
		result, err := service.Snapshot(context.Background(), tc.opts)
		if err != tc.want || !reflect.DeepEqual(result, SnapshotResult{}) {
			t.Errorf("%s: result %+v, err %v; want a zero result and %v", tc.name, result, err, tc.want)
		}
	}
}

// TestCharSnapshotCancellation pins how a cancelled context ends a run: it
// is noticed between streams, the context's own error is returned, and the
// result is the zero value even though the snapshots written before the
// cancellation stay written (the counts of the partial run are lost; a
// refactor that returned them, or that rolled the writes back, would change
// what callers see). With no stream to visit the cancellation is not noticed
// at all.
func TestCharSnapshotCancellation(t *testing.T) {
	const a, b = "documents/users/DOC_a", "documents/users/DOC_b"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := newCharStore(t)
	store.fill(a, 2)
	store.fill(b, 2)
	store.onWrite = cancel
	result, err := charRealSnapshotService(t.TempDir(), store, []string{a, b}, domain.HistoryModeAppend).Snapshot(ctx, SnapshotOptions{Threshold: 1})
	if err != context.Canceled || !reflect.DeepEqual(result, SnapshotResult{}) {
		t.Fatalf("result %+v, err %v; want a zero result and context.Canceled", result, err)
	}
	if len(store.writes) != 1 || store.writes[0].StreamPath != a {
		t.Fatalf("writes before the cancellation: %+v", store.writes)
	}

	cancelled, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	result, err = charRealSnapshotService(t.TempDir(), newCharStore(t), nil, domain.HistoryModeAppend).Snapshot(cancelled, SnapshotOptions{Threshold: 1})
	if err != nil || !reflect.DeepEqual(result, SnapshotResult{}) {
		t.Fatalf("no streams: result %+v, err %v", result, err)
	}
}
