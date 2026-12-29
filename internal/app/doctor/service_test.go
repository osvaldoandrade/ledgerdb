package doctor

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// testNow is the time of fixedClock. The tests of both files of the package
// compute from it the lock ages and maintenance times they expect, so they
// share it with the clock; nothing writes it.
var testNow = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

// fixedClock is a Clock stopped at testNow, so the staleness of a lock and
// the printed times do not depend on when the tests run.
type fixedClock struct{}

// Now returns testNow.
func (fixedClock) Now() time.Time { return testNow }

// mainHash is the commit refs/heads/main points to in healthy(), the only
// head fakeInspector.CommitsBehind accepts.
const mainHash = "1111111111111111111111111111111111111111"

// fakeInspector is a RepoInspector with scripted facts and errors. It
// differs from charInspector of the characterization tests in two ways:
// CommitsBehind fails for any head but mainHash, so a test notices a
// sidecar lag measured from the wrong commit, and it records no call. Like
// the git adapter's, it stands for an inspector bound to the repository of
// the service, so no call names one.
//
// Concurrency: Service calls it from the goroutine of Diagnose; each test
// owns its inspector.
type fakeInspector struct {
	facts      RepoFacts
	inspectErr error
	format     FormatFacts
	formatErr  error
	remote     RemoteFacts
	lag        LagFacts
}

// Inspect returns the scripted facts and their error.
func (f *fakeInspector) Inspect(context.Context) (RepoFacts, error) {
	return f.facts, f.inspectErr
}

// DetectFormat returns the scripted format facts and their error.
func (f *fakeInspector) DetectFormat(context.Context) (FormatFacts, error) {
	return f.format, f.formatErr
}

// Remote returns the scripted remote facts; it never fails.
func (f *fakeInspector) Remote(context.Context, string) (RemoteFacts, error) {
	return f.remote, nil
}

// CommitsBehind returns the scripted lag for a walk from mainHash, and an
// error naming head for a walk from any other commit. A failed walk is
// pinned by charInspector of the characterization tests.
func (f *fakeInspector) CommitsBehind(_ context.Context, _ string, head string, _ int) (LagFacts, error) {
	if head != mainHash {
		return LagFacts{}, errors.New("unexpected head " + head)
	}
	return f.lag, nil
}

// healthy returns an inspector describing a well-maintained repository:
// every check its facts drive is ok. Each call returns a new inspector, so
// a test may change its facts.
func healthy() *fakeInspector {
	return &fakeInspector{
		facts: RepoFacts{
			Main:     MainFacts{Exists: true, Hash: mainHash},
			Manifest: ManifestFacts{Present: true, Layout: "sharded", HistoryMode: "append"},
			Objects:  domain.ObjectStats{LooseObjects: 10, Packs: 2, IdxBytes: 1 << 20},
			GCAuto:   GCAutoFacts{Set: true, Value: "0"},
			Maintenance: &domain.MaintenanceRecord{
				Status: domain.MaintenanceOK, Strategy: "geometric", FinishedAt: testNow.Add(-time.Hour),
			},
		},
		format: FormatFacts{Found: true, Layout: "sharded", HistoryMode: "append"},
		remote: RemoteFacts{Present: true, Hash: mainHash},
	}
}

// checkByName returns the check of report called name, and fails the test
// when the report has none.
//
// Time: O(c) | Space: O(1), where c is the number of checks of report.
func checkByName(t *testing.T, report Report, name string) Check {
	t.Helper()
	for _, check := range report.Checks {
		if check.Name == name {
			return check
		}
	}
	t.Fatalf("check %q missing from %+v", name, report.Checks)
	return Check{}
}

// diagnose runs a diagnosis with the fixed clock by a service bound to a new
// temporary directory, which the fakes never read, and fails the test when
// Diagnose returns an error.
//
// Time: O(L·log L), plus one temporary directory | Space: O(L), where L is
// the number of lock files the inspector reports.
func diagnose(t *testing.T, inspector *fakeInspector, probe SidecarProbe, opts Options) Report {
	t.Helper()
	report, err := NewService(t.TempDir(), Ports{Inspector: inspector, Sidecar: probe, Clock: fixedClock{}}).Diagnose(context.Background(), opts)
	if err != nil {
		t.Fatalf("Diagnose: %v", err)
	}
	return report
}

// TestDiagnoseHealthyRepositoryIsOK checks that a well-maintained repository
// without a sidecar gets an ok report with the eight checks in their order,
// all ok, no sidecar facts, and the clock's time and the default tracking
// ref filled in: a healthy repository must not make `doctor` exit non-zero.
func TestDiagnoseHealthyRepositoryIsOK(t *testing.T) {
	report := diagnose(t, healthy(), nil, Options{})
	if report.Status != StatusOK {
		t.Fatalf("expected ok, got %s: %+v", report.Status, report.Checks)
	}
	want := []string{CheckMainRef, CheckManifest, CheckLooseObjects, CheckPacks,
		CheckStaleLocks, CheckGCAuto, CheckRemote, CheckMaintenance}
	if len(report.Checks) != len(want) {
		t.Fatalf("unexpected checks %+v", report.Checks)
	}
	for i, name := range want {
		if report.Checks[i].Name != name || report.Checks[i].Status != StatusOK {
			t.Fatalf("check %d = %+v, want %s ok", i, report.Checks[i], name)
		}
	}
	if report.Sidecar != nil || !report.CheckedAt.Equal(testNow) || report.Remote.TrackingRef != RemoteTrackingRef {
		t.Fatalf("unexpected report details %+v", report)
	}
}

// TestDiagnoseThresholdsAndSeverities checks, one problem at a time, the
// status of the check the problem drives, a key part of its message, and
// that the overall status is at least as bad: each problem must reach the
// operator under the right check and move the exit code.
func TestDiagnoseThresholdsAndSeverities(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(f *fakeInspector)
		check  string
		status Status
		text   string
	}{
		{"main unreadable", func(f *fakeInspector) { f.facts.Main = MainFacts{Error: "ref holds an invalid value"} }, CheckMainRef, StatusCritical, "invalid value"},
		{"empty repository", func(f *fakeInspector) { f.facts.Main = MainFacts{} }, CheckMainRef, StatusOK, "no commits"},
		{"manifest missing with documents", func(f *fakeInspector) { f.facts.Manifest = ManifestFacts{} }, CheckManifest, StatusWarn, "repair manifest"},
		{"manifest missing without documents", func(f *fakeInspector) {
			f.facts.Manifest = ManifestFacts{}
			f.format = FormatFacts{}
		}, CheckManifest, StatusWarn, "could not be inferred"},
		{"manifest mismatch", func(f *fakeInspector) { f.format.Layout = "flat" }, CheckManifest, StatusCritical, "wrong layout"},
		{"format ambiguous", func(f *fakeInspector) { f.formatErr = errors.New("collections disagree") }, CheckManifest, StatusCritical, "collections disagree"},
		{"manifest invalid", func(f *fakeInspector) { f.facts.Manifest.Error = "bad version" }, CheckManifest, StatusCritical, "invalid"},
		{"loose warn", func(f *fakeInspector) { f.facts.Objects.LooseObjects = LooseObjectsWarn }, CheckLooseObjects, StatusWarn, "maintenance run"},
		{"loose critical", func(f *fakeInspector) { f.facts.Objects.LooseObjects = LooseObjectsCritical }, CheckLooseObjects, StatusCritical, "maintenance run"},
		{"packs warn", func(f *fakeInspector) { f.facts.Objects.Packs = PacksWarn }, CheckPacks, StatusWarn, "probes each pack"},
		{"packs critical", func(f *fakeInspector) { f.facts.Objects.Packs = PacksCritical }, CheckPacks, StatusCritical, "probes each pack"},
		{"stale lock", func(f *fakeInspector) {
			f.facts.LockFiles = []LockFile{
				{Path: "refs/heads/main.lock", ModTime: testNow.Add(-time.Hour)},
				{Path: "packed-refs.lock", ModTime: testNow.Add(-time.Second)},
			}
		}, CheckStaleLocks, StatusWarn, "refs/heads/main.lock"},
		{"fresh lock only", func(f *fakeInspector) {
			f.facts.LockFiles = []LockFile{{Path: "refs/heads/main.lock", ModTime: testNow.Add(-time.Second)}}
		}, CheckStaleLocks, StatusOK, "no stale"},
		{"gc.auto unset", func(f *fakeInspector) { f.facts.GCAuto = GCAutoFacts{} }, CheckGCAuto, StatusWarn, "git config gc.auto 0"},
		{"gc.auto enabled", func(f *fakeInspector) { f.facts.GCAuto = GCAutoFacts{Set: true, Value: "6700"} }, CheckGCAuto, StatusWarn, "gc.auto=6700"},
		{"no tracking ref", func(f *fakeInspector) { f.remote = RemoteFacts{} }, CheckRemote, StatusOK, "no remote tracking ref"},
		{"diverged", func(f *fakeInspector) { f.remote = RemoteFacts{Present: true, Ahead: 2, Behind: 3} }, CheckRemote, StatusWarn, "2 commit(s) ahead and 3 behind"},
		{"local missing", func(f *fakeInspector) { f.remote = RemoteFacts{Present: true, LocalMissing: true} }, CheckRemote, StatusWarn, "ledgerdb sync"},
		{"amend in step with the remote", func(f *fakeInspector) {
			f.facts.Manifest.HistoryMode, f.format.HistoryMode = "amend", "amend"
			f.remote = RemoteFacts{Present: true}
		}, CheckRemote, StatusWarn, "history mode amend"},
		{"amend diverged", func(f *fakeInspector) {
			f.facts.Manifest.HistoryMode, f.format.HistoryMode = "amend", "amend"
			f.remote = RemoteFacts{Present: true, Ahead: 1, Behind: 3}
		}, CheckRemote, StatusWarn, "1 commit(s) ahead and 3 behind: resolve with `ledgerdb sync --on-conflict theirs|ours`"},
		{"amend without a remote", func(f *fakeInspector) {
			f.facts.Manifest.HistoryMode, f.format.HistoryMode = "amend", "amend"
			f.remote = RemoteFacts{}
		}, CheckRemote, StatusOK, "no remote tracking ref"},
		{"maintenance failed", func(f *fakeInspector) {
			f.facts.Maintenance = &domain.MaintenanceRecord{Status: domain.MaintenanceFailed, Error: "disk full", FinishedAt: testNow}
		}, CheckMaintenance, StatusWarn, "disk full"},
		{"maintenance never ran", func(f *fakeInspector) { f.facts.Maintenance = nil }, CheckMaintenance, StatusOK, "never ran"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := healthy()
			tc.mutate(inspector)
			report := diagnose(t, inspector, nil, Options{})
			check := checkByName(t, report, tc.check)
			if check.Status != tc.status || !strings.Contains(check.Message, tc.text) {
				t.Fatalf("%s = %+v, want %s containing %q", tc.check, check, tc.status, tc.text)
			}
			if report.Status.rank() < tc.status.rank() {
				t.Fatalf("overall %s must be at least %s", report.Status, tc.status)
			}
		})
	}
}

// TestDiagnoseSidecarLag checks the sidecar check in each state the probe
// and the history walk can report (at main, missing, never synced, behind,
// far behind, unknown commit, not an ancestor, amend mode, unreadable): its
// status, its message, the lag recorded in the report and its place right
// before the maintenance check. A sidecar that silently lags main serves
// stale queries.
func TestDiagnoseSidecarLag(t *testing.T) {
	cases := []struct {
		name     string
		head     SidecarHead
		probeErr error
		lag      LagFacts
		mode     string
		status   Status
		behind   int
		text     string
	}{
		{"at main", SidecarHead{Exists: true, LastCommit: mainHash}, nil, LagFacts{}, "append", StatusOK, 0, "at main"},
		{"missing", SidecarHead{}, nil, LagFacts{}, "append", StatusWarn, -1, "not found"},
		{"never synced", SidecarHead{Exists: true}, nil, LagFacts{}, "append", StatusWarn, -1, "never synced"},
		{"behind", SidecarHead{Exists: true, LastCommit: "2222"}, nil, LagFacts{Commits: 7, Found: true, AncestorKnown: true}, "append", StatusWarn, 7, "7 commit(s) behind"},
		{"far behind", SidecarHead{Exists: true, LastCommit: "2222"}, nil, LagFacts{Commits: SidecarLagWalkLimit, Truncated: true, AncestorKnown: true}, "append", StatusWarn, -1, "more than"},
		{"unknown commit", SidecarHead{Exists: true, LastCommit: "2222"}, nil, LagFacts{}, "append", StatusCritical, -1, "unknown commit"},
		{"not ancestor", SidecarHead{Exists: true, LastCommit: "2222"}, nil, LagFacts{AncestorKnown: true}, "append", StatusCritical, -1, "not an ancestor"},
		{"amend rewrites", SidecarHead{Exists: true, LastCommit: "2222"}, nil, LagFacts{AncestorKnown: true}, "amend", StatusWarn, -1, "amend mode"},
		{"unreadable", SidecarHead{}, errors.New("no such table: ledger_index_state"), LagFacts{}, "append", StatusCritical, -1, "no such table"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := healthy()
			inspector.facts.Manifest.HistoryMode = tc.mode
			inspector.format.HistoryMode = tc.mode
			inspector.lag = tc.lag
			report := diagnose(t, inspector, &charProbe{head: tc.head, err: tc.probeErr}, Options{DBPath: "/x/index.db"})
			check := checkByName(t, report, CheckSidecar)
			if check.Status != tc.status || !strings.Contains(check.Message, tc.text) {
				t.Fatalf("sidecar = %+v, want %s containing %q", check, tc.status, tc.text)
			}
			if report.Sidecar == nil || report.Sidecar.BehindCommits != tc.behind || report.Sidecar.Path != "/x/index.db" {
				t.Fatalf("unexpected sidecar facts %+v", report.Sidecar)
			}
			// The sidecar check sits right before the maintenance check.
			if report.Checks[len(report.Checks)-2].Name != CheckSidecar {
				t.Fatalf("unexpected check order %+v", report.Checks)
			}
		})
	}
}

// TestDiagnoseFailsOnlyWhenRepositoryCannotBeInspected checks the two ways
// Diagnose itself fails: a repository the inspector cannot inspect and a
// service bound to an empty path. Every other problem must become a check,
// so that `doctor` still prints a report for a damaged repository.
func TestDiagnoseFailsOnlyWhenRepositoryCannotBeInspected(t *testing.T) {
	inspector := healthy()
	inspector.inspectErr = errors.New("not a git repository")
	if _, err := NewService(t.TempDir(), Ports{Inspector: inspector, Clock: fixedClock{}}).Diagnose(context.Background(), Options{}); err == nil {
		t.Fatal("expected an error")
	}
	if _, err := NewService("", Ports{Inspector: healthy(), Clock: fixedClock{}}).Diagnose(context.Background(), Options{}); err == nil {
		t.Fatal("expected an error for an empty path")
	}
}
