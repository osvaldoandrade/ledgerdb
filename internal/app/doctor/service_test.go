package doctor

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
)

var testNow = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

type fixedClock struct{}

func (fixedClock) Now() time.Time { return testNow }

const mainHash = "1111111111111111111111111111111111111111"

type fakeInspector struct {
	facts      RepoFacts
	inspectErr error
	format     FormatFacts
	formatErr  error
	remote     RemoteFacts
	lag        LagFacts
	lagErr     error
	lagCalls   int
}

func (f *fakeInspector) Inspect(context.Context, string) (RepoFacts, error) {
	return f.facts, f.inspectErr
}

func (f *fakeInspector) DetectFormat(context.Context, string) (FormatFacts, error) {
	return f.format, f.formatErr
}

func (f *fakeInspector) Remote(context.Context, string, string) (RemoteFacts, error) {
	return f.remote, nil
}

func (f *fakeInspector) CommitsBehind(_ context.Context, _ string, _ string, head string, _ int) (LagFacts, error) {
	f.lagCalls++
	if head != mainHash {
		return LagFacts{}, errors.New("unexpected head " + head)
	}
	return f.lag, f.lagErr
}

type fakeProbe struct {
	head SidecarHead
	err  error
}

func (f fakeProbe) IndexHead(context.Context, string) (SidecarHead, error) {
	return f.head, f.err
}

// healthy returns an inspector describing a well-maintained repository.
func healthy() *fakeInspector {
	return &fakeInspector{
		facts: RepoFacts{
			Main:     MainFacts{Exists: true, Hash: mainHash},
			Manifest: ManifestFacts{Present: true, Layout: "sharded", HistoryMode: "append"},
			Objects:  maintenance.ObjectStats{LooseObjects: 10, Packs: 2, IdxBytes: 1 << 20},
			GCAuto:   GCAutoFacts{Set: true, Value: "0"},
			Maintenance: &maintenance.Record{
				Status: maintenance.RunOK, Strategy: "geometric", FinishedAt: testNow.Add(-time.Hour),
			},
		},
		format: FormatFacts{Found: true, Layout: "sharded", HistoryMode: "append"},
		remote: RemoteFacts{Present: true, Hash: mainHash},
	}
}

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

func diagnose(t *testing.T, inspector *fakeInspector, probe SidecarProbe, opts Options) Report {
	t.Helper()
	report, err := NewService(inspector, probe, fixedClock{}).Diagnose(context.Background(), t.TempDir(), opts)
	if err != nil {
		t.Fatalf("Diagnose: %v", err)
	}
	return report
}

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
			f.facts.Maintenance = &maintenance.Record{Status: maintenance.RunFailed, Error: "disk full", FinishedAt: testNow}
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
			report := diagnose(t, inspector, fakeProbe{head: tc.head, err: tc.probeErr}, Options{DBPath: "/x/index.db"})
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

func TestDiagnoseFailsOnlyWhenRepositoryCannotBeInspected(t *testing.T) {
	inspector := healthy()
	inspector.inspectErr = errors.New("not a git repository")
	if _, err := NewService(inspector, nil, fixedClock{}).Diagnose(context.Background(), t.TempDir(), Options{}); err == nil {
		t.Fatal("expected an error")
	}
	if _, err := NewService(healthy(), nil, fixedClock{}).Diagnose(context.Background(), "", Options{}); err == nil {
		t.Fatal("expected an error for an empty path")
	}
}
