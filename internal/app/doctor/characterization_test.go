package doctor

// Characterization tests: they pin the report `ledgerdb doctor` and the SDK's
// Doctor build today: the name, status and exact message of every check in
// every state it can take, the thresholds at their boundaries, the order of
// the checks, the overall status and the facts copied into the report.
// Operators read these messages and scripts read the JSON made from them, so
// a refactor of the package (or of how the CLI and the SDK build the service)
// must not change one of them. New helpers carry the prefix "char"; testNow
// (the time of the clock, a fakes.Clock), mainHash, the healthy repository
// and checkByName come from service_test.go, whose tests use charProbe in
// turn.

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

const (
	// charStaleCommit is the commit a stale sidecar says it indexed: any
	// commit but mainHash.
	charStaleCommit = "2222222222222222222222222222222222222222"
	// charDBPath is the sidecar path the tests pass; the probe is a fake,
	// so nothing exists there.
	charDBPath = "/x/index.db"
)

// charInspector is a RepoInspector that can fail on every port and records
// the arguments of each call, which the characterization tests compare.
// Unlike fakeInspector of service_test.go it accepts a history walk from any
// head. Like the git adapter's, it stands for an inspector bound to the
// repository of the service, so no call names one.
//
// Concurrency: the record of calls is not guarded. Service calls the ports
// from the goroutine of Diagnose, one at a time, and each test owns its
// inspector.
type charInspector struct {
	facts      RepoFacts
	inspectErr error
	format     FormatFacts
	formatErr  error
	remote     RemoteFacts
	remoteErr  error
	lag        LagFacts
	lagErr     error
	calls      []string
}

// Inspect records the call and returns the scripted facts and their error.
func (f *charInspector) Inspect(context.Context) (RepoFacts, error) {
	f.calls = append(f.calls, "inspect")
	return f.facts, f.inspectErr
}

// DetectFormat records the call and returns the scripted format facts and
// their error.
func (f *charInspector) DetectFormat(context.Context) (FormatFacts, error) {
	f.calls = append(f.calls, "format")
	return f.format, f.formatErr
}

// Remote records the call with the hash of main it was given and returns
// the scripted remote facts and their error.
func (f *charInspector) Remote(_ context.Context, mainHash string) (RemoteFacts, error) {
	f.calls = append(f.calls, "remote main="+mainHash)
	return f.remote, f.remoteErr
}

// CommitsBehind records the call with all its arguments and returns the
// scripted lag and its error.
func (f *charInspector) CommitsBehind(_ context.Context, ancestor, head string, limit int) (LagFacts, error) {
	f.calls = append(f.calls, fmt.Sprintf("lag ancestor=%s head=%s limit=%d", ancestor, head, limit))
	return f.lag, f.lagErr
}

// charProbe is a SidecarProbe that returns a scripted head and error and
// records the path it was asked about. The tests of service_test.go use it
// too, and ignore the record. Concurrency: as charInspector.
type charProbe struct {
	head  SidecarHead
	err   error
	paths []string
}

// IndexHead records dbPath and returns the scripted head and its error.
func (p *charProbe) IndexHead(_ context.Context, dbPath string) (SidecarHead, error) {
	p.paths = append(p.paths, dbPath)
	return p.head, p.err
}

// charHealthy describes the well-maintained repository of healthy(), as a
// new charInspector on each call.
func charHealthy() *charInspector {
	h := healthy()
	return &charInspector{facts: h.facts, format: h.format, remote: h.remote}
}

// charDiagnose runs a diagnosis with the fixed clock by a service bound to a
// new temporary directory, made absolute as a driver resolves a repository
// path, and returns the report and that path, which the report must name.
// It fails the test when Diagnose returns an error.
//
// Time: O(L·log L), plus one temporary directory | Space: O(L), where L is
// the number of lock files the inspector reports.
func charDiagnose(t *testing.T, inspector RepoInspector, probe SidecarProbe, opts Options) (Report, string) {
	t.Helper()
	repoPath, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatalf("Abs: %v", err)
	}
	report, err := NewService(repoPath, Ports{Inspector: inspector, Sidecar: probe, Clock: fakes.Clock{At: testNow}}).Diagnose(context.Background(), opts)
	if err != nil {
		t.Fatalf("Diagnose: %v", err)
	}
	return report, repoPath
}

// charWant compares one check of a report with its expected value.
func charWant(t *testing.T, report Report, want Check) {
	t.Helper()
	if got := checkByName(t, report, want.Name); got != want {
		t.Fatalf("check %s\n got %+v\nwant %+v", want.Name, got, want)
	}
}

// TestCharConstants pins the exported names and numbers of the package: the
// check names and statuses are keys of the JSON output, the thresholds are
// printed by `doctor --help` and decide the exit code, and the tracking ref
// and walk limit are what the git adapter is asked for. A refactor that
// renamed or retuned one would change the contract without failing to build.
func TestCharConstants(t *testing.T) {
	strs := []struct{ got, want string }{
		{string(StatusOK), "ok"},
		{string(StatusWarn), "warn"},
		{string(StatusCritical), "critical"},
		{CheckMainRef, "main_ref"},
		{CheckManifest, "manifest"},
		{CheckLooseObjects, "loose_objects"},
		{CheckPacks, "packs"},
		{CheckStaleLocks, "stale_locks"},
		{CheckGCAuto, "gc_auto"},
		{CheckRemote, "remote"},
		{CheckSidecar, "sidecar"},
		{CheckMaintenance, "maintenance"},
		{RemoteTrackingRef, "refs/remotes/origin/main"},
	}
	for _, tc := range strs {
		if tc.got != tc.want {
			t.Errorf("constant %q, want %q", tc.got, tc.want)
		}
	}
	nums := []struct {
		name      string
		got, want int64
	}{
		{"LooseObjectsWarn", LooseObjectsWarn, 5000},
		{"LooseObjectsCritical", LooseObjectsCritical, 50000},
		{"PacksWarn", PacksWarn, 64},
		{"PacksCritical", PacksCritical, 256},
		{"StaleLockAge", int64(StaleLockAge), int64(30 * time.Second)},
		{"SidecarLagWalkLimit", SidecarLagWalkLimit, 100000},
	}
	for _, tc := range nums {
		if tc.got != tc.want {
			t.Errorf("%s = %d, want %d", tc.name, tc.got, tc.want)
		}
	}
}

// TestCharHealthyReport pins the complete report of a healthy repository
// without a sidecar: every field (the repository path is the bound one), the
// eight checks in their order with their messages, an empty (not nil) list
// of stale locks, the default tracking ref filled in, and the ports called in
// order with the arguments each received (the hash of main for the remote
// comparison; the inspector is bound to the repository, so no call names
// it). The verdict on db.yaml against the documents is "consistent", and no
// check of a healthy repository has a remedy.
func TestCharHealthyReport(t *testing.T) {
	inspector := charHealthy()
	report, repoPath := charDiagnose(t, inspector, nil, Options{})
	consistent := true

	want := Report{
		Status:    StatusOK,
		RepoPath:  repoPath,
		CheckedAt: testNow,
		Checks: []Check{
			{CheckMainRef, StatusOK, "refs/heads/main at 111111111111", RemedyNone},
			{CheckManifest, StatusOK, "db.yaml sharded/append matches the documents", RemedyNone},
			{CheckLooseObjects, StatusOK, "10 loose objects (0.0 MiB)", RemedyNone},
			{CheckPacks, StatusOK, "2 packs (0.0 MiB)", RemedyNone},
			{CheckStaleLocks, StatusOK, "no stale lock files", RemedyNone},
			{CheckGCAuto, StatusOK, "gc.auto=0 (maintenance is explicit)", RemedyNone},
			{CheckRemote, StatusOK, "in sync with refs/remotes/origin/main", RemedyNone},
			{CheckMaintenance, StatusOK, "last maintenance run at 2026-12-20T11:00:00Z (geometric): 0 -> 0 loose objects", RemedyNone},
		},
		Main:        MainFacts{Exists: true, Hash: mainHash},
		Manifest:    ManifestFacts{Present: true, Layout: "sharded", HistoryMode: "append"},
		Format:      FormatFacts{Found: true, Layout: "sharded", HistoryMode: "append"},
		Consistent:  &consistent,
		Objects:     domain.ObjectStats{LooseObjects: 10, Packs: 2, IdxBytes: 1 << 20},
		StaleLocks:  []LockFile{},
		GCAuto:      GCAutoFacts{Set: true, Value: "0"},
		Remote:      RemoteFacts{TrackingRef: "refs/remotes/origin/main", Present: true, Hash: mainHash},
		Maintenance: inspector.facts.Maintenance,
	}
	if !reflect.DeepEqual(report, want) {
		t.Fatalf("report\n got %+v\nwant %+v", report, want)
	}
	if report.Maintenance != inspector.facts.Maintenance {
		t.Fatal("the report must carry the inspector's maintenance record itself")
	}
	wantCalls := []string{"inspect", "format", "remote main=" + mainHash}
	if !reflect.DeepEqual(inspector.calls, wantCalls) {
		t.Fatalf("port calls %q, want %q", inspector.calls, wantCalls)
	}
}

// TestCharBrokenReport pins the complete report of a repository where
// everything is wrong at once, including the two ports whose failure becomes
// facts instead of an error (DetectFormat and Remote): each check takes its
// worst message, the overall status is critical, and the sidecar check sits
// between remote and maintenance.
func TestCharBrokenReport(t *testing.T) {
	lockTime := testNow.Add(-time.Minute)
	inspector := &charInspector{
		facts: RepoFacts{
			Main:             MainFacts{Error: "reference has an invalid value"},
			Manifest:         ManifestFacts{Error: "parse manifest version: bad"},
			Objects:          domain.ObjectStats{LooseObjects: 50000, LooseBytes: 5 << 20, Packs: 256, PackBytes: 3 << 30},
			LockFiles:        []LockFile{{Path: "refs/heads/main.lock", ModTime: lockTime}},
			GCAuto:           GCAutoFacts{Error: "open config: permission denied"},
			MaintenanceError: "unexpected end of JSON input",
		},
		formatErr: errors.New("collections disagree"),
		remoteErr: errors.New("resolve refs/remotes/origin/main: boom"),
	}
	probe := &charProbe{err: errors.New("database is locked")}
	report, repoPath := charDiagnose(t, inspector, probe, Options{DBPath: charDBPath})

	want := Report{
		Status:    StatusCritical,
		RepoPath:  repoPath,
		CheckedAt: testNow,
		Checks: []Check{
			{CheckMainRef, StatusCritical, "refs/heads/main is unusable: reference has an invalid value", RemedyNone},
			{CheckManifest, StatusCritical, "db.yaml is invalid: parse manifest version: bad", RemedyNone},
			{CheckLooseObjects, StatusCritical, "50000 loose objects (5.0 MiB): run `ledgerdb maintenance run`", RemedyMaintenanceRun},
			{CheckPacks, StatusCritical, "256 packs (3072.0 MiB): every object lookup probes each pack; run `ledgerdb maintenance run`", RemedyMaintenanceRun},
			{CheckStaleLocks, StatusWarn, "1 stale lock file(s) left by a crashed git process (refs/heads/main.lock); remove them if no git process is running", RemedyRemoveStaleLocks},
			{CheckGCAuto, StatusWarn, "cannot read the repository config: open config: permission denied", RemedyNone},
			{CheckRemote, StatusWarn, "cannot compare with refs/remotes/origin/main: resolve refs/remotes/origin/main: boom", RemedyNone},
			{CheckSidecar, StatusCritical, "cannot read the index sidecar: database is locked", RemedyNone},
			{CheckMaintenance, StatusWarn, "cannot read the maintenance record: unexpected end of JSON input", RemedyNone},
		},
		Main:             MainFacts{Error: "reference has an invalid value"},
		Manifest:         ManifestFacts{Error: "parse manifest version: bad"},
		Format:           FormatFacts{Error: "collections disagree"},
		Objects:          domain.ObjectStats{LooseObjects: 50000, LooseBytes: 5 << 20, Packs: 256, PackBytes: 3 << 30},
		StaleLocks:       []LockFile{{Path: "refs/heads/main.lock", ModTime: lockTime, Age: time.Minute}},
		GCAuto:           GCAutoFacts{Error: "open config: permission denied"},
		Remote:           RemoteFacts{TrackingRef: "refs/remotes/origin/main", Error: "resolve refs/remotes/origin/main: boom"},
		Sidecar:          &SidecarFacts{Path: charDBPath, BehindCommits: -1, Error: "database is locked"},
		MaintenanceError: "unexpected end of JSON input",
	}
	if !reflect.DeepEqual(report, want) {
		t.Fatalf("report\n got %+v\nwant %+v", report, want)
	}
	// The remote comparison is asked for with the (empty) hash of main.
	wantCalls := []string{"inspect", "format", "remote main="}
	if !reflect.DeepEqual(inspector.calls, wantCalls) {
		t.Fatalf("port calls %q, want %q", inspector.calls, wantCalls)
	}
}

// TestCharMainRefCheck pins the three messages of the main_ref check and
// their precedence: an error wins over everything, a missing ref is not a
// problem (an empty repository), and the hash is cut to 12 characters.
func TestCharMainRefCheck(t *testing.T) {
	cases := []struct {
		name string
		main MainFacts
		want Check
	}{
		{"at a commit", MainFacts{Exists: true, Hash: "0123456789abcdef0123456789abcdef01234567"}, Check{CheckMainRef, StatusOK, "refs/heads/main at 0123456789ab", RemedyNone}},
		{"short hash is kept whole", MainFacts{Exists: true, Hash: "0123456789ab"}, Check{CheckMainRef, StatusOK, "refs/heads/main at 0123456789ab", RemedyNone}},
		{"no commits", MainFacts{}, Check{CheckMainRef, StatusOK, "no commits yet", RemedyNone}},
		{"hash without the ref", MainFacts{Hash: mainHash}, Check{CheckMainRef, StatusOK, "no commits yet", RemedyNone}},
		{"unusable", MainFacts{Error: "ref holds an invalid value"}, Check{CheckMainRef, StatusCritical, "refs/heads/main is unusable: ref holds an invalid value", RemedyNone}},
		{"error wins over the hash", MainFacts{Exists: true, Hash: mainHash, Error: "points to a missing commit"}, Check{CheckMainRef, StatusCritical, "refs/heads/main is unusable: points to a missing commit", RemedyNone}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := charHealthy()
			inspector.facts.Main = tc.main
			report, _ := charDiagnose(t, inspector, nil, Options{})
			charWant(t, report, tc.want)
			if report.Main != tc.main {
				t.Fatalf("report.Main = %+v, want %+v", report.Main, tc.main)
			}
		})
	}
}

// TestCharManifestCheck pins the messages of the manifest check and the
// order in which its conditions are tested: an invalid db.yaml first, then a
// format that cannot be inferred (a failing DetectFormat port counts as
// that), then a mismatch, a match, a manifest without detectable documents, a
// missing manifest with documents, and nothing at all. The mismatch message
// says "wrong layout" also when only the history mode differs.
//
// A format port that fails for another reason than documents that disagree
// (here "walk tree: boom", an I/O error) keeps the critical status and the
// cause, without the advice to run `ledgerdb repair manifest`, which it got
// until the check told the two apart: the repair reads the same tree.
// TestDiagnoseAdvisesRepairOnlyForAmbiguousFormat has the other side.
func TestCharManifestCheck(t *testing.T) {
	present := ManifestFacts{Present: true, Layout: "sharded", HistoryMode: "append"}
	found := FormatFacts{Found: true, Layout: "sharded", HistoryMode: "append"}
	cases := []struct {
		name      string
		manifest  ManifestFacts
		format    FormatFacts
		formatErr error
		want      Check
	}{
		{"match", present, found, nil,
			Check{CheckManifest, StatusOK, "db.yaml sharded/append matches the documents", RemedyNone}},
		{"layout mismatch", present, FormatFacts{Found: true, Layout: "flat", HistoryMode: "append"}, nil,
			Check{CheckManifest, StatusCritical, "db.yaml declares sharded/append but documents use flat/append: writes would use the wrong layout", RemedyNone}},
		{"history mode mismatch", present, FormatFacts{Found: true, Layout: "sharded", HistoryMode: "amend"}, nil,
			Check{CheckManifest, StatusCritical, "db.yaml declares sharded/append but documents use sharded/amend: writes would use the wrong layout", RemedyNone}},
		{"manifest without documents", present, FormatFacts{}, nil,
			Check{CheckManifest, StatusOK, "db.yaml sharded/append (format not detected from documents)", RemedyNone}},
		{"documents without manifest", ManifestFacts{}, found, nil,
			Check{CheckManifest, StatusWarn, "db.yaml missing; documents use sharded/append (run `ledgerdb repair manifest`)", RemedyRepairManifest}},
		{"neither", ManifestFacts{}, FormatFacts{}, nil,
			Check{CheckManifest, StatusWarn, "db.yaml missing and the format could not be inferred from documents", RemedyNone}},
		{"invalid manifest", ManifestFacts{Present: true, Layout: "sharded", HistoryMode: "append", Error: "bad version"}, found, nil,
			Check{CheckManifest, StatusCritical, "db.yaml is invalid: bad version", RemedyNone}},
		{"ambiguous format in the facts", present, FormatFacts{Error: "collections disagree"}, nil,
			Check{CheckManifest, StatusCritical, "cannot infer the stream format from documents: collections disagree (run `ledgerdb repair manifest`)", RemedyRepairManifest}},
		{"format port fails", present, found, errors.New("walk tree: boom"),
			Check{CheckManifest, StatusCritical, "cannot infer the stream format from documents: walk tree: boom", RemedyNone}},
		{"invalid manifest wins over an ambiguous format", ManifestFacts{Error: "bad version"}, FormatFacts{}, errors.New("collections disagree"),
			Check{CheckManifest, StatusCritical, "db.yaml is invalid: bad version", RemedyNone}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := charHealthy()
			inspector.facts.Manifest, inspector.format, inspector.formatErr = tc.manifest, tc.format, tc.formatErr
			report, _ := charDiagnose(t, inspector, nil, Options{})
			charWant(t, report, tc.want)
			wantFormat := tc.format
			if tc.formatErr != nil {
				// A failing port leaves only its message in the report.
				wantFormat = FormatFacts{Error: tc.formatErr.Error()}
			}
			if report.Format != wantFormat || report.Manifest != tc.manifest {
				t.Fatalf("facts: format %+v manifest %+v, want %+v and %+v", report.Format, report.Manifest, wantFormat, tc.manifest)
			}
		})
	}
}

// TestCharObjectThresholds pins the loose object and pack checks just below,
// at and just above each threshold (the limits are inclusive), their two
// message forms and the size printed in MiB with one decimal whatever the
// magnitude. `doctor` exits non-zero from these statuses.
func TestCharObjectThresholds(t *testing.T) {
	const looseHint = ": run `ledgerdb maintenance run`"
	const packHint = ": every object lookup probes each pack; run `ledgerdb maintenance run`"
	cases := []struct {
		name  string
		stats domain.ObjectStats
		want  Check
	}{
		{"no loose objects", domain.ObjectStats{}, Check{CheckLooseObjects, StatusOK, "0 loose objects (0.0 MiB)", RemedyNone}},
		{"loose below warn", domain.ObjectStats{LooseObjects: 4999, LooseBytes: 1572864}, Check{CheckLooseObjects, StatusOK, "4999 loose objects (1.5 MiB)", RemedyNone}},
		{"loose at warn", domain.ObjectStats{LooseObjects: 5000, LooseBytes: 1572864}, Check{CheckLooseObjects, StatusWarn, "5000 loose objects (1.5 MiB)" + looseHint, RemedyMaintenanceRun}},
		{"loose above warn", domain.ObjectStats{LooseObjects: 5001}, Check{CheckLooseObjects, StatusWarn, "5001 loose objects (0.0 MiB)" + looseHint, RemedyMaintenanceRun}},
		{"loose below critical", domain.ObjectStats{LooseObjects: 49999, LooseBytes: 1 << 30}, Check{CheckLooseObjects, StatusWarn, "49999 loose objects (1024.0 MiB)" + looseHint, RemedyMaintenanceRun}},
		{"loose at critical", domain.ObjectStats{LooseObjects: 50000, LooseBytes: 1 << 30}, Check{CheckLooseObjects, StatusCritical, "50000 loose objects (1024.0 MiB)" + looseHint, RemedyMaintenanceRun}},
		{"loose above critical", domain.ObjectStats{LooseObjects: 50001}, Check{CheckLooseObjects, StatusCritical, "50001 loose objects (0.0 MiB)" + looseHint, RemedyMaintenanceRun}},

		{"no packs", domain.ObjectStats{}, Check{CheckPacks, StatusOK, "0 packs (0.0 MiB)", RemedyNone}},
		{"packs below warn", domain.ObjectStats{Packs: 63, PackBytes: 104858}, Check{CheckPacks, StatusOK, "63 packs (0.1 MiB)", RemedyNone}},
		{"packs at warn", domain.ObjectStats{Packs: 64, PackBytes: 104858}, Check{CheckPacks, StatusWarn, "64 packs (0.1 MiB)" + packHint, RemedyMaintenanceRun}},
		{"packs above warn", domain.ObjectStats{Packs: 65}, Check{CheckPacks, StatusWarn, "65 packs (0.0 MiB)" + packHint, RemedyMaintenanceRun}},
		{"packs below critical", domain.ObjectStats{Packs: 255, PackBytes: 5 << 30}, Check{CheckPacks, StatusWarn, "255 packs (5120.0 MiB)" + packHint, RemedyMaintenanceRun}},
		{"packs at critical", domain.ObjectStats{Packs: 256, PackBytes: 5 << 30}, Check{CheckPacks, StatusCritical, "256 packs (5120.0 MiB)" + packHint, RemedyMaintenanceRun}},
		{"packs above critical", domain.ObjectStats{Packs: 257}, Check{CheckPacks, StatusCritical, "257 packs (0.0 MiB)" + packHint, RemedyMaintenanceRun}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := charHealthy()
			inspector.facts.Objects = tc.stats
			report, _ := charDiagnose(t, inspector, nil, Options{})
			charWant(t, report, tc.want)
			if report.Status != tc.want.Status || report.Objects != tc.stats {
				t.Fatalf("overall %s (want %s), objects %+v", report.Status, tc.want.Status, report.Objects)
			}
		})
	}
}

// TestCharStaleLocks pins which lock files count as stale (30 seconds old or
// more, by the injected clock; a lock from the future is fresh), that the
// report lists only those, sorted by path and with their age filled in, and
// the message that names them. The check is a warning, never critical.
func TestCharStaleLocks(t *testing.T) {
	hourOld := testNow.Add(-time.Hour)
	atLimit := testNow.Add(-30 * time.Second)
	belowLimit := testNow.Add(-30*time.Second + time.Nanosecond)
	future := testNow.Add(time.Minute)
	cases := []struct {
		name  string
		locks []LockFile
		stale []LockFile
		want  Check
	}{
		{"no lock files", nil, []LockFile{},
			Check{CheckStaleLocks, StatusOK, "no stale lock files", RemedyNone}},
		{"fresh locks only", []LockFile{{Path: "refs/heads/main.lock", ModTime: belowLimit}, {Path: "index.lock", ModTime: future}}, []LockFile{},
			Check{CheckStaleLocks, StatusOK, "no stale lock files", RemedyNone}},
		{"exactly at the limit", []LockFile{{Path: "refs/heads/main.lock", ModTime: atLimit}},
			[]LockFile{{Path: "refs/heads/main.lock", ModTime: atLimit, Age: 30 * time.Second}},
			Check{CheckStaleLocks, StatusWarn, "1 stale lock file(s) left by a crashed git process (refs/heads/main.lock); remove them if no git process is running", RemedyRemoveStaleLocks}},
		{"several, sorted by path, fresh ones left out",
			[]LockFile{
				{Path: "refs/heads/main.lock", ModTime: atLimit},
				{Path: "packed-refs.lock", ModTime: belowLimit},
				{Path: "HEAD.lock", ModTime: hourOld, Age: 5 * time.Second}, // the inspector's Age is overwritten
				{Path: "index.lock", ModTime: future},
			},
			[]LockFile{
				{Path: "HEAD.lock", ModTime: hourOld, Age: time.Hour},
				{Path: "refs/heads/main.lock", ModTime: atLimit, Age: 30 * time.Second},
			},
			Check{CheckStaleLocks, StatusWarn, "2 stale lock file(s) left by a crashed git process (HEAD.lock, refs/heads/main.lock); remove them if no git process is running", RemedyRemoveStaleLocks}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := charHealthy()
			inspector.facts.LockFiles = tc.locks
			report, _ := charDiagnose(t, inspector, nil, Options{})
			charWant(t, report, tc.want)
			if !reflect.DeepEqual(report.StaleLocks, tc.stale) {
				t.Fatalf("StaleLocks = %#v, want %#v", report.StaleLocks, tc.stale)
			}
		})
	}
}

// TestCharGCAutoCheck pins the four messages of the gc_auto check: only a
// value that trims to "0" is healthy; unset, any other value (also an empty
// one) and an unreadable config are warnings, and the config error wins.
func TestCharGCAutoCheck(t *testing.T) {
	const hint = ": git may start an automatic gc concurrently with writers; run `git config gc.auto 0`"
	cases := []struct {
		name string
		gc   GCAutoFacts
		want Check
	}{
		{"zero", GCAutoFacts{Set: true, Value: "0"}, Check{CheckGCAuto, StatusOK, "gc.auto=0 (maintenance is explicit)", RemedyNone}},
		{"zero with spaces", GCAutoFacts{Set: true, Value: " 0\t"}, Check{CheckGCAuto, StatusOK, "gc.auto=0 (maintenance is explicit)", RemedyNone}},
		{"unset", GCAutoFacts{}, Check{CheckGCAuto, StatusWarn, "gc.auto is not set" + hint, RemedyDisableGCAuto}},
		{"unset with a stray value", GCAutoFacts{Value: "0"}, Check{CheckGCAuto, StatusWarn, "gc.auto is not set" + hint, RemedyDisableGCAuto}},
		{"git default", GCAutoFacts{Set: true, Value: "6700"}, Check{CheckGCAuto, StatusWarn, "gc.auto=6700" + hint, RemedyDisableGCAuto}},
		{"another spelling of zero", GCAutoFacts{Set: true, Value: "00"}, Check{CheckGCAuto, StatusWarn, "gc.auto=00" + hint, RemedyDisableGCAuto}},
		{"set to nothing", GCAutoFacts{Set: true}, Check{CheckGCAuto, StatusWarn, "gc.auto=" + hint, RemedyDisableGCAuto}},
		{"unreadable config", GCAutoFacts{Set: true, Value: "0", Error: "permission denied"}, Check{CheckGCAuto, StatusWarn, "cannot read the repository config: permission denied", RemedyNone}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := charHealthy()
			inspector.facts.GCAuto = tc.gc
			report, _ := charDiagnose(t, inspector, nil, Options{})
			charWant(t, report, tc.want)
			if report.GCAuto != tc.gc {
				t.Fatalf("report.GCAuto = %+v, want %+v", report.GCAuto, tc.gc)
			}
		})
	}
}

// TestCharRemoteCheck pins every message of the remote check, the order of
// its conditions (error, no tracking ref, local main missing, amend mode,
// in sync, diverged) and the hints of each direction of divergence. It also
// pins which history mode the check uses: the manifest's when db.yaml has
// one, otherwise the one detected from the documents. The tracking ref the
// inspector names is the one printed; an empty one becomes origin/main.
func TestCharRemoteCheck(t *testing.T) {
	const ref = "refs/remotes/origin/main"
	const amend = "history mode amend with " + ref + ": amend commits have no parent, so sync stops on every update of a document the remote already has; use append mode for a repository that syncs"
	appendMode := func(*charInspector) {}
	amendMode := func(f *charInspector) { f.facts.Manifest.HistoryMode, f.format.HistoryMode = "amend", "amend" }
	cases := []struct {
		name      string
		mode      func(*charInspector)
		remote    RemoteFacts
		remoteErr error
		want      Check
	}{
		{"in sync", appendMode, RemoteFacts{Present: true, Hash: mainHash}, nil,
			Check{CheckRemote, StatusOK, "in sync with " + ref, RemedyNone}},
		{"no tracking ref", appendMode, RemoteFacts{}, nil,
			Check{CheckRemote, StatusOK, "no remote tracking ref (" + ref + ")", RemedyNone}},
		{"ahead", appendMode, RemoteFacts{Present: true, Ahead: 2}, nil,
			Check{CheckRemote, StatusWarn, "2 commit(s) ahead and 0 behind " + ref + ": local commits are not published", RemedyNone}},
		{"behind", appendMode, RemoteFacts{Present: true, Behind: 3}, nil,
			Check{CheckRemote, StatusWarn, "0 commit(s) ahead and 3 behind " + ref + ": run `ledgerdb sync`", RemedySync}},
		{"diverged", appendMode, RemoteFacts{Present: true, Ahead: 2, Behind: 3}, nil,
			Check{CheckRemote, StatusWarn, "2 commit(s) ahead and 3 behind " + ref + ": local commits are not published; run `ledgerdb sync`", RemedySync}},
		{"local main missing", appendMode, RemoteFacts{Present: true, LocalMissing: true, Behind: 3}, nil,
			Check{CheckRemote, StatusWarn, "refs/heads/main is missing but " + ref + " exists: run `ledgerdb sync`", RemedySync}},
		{"error in the facts", appendMode, RemoteFacts{Present: true, Ahead: 2, Error: "ancestry walk: boom"}, nil,
			Check{CheckRemote, StatusWarn, "cannot compare with " + ref + ": ancestry walk: boom", RemedyNone}},
		{"port fails", appendMode, RemoteFacts{Present: true, Ahead: 2}, errors.New("open repository: boom"),
			Check{CheckRemote, StatusWarn, "cannot compare with " + ref + ": open repository: boom", RemedyNone}},
		{"another tracking ref", appendMode, RemoteFacts{TrackingRef: "refs/remotes/upstream/main", Present: true, Behind: 1}, nil,
			Check{CheckRemote, StatusWarn, "0 commit(s) ahead and 1 behind refs/remotes/upstream/main: run `ledgerdb sync`", RemedySync}},

		{"amend in step", amendMode, RemoteFacts{Present: true}, nil,
			Check{CheckRemote, StatusWarn, amend, RemedyAppendMode}},
		{"amend diverged", amendMode, RemoteFacts{Present: true, Ahead: 1, Behind: 3}, nil,
			Check{CheckRemote, StatusWarn, amend + " (1 commit(s) ahead and 3 behind: resolve with `ledgerdb sync --on-conflict theirs|ours`)", RemedySyncResolve}},
		{"amend ahead only", amendMode, RemoteFacts{Present: true, Ahead: 2}, nil,
			Check{CheckRemote, StatusWarn, amend + " (2 commit(s) ahead and 0 behind: resolve with `ledgerdb sync --on-conflict theirs|ours`)", RemedySyncResolve}},
		{"amend without a remote", amendMode, RemoteFacts{}, nil,
			Check{CheckRemote, StatusOK, "no remote tracking ref (" + ref + ")", RemedyNone}},
		{"amend with local main missing", amendMode, RemoteFacts{Present: true, LocalMissing: true}, nil,
			Check{CheckRemote, StatusWarn, "refs/heads/main is missing but " + ref + " exists: run `ledgerdb sync`", RemedySync}},

		{"mode from the documents when db.yaml is missing", func(f *charInspector) {
			f.facts.Manifest = ManifestFacts{}
			f.format.HistoryMode = "amend"
		}, RemoteFacts{Present: true}, nil, Check{CheckRemote, StatusWarn, amend, RemedyAppendMode}},
		{"mode from the documents when db.yaml has none", func(f *charInspector) {
			f.facts.Manifest.HistoryMode = ""
			f.format.HistoryMode = "amend"
		}, RemoteFacts{Present: true}, nil, Check{CheckRemote, StatusWarn, amend, RemedyAppendMode}},
		{"db.yaml wins over the documents", func(f *charInspector) {
			f.format.HistoryMode = "amend"
		}, RemoteFacts{Present: true}, nil, Check{CheckRemote, StatusOK, "in sync with " + ref, RemedyNone}},
		{"no mode known", func(f *charInspector) {
			f.facts.Manifest = ManifestFacts{}
			f.format = FormatFacts{HistoryMode: "amend"} // not Found: ignored
		}, RemoteFacts{Present: true}, nil, Check{CheckRemote, StatusOK, "in sync with " + ref, RemedyNone}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := charHealthy()
			tc.mode(inspector)
			inspector.remote, inspector.remoteErr = tc.remote, tc.remoteErr
			report, _ := charDiagnose(t, inspector, nil, Options{})
			charWant(t, report, tc.want)

			wantFacts := tc.remote
			if tc.remoteErr != nil {
				// A failing port leaves only its message in the report.
				wantFacts = RemoteFacts{Error: tc.remoteErr.Error()}
			}
			if wantFacts.TrackingRef == "" {
				wantFacts.TrackingRef = ref
			}
			if report.Remote != wantFacts {
				t.Fatalf("report.Remote = %+v, want %+v", report.Remote, wantFacts)
			}
		})
	}
}

// TestCharSidecarCheck pins the sidecar check in each of its states: the
// message, the status, the facts written to the report (the lag is -1 unless
// it was measured) and whether the history walk was asked for, with which
// arguments. The conditions are tested in the order of the table, so a
// sidecar that does not exist is reported before an unusable main, and a
// measured lag before a truncated walk.
func TestCharSidecarCheck(t *testing.T) {
	const walk = "ancestor=" + charStaleCommit + " head=" + mainHash + " limit=100000"
	noMain := func(f *charInspector) { f.facts.Main = MainFacts{} }
	badMain := func(f *charInspector) { f.facts.Main = MainFacts{Error: "ref holds an invalid value"} }
	amendMode := func(f *charInspector) { f.facts.Manifest.HistoryMode, f.format.HistoryMode = "amend", "amend" }
	stale := SidecarHead{Exists: true, LastCommit: charStaleCommit}
	cases := []struct {
		name     string
		mutate   func(*charInspector)
		head     SidecarHead
		probeErr error
		lag      LagFacts
		lagErr   error
		want     Check
		facts    SidecarFacts
		walked   bool
	}{
		{name: "unreadable", head: stale, probeErr: errors.New("no such table: ledger_index_state"),
			want:  Check{CheckSidecar, StatusCritical, "cannot read the index sidecar: no such table: ledger_index_state", RemedyNone},
			facts: SidecarFacts{Path: charDBPath, BehindCommits: -1, Error: "no such table: ledger_index_state"}},
		{name: "missing", head: SidecarHead{LastCommit: charStaleCommit},
			want:  Check{CheckSidecar, StatusWarn, "index sidecar /x/index.db not found: run `ledgerdb index sync`", RemedyIndexSync},
			facts: SidecarFacts{Path: charDBPath, LastCommit: charStaleCommit, BehindCommits: -1}},
		{name: "missing wins over an unusable main", mutate: badMain, head: SidecarHead{},
			want:  Check{CheckSidecar, StatusWarn, "index sidecar /x/index.db not found: run `ledgerdb index sync`", RemedyIndexSync},
			facts: SidecarFacts{Path: charDBPath, BehindCommits: -1}},
		{name: "unusable main", mutate: badMain, head: stale,
			want:  Check{CheckSidecar, StatusWarn, "cannot compare the sidecar with an unusable refs/heads/main", RemedyNone},
			facts: SidecarFacts{Path: charDBPath, Exists: true, LastCommit: charStaleCommit, BehindCommits: -1}},
		{name: "empty index, empty repository", mutate: noMain, head: SidecarHead{Exists: true},
			want:  Check{CheckSidecar, StatusOK, "empty index for an empty repository", RemedyNone},
			facts: SidecarFacts{Path: charDBPath, Exists: true, BehindCommits: 0}},
		{name: "never synced", head: SidecarHead{Exists: true},
			want:  Check{CheckSidecar, StatusWarn, "index sidecar was never synced: run `ledgerdb index sync`", RemedyIndexSync},
			facts: SidecarFacts{Path: charDBPath, Exists: true, BehindCommits: -1}},
		{name: "at main", head: SidecarHead{Exists: true, LastCommit: mainHash},
			want:  Check{CheckSidecar, StatusOK, "index sidecar is at main (111111111111)", RemedyNone},
			facts: SidecarFacts{Path: charDBPath, Exists: true, LastCommit: mainHash, BehindCommits: 0}},
		{name: "index of a repository without commits", mutate: noMain, head: stale,
			want:  Check{CheckSidecar, StatusCritical, "index sidecar points to 222222222222 but the repository has no commits: rebuild it", RemedyIndexRebuild},
			facts: SidecarFacts{Path: charDBPath, Exists: true, LastCommit: charStaleCommit, BehindCommits: -1}},
		{name: "lag unknown", head: stale, lagErr: errors.New("walk history: boom"), walked: true,
			want:  Check{CheckSidecar, StatusWarn, "index sidecar is behind main; lag unknown: walk history: boom", RemedyNone},
			facts: SidecarFacts{Path: charDBPath, Exists: true, LastCommit: charStaleCommit, BehindCommits: -1, Error: "walk history: boom"}},
		{name: "behind", head: stale, lag: LagFacts{Commits: 7, Found: true, AncestorKnown: true}, walked: true,
			want:  Check{CheckSidecar, StatusWarn, "index sidecar is 7 commit(s) behind main: run `ledgerdb index sync`", RemedyIndexSync},
			facts: SidecarFacts{Path: charDBPath, Exists: true, LastCommit: charStaleCommit, BehindCommits: 7}},
		{name: "behind wins over a truncated walk and amend mode", mutate: amendMode, head: stale, lag: LagFacts{Commits: 1, Found: true, Truncated: true}, walked: true,
			want:  Check{CheckSidecar, StatusWarn, "index sidecar is 1 commit(s) behind main: run `ledgerdb index sync`", RemedyIndexSync},
			facts: SidecarFacts{Path: charDBPath, Exists: true, LastCommit: charStaleCommit, BehindCommits: 1}},
		{name: "far behind", head: stale, lag: LagFacts{Commits: SidecarLagWalkLimit, Truncated: true, AncestorKnown: true}, walked: true,
			want:  Check{CheckSidecar, StatusWarn, "index sidecar is more than 100000 commits behind main: run `ledgerdb index sync`", RemedyIndexSync},
			facts: SidecarFacts{Path: charDBPath, Exists: true, LastCommit: charStaleCommit, BehindCommits: -1}},
		{name: "amend mode", mutate: amendMode, head: stale, lag: LagFacts{}, walked: true,
			want:  Check{CheckSidecar, StatusWarn, "index sidecar is behind main (amend mode): run `ledgerdb index sync`", RemedyIndexSync},
			facts: SidecarFacts{Path: charDBPath, Exists: true, LastCommit: charStaleCommit, BehindCommits: -1}},
		{name: "unknown commit", head: stale, lag: LagFacts{}, walked: true,
			want:  Check{CheckSidecar, StatusCritical, "index sidecar points to unknown commit 222222222222: rebuild it with `ledgerdb index sync`", RemedyIndexSyncRebuild},
			facts: SidecarFacts{Path: charDBPath, Exists: true, LastCommit: charStaleCommit, BehindCommits: -1}},
		{name: "not an ancestor", head: stale, lag: LagFacts{AncestorKnown: true}, walked: true,
			want:  Check{CheckSidecar, StatusCritical, "index sidecar commit 222222222222 is not an ancestor of main (rewritten history or another repository): rebuild it", RemedyIndexRebuild},
			facts: SidecarFacts{Path: charDBPath, Exists: true, LastCommit: charStaleCommit, BehindCommits: -1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := charHealthy()
			if tc.mutate != nil {
				tc.mutate(inspector)
			}
			inspector.lag, inspector.lagErr = tc.lag, tc.lagErr
			probe := &charProbe{head: tc.head, err: tc.probeErr}
			// White space around the path is not part of it.
			report, _ := charDiagnose(t, inspector, probe, Options{DBPath: "  " + charDBPath + "\n"})

			charWant(t, report, tc.want)
			if report.Sidecar == nil || *report.Sidecar != tc.facts {
				t.Fatalf("sidecar facts %+v, want %+v", report.Sidecar, tc.facts)
			}
			if !reflect.DeepEqual(probe.paths, []string{charDBPath}) {
				t.Fatalf("the probe was asked about %q, want %q once", probe.paths, charDBPath)
			}
			names := make([]string, 0, len(report.Checks))
			for _, check := range report.Checks {
				names = append(names, check.Name)
			}
			wantNames := []string{CheckMainRef, CheckManifest, CheckLooseObjects, CheckPacks, CheckStaleLocks, CheckGCAuto, CheckRemote, CheckSidecar, CheckMaintenance}
			if !reflect.DeepEqual(names, wantNames) {
				t.Fatalf("check order %v, want %v", names, wantNames)
			}
			// The first three port calls are those of every diagnosis.
			walks := inspector.calls[3:]
			if tc.walked {
				if want := []string{"lag " + walk}; !reflect.DeepEqual(walks, want) {
					t.Fatalf("history walks %q, want %q", walks, want)
				}
			} else if len(walks) != 0 {
				t.Fatalf("unexpected history walks %q", walks)
			}
		})
	}
}

// TestCharSidecarCheckIsOptional pins when the sidecar check exists at all:
// only with a database path that is not blank. Without a probe the check is
// a warning with its own message instead of a crash, which is what a caller
// gets when the service is built without the SQLite adapter.
func TestCharSidecarCheckIsOptional(t *testing.T) {
	for _, dbPath := range []string{"", "  \t"} {
		probe := &charProbe{}
		report, _ := charDiagnose(t, charHealthy(), probe, Options{DBPath: dbPath})
		if report.Sidecar != nil || len(report.Checks) != 8 || len(probe.paths) != 0 {
			t.Fatalf("DBPath %q: sidecar %+v, %d checks, probe calls %v", dbPath, report.Sidecar, len(report.Checks), probe.paths)
		}
	}

	report, _ := charDiagnose(t, charHealthy(), nil, Options{DBPath: charDBPath})
	charWant(t, report, Check{CheckSidecar, StatusWarn, "sidecar probe not configured", RemedyNone})
	want := SidecarFacts{Path: charDBPath, BehindCommits: -1, Error: "sidecar probe not configured"}
	if report.Sidecar == nil || *report.Sidecar != want || report.Status != StatusWarn {
		t.Fatalf("sidecar facts %+v (overall %s), want %+v and warn", report.Sidecar, report.Status, want)
	}
}

// TestCharMaintenanceCheck pins the four messages of the maintenance check:
// an unreadable record (which wins over a record), no record, a failed run
// (any status but "ok") and a successful one. The time is printed in UTC with
// second precision whatever the zone of the record.
func TestCharMaintenanceCheck(t *testing.T) {
	// 10:30:15.9 at +02:00 is 08:30:15 UTC.
	finished := time.Date(2026, 12, 20, 10, 30, 15, 900_000_000, time.FixedZone("EET", 2*3600))
	ok := &domain.MaintenanceRecord{
		Status: domain.MaintenanceOK, Strategy: "full-cruft", FinishedAt: finished,
		Before: domain.ObjectStats{LooseObjects: 6000}, After: domain.ObjectStats{LooseObjects: 12},
	}
	failed := &domain.MaintenanceRecord{Status: domain.MaintenanceFailed, Error: "maintenance repack: disk full", Strategy: "geometric", FinishedAt: finished}
	cases := []struct {
		name    string
		record  *domain.MaintenanceRecord
		readErr string
		want    Check
	}{
		{"never ran", nil, "", Check{CheckMaintenance, StatusOK, "maintenance never ran", RemedyNone}},
		{"ok", ok, "", Check{CheckMaintenance, StatusOK, "last maintenance run at 2026-12-20T08:30:15Z (full-cruft): 6000 -> 12 loose objects", RemedyNone}},
		{"failed", failed, "", Check{CheckMaintenance, StatusWarn, "last maintenance run failed at 2026-12-20T08:30:15Z: maintenance repack: disk full", RemedyNone}},
		{"status missing counts as failed", &domain.MaintenanceRecord{FinishedAt: finished}, "", Check{CheckMaintenance, StatusWarn, "last maintenance run failed at 2026-12-20T08:30:15Z: ", RemedyNone}},
		{"zero record", &domain.MaintenanceRecord{}, "", Check{CheckMaintenance, StatusWarn, "last maintenance run failed at 0001-01-01T00:00:00Z: ", RemedyNone}},
		{"unreadable", nil, "unexpected end of JSON input", Check{CheckMaintenance, StatusWarn, "cannot read the maintenance record: unexpected end of JSON input", RemedyNone}},
		{"unreadable wins over a record", ok, "permission denied", Check{CheckMaintenance, StatusWarn, "cannot read the maintenance record: permission denied", RemedyNone}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := charHealthy()
			inspector.facts.Maintenance, inspector.facts.MaintenanceError = tc.record, tc.readErr
			report, _ := charDiagnose(t, inspector, nil, Options{})
			charWant(t, report, tc.want)
			if report.Maintenance != tc.record || report.MaintenanceError != tc.readErr {
				t.Fatalf("facts: record %+v error %q", report.Maintenance, report.MaintenanceError)
			}
			if last := report.Checks[len(report.Checks)-1]; last.Name != CheckMaintenance {
				t.Fatalf("maintenance must be the last check, got %+v", last)
			}
		})
	}
}

// TestCharOverallStatus pins how the report status is computed: the worst
// status of its checks, critical over warn over ok, wherever the check sits
// in the list. `doctor` derives its exit code from this value alone.
func TestCharOverallStatus(t *testing.T) {
	warnFirst := func(f *charInspector) { f.facts.Manifest = ManifestFacts{} }   // manifest: warn
	warnLast := func(f *charInspector) { f.facts.MaintenanceError = "bad json" } // maintenance: warn
	criticalFirst := func(f *charInspector) { f.facts.Main = MainFacts{Error: "bad ref"} }
	criticalMiddle := func(f *charInspector) { f.facts.Objects.Packs = PacksCritical }
	cases := []struct {
		name   string
		mutate []func(*charInspector)
		want   Status
		notOK  int
	}{
		{name: "all ok", want: StatusOK},
		{name: "one warning at the end", mutate: []func(*charInspector){warnLast}, want: StatusWarn, notOK: 1},
		{name: "warnings only", mutate: []func(*charInspector){warnFirst, warnLast}, want: StatusWarn, notOK: 2},
		{name: "critical before a warning", mutate: []func(*charInspector){criticalFirst, warnLast}, want: StatusCritical, notOK: 2},
		{name: "critical after a warning", mutate: []func(*charInspector){warnFirst, criticalMiddle}, want: StatusCritical, notOK: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := charHealthy()
			for _, mutate := range tc.mutate {
				mutate(inspector)
			}
			report, _ := charDiagnose(t, inspector, nil, Options{})
			notOK := 0
			for _, check := range report.Checks {
				if check.Status != StatusOK {
					notOK++
				}
			}
			if report.Status != tc.want || notOK != tc.notOK {
				t.Fatalf("overall %s with %d check(s) not ok, want %s with %d: %+v", report.Status, notOK, tc.want, tc.notOK, report.Checks)
			}
		})
	}
}

// TestCharDiagnoseErrors pins the only three ways Diagnose fails, their
// order and their text: a blank bound path (before the dependencies are
// looked at), a service built without inspector or clock, and a repository
// that cannot be inspected, whose cause stays matchable. The report is the
// zero value in each case and the later ports are not called.
func TestCharDiagnoseErrors(t *testing.T) {
	ctx := context.Background()

	for _, repoPath := range []string{"", " \t"} {
		for name, service := range map[string]*Service{
			"complete service":  NewService(repoPath, Ports{Inspector: charHealthy(), Clock: fakes.Clock{At: testNow}}),
			"without inspector": NewService(repoPath, Ports{Clock: fakes.Clock{At: testNow}}),
		} {
			report, err := service.Diagnose(ctx, Options{})
			if err != domain.ErrRepoPathRequired || !reflect.DeepEqual(report, Report{}) {
				t.Fatalf("%s, path %q: report %+v, err %v", name, repoPath, report, err)
			}
		}
	}

	for name, service := range map[string]*Service{
		"without inspector": NewService(t.TempDir(), Ports{Clock: fakes.Clock{At: testNow}}),
		"without clock":     NewService(t.TempDir(), Ports{Inspector: charHealthy()}),
	} {
		report, err := service.Diagnose(ctx, Options{})
		if err == nil || err.Error() != "doctor: missing dependencies" || !reflect.DeepEqual(report, Report{}) {
			t.Fatalf("%s: report %+v, err %v", name, report, err)
		}
	}

	cause := errors.New("not a git repository")
	inspector := charHealthy()
	inspector.inspectErr = cause
	report, err := NewService(t.TempDir(), Ports{Inspector: inspector, Sidecar: &charProbe{}, Clock: fakes.Clock{At: testNow}}).Diagnose(ctx, Options{DBPath: charDBPath})
	if err == nil || err.Error() != "inspect repository: not a git repository" || !errors.Is(err, cause) {
		t.Fatalf("err %q, want %q wrapping the cause", err, "inspect repository: not a git repository")
	}
	if !reflect.DeepEqual(report, Report{}) || len(inspector.calls) != 1 {
		t.Fatalf("report %+v, port calls %q", report, inspector.calls)
	}
}
