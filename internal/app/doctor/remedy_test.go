package doctor

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// The tests of what a report says beyond its messages: an ended context is
// an error and not a diagnosis, the advice to repair the manifest goes only
// to documents that disagree, Report.Consistent is the verdict the CLI
// computes from the facts, and every check names its remedy by a code whose
// hint its message holds. They build on the fakes of the two other test
// files (charInspector, charProbe, charHealthy, testNow).

// endingInspector is a charInspector whose port named at ends ctx (end)
// before it returns what the charInspector returns, as a port does that a
// cancellation or a deadline cuts short, or that finishes just as one hits.
// Ports: "inspect", "format", "remote", "lag".
type endingInspector struct {
	*charInspector
	at  string
	end func()
}

// hit ends the context when port is the one the inspector ends at.
func (f *endingInspector) hit(port string) {
	if port == f.at {
		f.end()
	}
}

// Inspect ends the context when asked to, then answers as charInspector.
func (f *endingInspector) Inspect(ctx context.Context) (RepoFacts, error) {
	f.hit("inspect")
	return f.charInspector.Inspect(ctx)
}

// DetectFormat ends the context when asked to, then answers as
// charInspector.
func (f *endingInspector) DetectFormat(ctx context.Context) (FormatFacts, error) {
	f.hit("format")
	return f.charInspector.DetectFormat(ctx)
}

// Remote ends the context when asked to, then answers as charInspector.
func (f *endingInspector) Remote(ctx context.Context, mainHash string) (RemoteFacts, error) {
	f.hit("remote")
	return f.charInspector.Remote(ctx, mainHash)
}

// CommitsBehind ends the context when asked to, then answers as
// charInspector.
func (f *endingInspector) CommitsBehind(ctx context.Context, ancestor, head string, limit int) (LagFacts, error) {
	f.hit("lag")
	return f.charInspector.CommitsBehind(ctx, ancestor, head, limit)
}

// endingProbe is a charProbe that ends ctx (end) before it answers.
type endingProbe struct {
	*charProbe
	end func()
}

// IndexHead ends the context, then answers as charProbe.
func (p *endingProbe) IndexHead(ctx context.Context, dbPath string) (SidecarHead, error) {
	p.end()
	return p.charProbe.IndexHead(ctx, dbPath)
}

// TestDiagnoseReturnsContextErrorAfterEachPort cancels the context inside
// each port in turn, with the port answering as if nothing happened and
// with the port failing with the cancellation, and checks that Diagnose
// returns the context's error itself and no report, and calls no port after
// the one that was cut short. Until the service looked at its context, the
// cancellation of the format, remote, sidecar and lag ports was graded as
// damage of the repository (a critical manifest check advising `ledgerdb
// repair manifest`, a critical sidecar check), in a report returned without
// error.
//
// The inspection is the one port whose own error wins: "inspect repository:
// <cause>" keeps its text, and matches the cancellation through its cause.
func TestDiagnoseReturnsContextErrorAfterEachPort(t *testing.T) {
	stale := SidecarHead{Exists: true, LastCommit: charStaleCommit}
	lag := "lag ancestor=" + charStaleCommit + " head=" + mainHash + " limit=100000"
	cases := []struct {
		at    string   // the port that ends the context
		calls []string // the inspector's calls up to and including it
		probe int      // the calls of the sidecar probe
	}{
		{"inspect", []string{"inspect"}, 0},
		{"format", []string{"inspect", "format"}, 0},
		{"remote", []string{"inspect", "format", "remote main=" + mainHash}, 0},
		{"probe", []string{"inspect", "format", "remote main=" + mainHash}, 1},
		{"lag", []string{"inspect", "format", "remote main=" + mainHash, lag}, 1},
	}
	for _, tc := range cases {
		for _, failing := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, port fails=%v", tc.at, failing), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				inner := charHealthy()
				inner.lag = LagFacts{Commits: 3, Found: true, AncestorKnown: true}
				probe := &charProbe{head: stale}
				if failing {
					// Only the port that is cut short fails, with the
					// cancellation as its error.
					for port, err := range map[string]*error{
						"inspect": &inner.inspectErr, "format": &inner.formatErr, "remote": &inner.remoteErr, "lag": &inner.lagErr, "probe": &probe.err,
					} {
						if port == tc.at {
							*err = context.Canceled
						}
					}
				}
				ports := Ports{
					Inspector: &endingInspector{charInspector: inner, at: tc.at, end: cancel},
					Sidecar:   probe,
					Clock:     fakes.Clock{At: testNow},
				}
				if tc.at == "probe" {
					ports.Sidecar = &endingProbe{charProbe: probe, end: cancel}
				}

				report, err := NewService(t.TempDir(), ports).Diagnose(ctx, Options{DBPath: charDBPath})
				switch {
				case tc.at == "inspect" && failing:
					if err == nil || err.Error() != "inspect repository: context canceled" || !errors.Is(err, context.Canceled) {
						t.Fatalf("err %q, want the inspection's error wrapping the cancellation", err)
					}
				case err != context.Canceled:
					t.Fatalf("err %v, want context.Canceled itself; report %+v", err, report.Checks)
				}
				if !reflect.DeepEqual(report, Report{}) {
					t.Fatalf("a cancelled diagnosis must return no report, got %+v", report)
				}
				if !reflect.DeepEqual(inner.calls, tc.calls) || len(probe.paths) != tc.probe {
					t.Fatalf("port calls %q and %d probe call(s), want %q and %d", inner.calls, len(probe.paths), tc.calls, tc.probe)
				}
			})
		}
	}
}

// TestDiagnoseReturnsDeadlineError checks that a deadline that has passed
// is returned like a cancellation, after the first port call:
// context.DeadlineExceeded itself, no report, and no further port called.
func TestDiagnoseReturnsDeadlineError(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel()
	inspector := charHealthy()
	report, err := NewService(t.TempDir(), Ports{Inspector: inspector, Clock: fakes.Clock{At: testNow}}).Diagnose(ctx, Options{})
	if err != context.DeadlineExceeded || !reflect.DeepEqual(report, Report{}) {
		t.Fatalf("err %v, report %+v; want context.DeadlineExceeded and no report", err, report)
	}
	if !reflect.DeepEqual(inspector.calls, []string{"inspect"}) {
		t.Fatalf("port calls %q, want the inspection alone", inspector.calls)
	}
}

// TestDiagnoseKeepsPortTimeoutAsFact checks that a port that fails with a
// deadline of its own, while the context of the diagnosis is alive, is
// still a fact and a check: the git adapter bounds the comparison with the
// remote by a timeout, and a remote too far to compare is a warning, not a
// failed diagnosis.
func TestDiagnoseKeepsPortTimeoutAsFact(t *testing.T) {
	inspector := charHealthy()
	inspector.remoteErr = fmt.Errorf("ancestry walk: %w", context.DeadlineExceeded)
	report, _ := charDiagnose(t, inspector, nil, Options{})
	charWant(t, report, Check{CheckRemote, StatusWarn, "cannot compare with refs/remotes/origin/main: ancestry walk: context deadline exceeded", RemedyNone})
}

// TestDiagnoseAdvisesRepairOnlyForAmbiguousFormat checks which failures of
// the format port get the advice to run `ledgerdb repair manifest`: only
// documents that disagree (domain.ErrFormatAmbiguous, as the git adapter
// wraps it), which the repair settles. Any other failure (the tree cannot
// be read) keeps the critical status and its cause, and advises nothing:
// the repair would read the same tree. Until the check told the two apart,
// every failure got the advice.
func TestDiagnoseAdvisesRepairOnlyForAmbiguousFormat(t *testing.T) {
	const advice = " (run `ledgerdb repair manifest`)"
	ambiguous := fmt.Errorf("%w: collections disagree: users is flat/append; orders is sharded/append", domain.ErrFormatAmbiguous)
	cases := []struct {
		name    string
		err     error
		message string
		remedy  Remedy
	}{
		{"documents disagree", ambiguous,
			"cannot infer the stream format from documents: stream format is ambiguous: collections disagree: users is flat/append; orders is sharded/append" + advice, RemedyRepairManifest},
		{"ambiguity wrapped again", fmt.Errorf("detect format: %w", ambiguous),
			"cannot infer the stream format from documents: detect format: stream format is ambiguous: collections disagree: users is flat/append; orders is sharded/append" + advice, RemedyRepairManifest},
		{"the tree cannot be read", errors.New("walk tree: object not found"),
			"cannot infer the stream format from documents: walk tree: object not found", RemedyNone},
		{"the repository cannot be opened", errors.New("open repository: permission denied"),
			"cannot infer the stream format from documents: open repository: permission denied", RemedyNone},
		{"a timeout of the port's own", fmt.Errorf("read tree: %w", context.DeadlineExceeded),
			"cannot infer the stream format from documents: read tree: context deadline exceeded", RemedyNone},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := charHealthy()
			inspector.formatErr = tc.err
			report, _ := charDiagnose(t, inspector, nil, Options{})
			check := checkByName(t, report, CheckManifest)
			if check.Status != StatusCritical || check.Message != tc.message {
				t.Fatalf("manifest check\n got %s %q\nwant critical %q", check.Status, check.Message, tc.message)
			}
			if check.Remedy != tc.remedy {
				t.Fatalf("remedy %q, want %q", check.Remedy, tc.remedy)
			}
			if want := (FormatFacts{Error: tc.err.Error()}); report.Format != want {
				t.Fatalf("format facts %+v, want %+v", report.Format, want)
			}
		})
	}
}

// cliConsistent is the verdict `ledgerdb doctor` computes today for the
// "consistent" member of its JSON, transcribed from toDoctorOutput
// (internal/cli/cmd_doctor.go): set only when db.yaml is present and valid
// and the documents settle a format, and then whether both name the same
// layout and history mode.
func cliConsistent(report Report) *bool {
	if report.Manifest.Present && report.Manifest.Error == "" && report.Format.Found {
		consistent := report.Manifest.Layout == report.Format.Layout && report.Manifest.HistoryMode == report.Format.HistoryMode
		return &consistent
	}
	return nil
}

// TestReportConsistentIsTheCLIVerdict checks, for every combination of the
// facts the verdict is made of (db.yaml present or not, valid or not, each
// layout and history mode on both sides, a format found or not, an error in
// the format facts, a format port that fails), that Report.Consistent is
// what the CLI computes from the same report: the CLI can print the field
// instead of computing it. It also checks the manifest check against the
// verdict: "matches" exactly when it is true, "wrong layout" exactly when
// it is false and nothing wins over it.
//
// Time: O(c) diagnoses | Space: O(1), where c is the number of
// combinations, 2,592.
func TestReportConsistentIsTheCLIVerdict(t *testing.T) {
	layouts, modes, errs := []string{"sharded", "flat", ""}, []string{"append", "amend", ""}, []string{"", "bad"}
	seen := map[string]int{}
	for _, present := range []bool{false, true} {
		for _, manifestErr := range errs {
			for _, formatErr := range errs {
				for _, found := range []bool{false, true} {
					for _, portErr := range []error{nil, errors.New("walk tree: boom")} {
						for i := range len(layouts) * len(modes) * len(layouts) * len(modes) {
							manifest := ManifestFacts{Present: present, Layout: layouts[i%3], HistoryMode: modes[i/3%3], Error: manifestErr}
							format := FormatFacts{Found: found, Layout: layouts[i/9%3], HistoryMode: modes[i/27%3], Error: formatErr}
							inspector := charHealthy()
							inspector.facts.Manifest, inspector.format, inspector.formatErr = manifest, format, portErr
							report, err := NewService("/repo", Ports{Inspector: inspector, Clock: fakes.Clock{At: testNow}}).Diagnose(context.Background(), Options{})
							if err != nil {
								t.Fatalf("Diagnose: %v", err)
							}

							got, want := report.Consistent, cliConsistent(report)
							if (got == nil) != (want == nil) || got != nil && *got != *want {
								t.Fatalf("manifest %+v format %+v: Consistent %s, the CLI computes %s", report.Manifest, report.Format, verdictText(got), verdictText(want))
							}
							seen[verdictText(got)]++

							message := checkByName(t, report, CheckManifest).Message
							settled := manifestErr == "" && report.Format.Error == ""
							if matches := strings.HasSuffix(message, "matches the documents"); matches != (settled && got != nil && *got) {
								t.Fatalf("manifest %+v format %+v: verdict %s but the check says %q", report.Manifest, report.Format, verdictText(got), message)
							}
							if wrong := strings.HasSuffix(message, "writes would use the wrong layout"); wrong != (settled && got != nil && !*got) {
								t.Fatalf("manifest %+v format %+v: verdict %s but the check says %q", report.Manifest, report.Format, verdictText(got), message)
							}
						}
					}
				}
			}
		}
	}
	for _, verdict := range []string{"none", "consistent", "inconsistent"} {
		if seen[verdict] == 0 {
			t.Fatalf("no combination gave the verdict %q: %v", verdict, seen)
		}
	}
}

// verdictText names a verdict: "none" for nil, else "consistent" or
// "inconsistent".
func verdictText(verdict *bool) string {
	switch {
	case verdict == nil:
		return "none"
	case *verdict:
		return "consistent"
	}
	return "inconsistent"
}

// TestRemedyCodesAndHints pins the remedies: their codes, which a program
// may compare, and the words of each hint, which are part of the messages
// operators read. A code that is not in the table, RemedyNone included, has
// no hint.
func TestRemedyCodesAndHints(t *testing.T) {
	cases := []struct {
		remedy     Remedy
		code, hint string
	}{
		{RemedyNone, "", ""},
		{RemedyMaintenanceRun, "maintenance_run", "run `ledgerdb maintenance run`"},
		{RemedyRepairManifest, "repair_manifest", "run `ledgerdb repair manifest`"},
		{RemedyRemoveStaleLocks, "remove_stale_locks", "remove them if no git process is running"},
		{RemedyDisableGCAuto, "disable_gc_auto", "run `git config gc.auto 0`"},
		{RemedySync, "sync", "run `ledgerdb sync`"},
		{RemedySyncResolve, "sync_resolve", "resolve with `ledgerdb sync --on-conflict theirs|ours`"},
		{RemedyAppendMode, "append_mode", "use append mode for a repository that syncs"},
		{RemedyIndexSync, "index_sync", "run `ledgerdb index sync`"},
		{RemedyIndexRebuild, "index_rebuild", "rebuild it"},
		{RemedyIndexSyncRebuild, "index_sync_rebuild", "rebuild it with `ledgerdb index sync`"},
		{Remedy("no_such_remedy"), "no_such_remedy", ""},
	}
	for _, tc := range cases {
		if string(tc.remedy) != tc.code || tc.remedy.Hint() != tc.hint {
			t.Errorf("remedy %q with hint %q, want %q with %q", tc.remedy, tc.remedy.Hint(), tc.code, tc.hint)
		}
	}
	if len(remedyHints) != len(cases)-2 {
		t.Fatalf("the table has %d hints, the test pins %d", len(remedyHints), len(cases)-2)
	}
}

// TestEveryRemedyIsInItsMessage diagnoses repositories that, between them,
// need every remedy, and checks for every check of every report that its
// message holds the hint of its remedy, that a check that is ok has none,
// and that no row of the hint table goes unused. The messages are the ones
// operators read; a program that acts on the code and an operator who reads
// the hint must be told the same thing.
func TestEveryRemedyIsInItsMessage(t *testing.T) {
	stale := SidecarHead{Exists: true, LastCommit: charStaleCommit}
	amend := func(f *charInspector) { f.facts.Manifest.HistoryMode, f.format.HistoryMode = "amend", "amend" }
	cases := []struct {
		name   string
		mutate func(*charInspector)
		head   SidecarHead
		lag    LagFacts
		check  string
		want   Remedy
	}{
		{"healthy", func(*charInspector) {}, SidecarHead{Exists: true, LastCommit: mainHash}, LagFacts{}, CheckSidecar, RemedyNone},
		{"loose objects pile up", func(f *charInspector) { f.facts.Objects.LooseObjects = LooseObjectsWarn }, stale, LagFacts{}, CheckLooseObjects, RemedyMaintenanceRun},
		{"packs pile up", func(f *charInspector) { f.facts.Objects.Packs = PacksCritical }, stale, LagFacts{}, CheckPacks, RemedyMaintenanceRun},
		{"db.yaml missing", func(f *charInspector) { f.facts.Manifest = ManifestFacts{} }, stale, LagFacts{}, CheckManifest, RemedyRepairManifest},
		{"documents disagree", func(f *charInspector) { f.formatErr = domain.ErrFormatAmbiguous }, stale, LagFacts{}, CheckManifest, RemedyRepairManifest},
		{"documents unreadable", func(f *charInspector) { f.formatErr = errors.New("boom") }, stale, LagFacts{}, CheckManifest, RemedyNone},
		{"stale lock", func(f *charInspector) {
			f.facts.LockFiles = []LockFile{{Path: "HEAD.lock", ModTime: testNow.Add(-time.Hour)}}
		}, stale, LagFacts{}, CheckStaleLocks, RemedyRemoveStaleLocks},
		{"gc.auto unset", func(f *charInspector) { f.facts.GCAuto = GCAutoFacts{} }, stale, LagFacts{}, CheckGCAuto, RemedyDisableGCAuto},
		{"gc.auto on", func(f *charInspector) { f.facts.GCAuto = GCAutoFacts{Set: true, Value: "6700"} }, stale, LagFacts{}, CheckGCAuto, RemedyDisableGCAuto},
		{"behind the remote", func(f *charInspector) { f.remote = RemoteFacts{Present: true, Behind: 2} }, stale, LagFacts{}, CheckRemote, RemedySync},
		{"diverged from the remote", func(f *charInspector) { f.remote = RemoteFacts{Present: true, Ahead: 1, Behind: 2} }, stale, LagFacts{}, CheckRemote, RemedySync},
		{"ahead of the remote", func(f *charInspector) { f.remote = RemoteFacts{Present: true, Ahead: 1} }, stale, LagFacts{}, CheckRemote, RemedyNone},
		{"main missing", func(f *charInspector) { f.remote = RemoteFacts{Present: true, LocalMissing: true} }, stale, LagFacts{}, CheckRemote, RemedySync},
		{"amend in step", amend, stale, LagFacts{}, CheckRemote, RemedyAppendMode},
		{"amend diverged", func(f *charInspector) {
			amend(f)
			f.remote = RemoteFacts{Present: true, Ahead: 1, Behind: 2}
		}, stale, LagFacts{}, CheckRemote, RemedySyncResolve},
		{"sidecar missing", func(*charInspector) {}, SidecarHead{}, LagFacts{}, CheckSidecar, RemedyIndexSync},
		{"sidecar never synced", func(*charInspector) {}, SidecarHead{Exists: true}, LagFacts{}, CheckSidecar, RemedyIndexSync},
		{"sidecar behind", func(*charInspector) {}, stale, LagFacts{Commits: 2, Found: true, AncestorKnown: true}, CheckSidecar, RemedyIndexSync},
		{"sidecar far behind", func(*charInspector) {}, stale, LagFacts{Commits: SidecarLagWalkLimit, Truncated: true}, CheckSidecar, RemedyIndexSync},
		{"sidecar behind in amend mode", amend, stale, LagFacts{}, CheckSidecar, RemedyIndexSync},
		{"sidecar of an empty repository", func(f *charInspector) { f.facts.Main = MainFacts{} }, stale, LagFacts{}, CheckSidecar, RemedyIndexRebuild},
		{"sidecar of another history", func(*charInspector) {}, stale, LagFacts{AncestorKnown: true}, CheckSidecar, RemedyIndexRebuild},
		{"sidecar at an unknown commit", func(*charInspector) {}, stale, LagFacts{}, CheckSidecar, RemedyIndexSyncRebuild},
	}
	used := map[Remedy]bool{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inspector := charHealthy()
			tc.mutate(inspector)
			inspector.lag = tc.lag
			report, _ := charDiagnose(t, inspector, &charProbe{head: tc.head}, Options{DBPath: charDBPath})
			if got := checkByName(t, report, tc.check); got.Remedy != tc.want {
				t.Fatalf("%s: remedy %q, want %q (%q)", tc.check, got.Remedy, tc.want, got.Message)
			}
			for _, check := range report.Checks {
				used[check.Remedy] = true
				hint := check.Remedy.Hint()
				switch {
				case check.Status == StatusOK && check.Remedy != RemedyNone:
					t.Errorf("%s is ok and has the remedy %q", check.Name, check.Remedy)
				case check.Remedy != RemedyNone && hint == "":
					t.Errorf("%s has the remedy %q, which has no hint", check.Name, check.Remedy)
				case !strings.Contains(check.Message, hint):
					t.Errorf("%s: message %q does not hold the hint %q of its remedy", check.Name, check.Message, hint)
				}
			}
		})
	}
	for _, row := range remedyHints {
		if !used[row.remedy] {
			t.Errorf("no check of these reports has the remedy %q", row.remedy)
		}
	}
}
