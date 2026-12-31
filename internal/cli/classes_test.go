package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	migrateapp "github.com/osvaldoandrade/ledgerdb/internal/app/migrate"
	queryapp "github.com/osvaldoandrade/ledgerdb/internal/app/query"
	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	truncateapp "github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Tests of how the CLI classes its errors, now that the table of
// errorClasses names every sentinel a command used to class itself, and
// that an invocation mistake is marked where it arises instead of being
// recognised by the wording of cobra.

// TestErrorClassesOfTheSentinelsTheCommandsClassedThemselves pins the class
// of the errors that reach NormalizeError as they are, since their commands
// stopped wrapping them: the exit code, the kind and whether the command may
// be run again. The last two groups keep the pinned exit code 1: faults,
// and the mistakes of a caller whose code the characterization pins.
func TestErrorClassesOfTheSentinelsTheCommandsClassedThemselves(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		code      int
		kind      ErrorKind
		retryable bool
	}{
		{"a sync that lost the sidecar to another sync", fmt.Errorf("commit batch: %w", indexapp.ErrStateChanged), ExitConflict, KindConflict, true},
		{"a truncate whose main moved", fmt.Errorf("record truncate plan: %w", domain.ErrRefChanged), ExitConflict, KindConflict, true},
		{"a failed fsck", fmt.Errorf("%w: dangling commit", maintenanceapp.ErrFsckFailed), ExitConflict, KindConflict, false},
		{"a repair that needs --force", fmt.Errorf("%w: layout", repoapp.ErrRepairNeedsForce), ExitConflict, KindConflict, false},
		{"a repair that needs a format", fmt.Errorf("%w: mixed", repoapp.ErrRepairNeedsFormat), ExitInvalid, KindValidation, false},
		{"a --since commit that does not resolve", fmt.Errorf("%w: abc: not found", integrityapp.ErrBaseCommitNotFound), ExitInvalid, KindValidation, false},
		{"a blank query", queryapp.ErrQueryRequired, ExitInvalid, KindValidation, false},
		{"an unknown durability", fmt.Errorf("%w %q", domain.ErrInvalidDurability, "typo"), ExitInvalid, KindValidation, false},
		{"a panic of a verify worker", fmt.Errorf("%w on documents/x: boom\ngoroutine 7 [running]:", integrityapp.ErrWorkerPanic), ExitInternal, KindInternal, false},
		{"a watch that gave up on an unclassed error", fmt.Errorf("%w after 3 consecutive errors: %w", indexapp.ErrWatchGaveUp, errors.New("disk full")), ExitInternal, KindInternal, false},
		{"a watch that gave up on a classed error", fmt.Errorf("%w after 3 consecutive errors: %w", indexapp.ErrWatchGaveUp, indexapp.ErrCommitNotFound), ExitConflict, KindConflict, false},
		{"a command ended by its context", context.Canceled, ExitInternal, KindInternal, false},
		{"a command that ran out of time", fmt.Errorf("inspect repository: %w", context.DeadlineExceeded), ExitInternal, KindInternal, false},
		{"a busy repository whose wait was cancelled", fmt.Errorf("%w: %w", domain.ErrRepoBusy, context.Canceled), ExitConflict, KindConflict, true},
		{"a commit batch size below one, pinned at exit 1", indexapp.ErrInvalidBatchCommits, ExitInternal, KindInternal, false},
		{"a cursor that is not one, pinned at exit 1", fmt.Errorf("%w: unsupported version 0", docapp.ErrInvalidCursor), ExitInternal, KindInternal, false},
	}
	for _, tc := range cases {
		got := NormalizeError(tc.err)
		if got.Code != tc.code || got.Kind != tc.kind || got.Retryable != tc.retryable || got.Err != tc.err {
			t.Errorf("%s: code=%d kind=%s retryable=%v, want %d %s %v, with the error as it is", tc.name, got.Code, got.Kind, got.Retryable, tc.code, tc.kind, tc.retryable)
		}
	}

	// The repair adds the flags that resolve its refusals to the message and
	// keeps their class.
	needsForce := repairManifestError(fmt.Errorf("%w: layout", repoapp.ErrRepairNeedsForce))
	if got := NormalizeError(needsForce); got.Code != ExitConflict || got.Kind != KindConflict || got.Error() != "manifest repair contradicts the repository: layout; rerun with --force to write it anyway" {
		t.Errorf("a repair that needs --force = %+v", got)
	}
	needsFormat := repairManifestError(fmt.Errorf("%w: mixed", repoapp.ErrRepairNeedsFormat))
	if got := NormalizeError(needsFormat); got.Code != ExitInvalid || got.Kind != KindValidation || got.Error() != "stream format cannot be inferred: mixed with --layout and --history-mode (plus --force)" {
		t.Errorf("a repair that needs a format = %+v", got)
	}
}

// classesRecovery is a Recovery whose truncate fails with err.
type classesRecovery struct {
	Recovery // nil: only TruncateService is called

	err error
}

// TruncateService returns r as the use case of `truncate`.
func (r classesRecovery) TruncateService(Config) Truncater { return r }

// Truncate fails with the error of r.
func (r classesRecovery) Truncate(context.Context, truncateapp.TruncateOptions) (truncateapp.TruncateResult, error) {
	return truncateapp.TruncateResult{}, r.err
}

// TestTruncateRefusedBecauseMainMovedIsARetryableConflict checks the exit of
// a truncate whose plan was computed on a main that moved before it could
// be recorded: the adapter reports a lost compare-and-swap
// (domain.ErrRefChanged), and the command ends like any other one that lost
// such a race: exit 4, kind conflict, retryable.
func TestTruncateRefusedBecauseMainMovedIsARetryableConflict(t *testing.T) {
	moved := fmt.Errorf("truncate: main moved since the plan was computed: %w", domain.ErrRefChanged)
	deps := Deps{Repo: portsRepo{}, Recovery: classesRecovery{err: moved}}
	code, stdout, stderr := passedRun(deps, "", "--repo", filepath.Join(t.TempDir(), "repo"), "--json", "truncate", "--before", "2026-01-01T00:00:00Z", "--yes")
	want := "{\n  \"code\": 4,\n  \"kind\": \"conflict\",\n  \"message\": \"truncate: main moved since the plan was computed: reference has changed concurrently\",\n  \"retryable\": true\n}\n"
	if code != ExitConflict || stdout != "" || stderr != want {
		t.Fatalf("truncate whose main moved: exit %d, stdout %q, stderr %q; want exit 4 and %q", code, stdout, stderr, want)
	}
}

// TestAnUnknownDurabilityIsAValidationErrorOfEveryWrite checks that a
// --durability that does not exist ends the commands that write
// configuration files (init, collection apply, migrate apply) as it ends a
// document write: a validation error (exit 2) that names the value, before
// anything is written.
func TestAnUnknownDurabilityIsAValidationErrorOfEveryWrite(t *testing.T) {
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	schema := charWriteFile(t, filepath.Join(dir, "schema.json"), `{"type":"object"}`)
	typo := func(args ...string) {
		t.Helper()
		code, stdout, stderr := cliInvokeForTest(t, append([]string{"--repo", repo, "--sync=false", "--durability", "typo", "--json"}, args...)...)
		kind, message := "", ""
		if stderr != "" {
			kind, message = cliDecodeErrorForTest(t, stderr)
		}
		if code != ExitInvalid || stdout != "" || kind != string(KindValidation) || !strings.Contains(message, `invalid durability "typo"`) {
			t.Errorf("%q with --durability typo: exit %d, stdout %q, %s %q; want a validation error that names the value", args, code, stdout, kind, message)
		}
	}
	typo("init", "--name", "demo")
	if _, err := os.Stat(filepath.Join(repo, "db.yaml")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("init with an unknown durability left a db.yaml (stat error %v)", err)
	}
	if code, _, stderr := cliInvokeForTest(t, "--repo", repo, "--durability", "relaxed", "init", "--name", "demo"); code != 0 {
		t.Fatalf("init: exit %d: %s", code, stderr)
	}
	typo("collection", "apply", "users", "--schema", schema)
	charWriteFile(t, filepath.Join(repo, "migrations", "0001_tasks.json"), `{"collection":"tasks","schema":{"type":"object"}}`)
	typo("migrate", "apply")
	typo("doc", "put", "users", "u1", "--payload", "{}")
}

// TestCobraRefusalsAreUsageErrorsWithoutReadingTheirText checks the
// invocation mistakes cobra raises with no code of the CLI in between,
// which the executor marks by asking cobra whether it refused the
// invocation, not by the wording of its error: an unknown command of the
// root, and the arguments of the commands cobra adds itself (the shells of
// completion, the hidden completion request). Each is a validation error
// (exit 2), as JSON wherever --json stands. An error of a command that ran
// is not one of them, even when its text reads like cobra's.
func TestCobraRefusalsAreUsageErrorsWithoutReadingTheirText(t *testing.T) {
	repo := cliInitRepoForTest(t)
	for _, args := range [][]string{
		{"nosuchcmd"},
		{"--bogus", "nosuchcmd"},
		{"completion", "bash", "extra"},
		{"doc", "get", "only-one"},
		{"clone"},
		{"index", "sync"},
		{"backup", "--include-sidecar"},
	} {
		for _, placed := range [][]string{append([]string{"--repo", repo, "--json"}, args...), append(append([]string{"--repo", repo}, args...), "--json")} {
			code, stdout, stderr := cliInvokeForTest(t, placed...)
			if code != ExitInvalid || stdout != "" {
				t.Errorf("%q: exit %d, stdout %q, stderr %q; want exit %d", placed, code, stdout, stderr, ExitInvalid)
				continue
			}
			if kind, _ := cliDecodeErrorForTest(t, stderr); kind != string(KindValidation) {
				t.Errorf("%q: kind %s, want validation", placed, kind)
			}
		}
	}
	// The hidden completion request takes every argument as it is, flags
	// included, so it is refused only when it stands alone.
	if code, stdout, stderr := cliInvokeForTest(t, "__complete"); code != ExitInvalid || stdout != "" || stderr != "Error (validation): requires at least 1 arg(s), only received 0\n" {
		t.Errorf("__complete alone: exit %d, stdout %q, stderr %q; want a validation error", code, stdout, stderr)
	}

	// The words of cobra in the error of a use case make no usage error.
	docs := &passedDocs{getErr: errors.New(`unknown command "x" for "ledgerdb": accepts 2 arg(s), received 1`)}
	code, _, stderr := passedRun(Deps{Repo: portsRepo{}, Docs: docs}, "", "--repo", repo, "doc", "get", "users", "u1")
	if code != ExitInternal || !strings.HasPrefix(stderr, "Error (internal): unknown command") {
		t.Errorf("an error of a use case worded like cobra's: exit %d, stderr %q; want an internal error", code, stderr)
	}
}

// classesDoctor is a Maintenance whose doctor returns report.
type classesDoctor struct {
	Maintenance // nil: only DoctorService is called

	report doctorapp.Report
}

// DoctorService returns d as the use case of `doctor`.
func (d classesDoctor) DoctorService(Config) Diagnoser { return d }

// Diagnose returns the report of d.
func (d classesDoctor) Diagnose(context.Context, doctorapp.Options) (doctorapp.Report, error) {
	return d.report, nil
}

// TestDoctorPrintsTheVerdictOfTheUseCase checks that manifest.consistent in
// the JSON of doctor is the verdict the use case reached
// (doctorapp.Report.Consistent), absent when it reached none: the CLI no
// longer compares the manifest with the detected format itself. The report
// here carries a verdict its facts alone would contradict, which only a
// CLI that recomputes it would print differently.
func TestDoctorPrintsTheVerdictOfTheUseCase(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "repo")
	no := false
	report := doctorapp.Report{
		Status:     doctorapp.StatusOK,
		Manifest:   doctorapp.ManifestFacts{Present: true, Layout: "sharded", HistoryMode: "append"},
		Format:     doctorapp.FormatFacts{Found: true, Layout: "sharded", HistoryMode: "append"},
		Consistent: &no,
	}
	run := func() doctorOutput {
		t.Helper()
		deps := Deps{Repo: portsRepo{}, Maintenance: classesDoctor{report: report}}
		code, stdout, stderr := passedRun(deps, "", "--repo", repo, "--json", "doctor")
		if code != 0 {
			t.Fatalf("doctor: exit %d, stderr %q", code, stderr)
		}
		return decodeJSON[doctorOutput](t, stdout)
	}
	if got := run().Manifest.Consistent; got == nil || *got {
		t.Errorf("manifest.consistent = %v, want the false of the use case", got)
	}
	report.Consistent = nil
	if got := run().Manifest.Consistent; got != nil {
		t.Errorf("manifest.consistent = %v, want it absent when the use case reached no verdict", *got)
	}
}

// TestStatusColumnsStayAlignedInColour checks that a status is padded to its
// column before it is styled: with the escape sequences of a terminal taken
// out, the report of a maintenance run in colour reads exactly as the one
// without colour. Before, the padding counted the escape sequences, so the
// durations of the steps moved left by their length on a terminal.
func TestStatusColumnsStayAlignedInColour(t *testing.T) {
	result := maintenanceapp.RunResult{
		Status:   domain.MaintenanceFailed,
		Strategy: "geometric",
		Steps: []maintenanceapp.StepResult{
			{Name: "pack-refs", Status: maintenanceapp.StepOK, Duration: 3 * time.Millisecond},
			{Name: "prune", Status: maintenanceapp.StepSkipped, Duration: 0, Detail: "nothing loose"},
			{Name: "fsck", Status: maintenanceapp.StepFailed, Duration: 12 * time.Millisecond, Detail: "dangling commit"},
		},
	}
	render := func(ui renderer) string {
		var out bytes.Buffer
		w := lineWriter{out: &out, ui: ui}
		w.maintenanceRun(result)
		if err := w.end(); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	plain, coloured := render(renderer{}), render(renderer{color: true})
	want := "Maintenance failed (geometric) in 0s\n" +
		"Loose objects: 0 -> 0 (0 B -> 0 B)\n" +
		"Packs: 0 -> 0 (pack indexes 0 B -> 0 B)\n" +
		"  pack-refs      ok       3ms\n" +
		"  prune          skipped  0s  nothing loose\n" +
		"  fsck           failed   12ms  dangling commit\n"
	if plain != want {
		t.Fatalf("the report without colour:\n%s\nwant:\n%s", plain, want)
	}
	if !strings.Contains(coloured, "\x1b[") {
		t.Fatal("the report in colour carries no escape sequence")
	}
	if stripped := regexp.MustCompile("\x1b\\[[0-9;]*m").ReplaceAllString(coloured, ""); stripped != plain {
		t.Errorf("the report in colour, without its escape sequences:\n%s\nwant the report without colour:\n%s", stripped, plain)
	}
	// Each word of a status has its style, by the one table.
	for word, style := range map[string]func(renderer, string) string{
		"ok": renderer.ok, "warn": renderer.warn, "critical": renderer.err, "failed": renderer.err, "skipped": renderer.dim,
	} {
		ui := renderer{color: true}
		if got, want := ui.styled(word, word+"  ", renderer.accent), style(ui, word+"  "); got != want {
			t.Errorf("styled(%q) = %q, want %q", word, got, want)
		}
	}
	if got := (renderer{color: true}).styled("unheard", "x", renderer.accent); got != (renderer{color: true}).accent("x") {
		t.Errorf("a word the table does not have = %q, want the fallback style", got)
	}
}

// dryRunFamilies is a Collections and a Maintenance whose migrations and
// snapshots do nothing and report a dry run as their options say.
type dryRunFamilies struct {
	Collections // nil: only MigrateService is called
	Maintenance // nil: only SnapshotService is called
}

// MigrateService returns d as the use case of the migrate commands.
func (d dryRunFamilies) MigrateService(Config) Migrator { return d }

// SnapshotService returns d as the use case of `maintenance snapshot`.
func (d dryRunFamilies) SnapshotService(Config) Snapshotter { return d }

// Apply reports one pending migration, applied unless opts is a dry run.
func (dryRunFamilies) Apply(_ context.Context, opts migrateapp.ApplyOptions) (migrateapp.ApplyResult, error) {
	if opts.DryRun {
		return migrateapp.ApplyResult{Pending: []string{"0001_a"}, DryRun: true}, nil
	}
	return migrateapp.ApplyResult{Applied: []string{"0001_a"}}, nil
}

// Status reports nothing.
func (dryRunFamilies) Status(context.Context) (migrateapp.StatusResult, error) {
	return migrateapp.StatusResult{}, nil
}

// Snapshot reports a run of the mode opts asks for.
func (dryRunFamilies) Snapshot(_ context.Context, opts maintenanceapp.SnapshotOptions) (maintenanceapp.SnapshotResult, error) {
	return maintenanceapp.SnapshotResult{DryRun: opts.DryRun}, nil
}

// TestADryRunExchangesNothingWithOrigin checks that the dry runs of the
// writes that publish themselves (migrate apply --dry-run, maintenance
// snapshot --dry-run) neither fetch origin before nor sync after: they
// write nothing, so there is nothing to bring in step. The same commands
// without --dry-run still do both. Before, a dry run fetched and pushed.
func TestADryRunExchangesNothingWithOrigin(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "repo")
	for _, command := range [][]string{{"migrate", "apply"}, {"maintenance", "snapshot"}} {
		for _, dryRun := range []bool{true, false} {
			remote := &syncFakeRemote{}
			families := dryRunFamilies{}
			deps := Deps{Repo: portsRepo{}, Collections: families, Maintenance: families, Remote: remote}
			args := append([]string{"--repo", repo, "--sync"}, command...)
			if dryRun {
				args = append(args, "--dry-run")
			}
			code, _, stderr := passedRun(deps, "", args...)
			if code != 0 {
				t.Fatalf("%q: exit %d, stderr %q", args, code, stderr)
			}
			if exchanged := len(remote.log) > 0; exchanged == dryRun {
				t.Errorf("%q exchanged %q with origin; want none for a dry run, a fetch and a sync otherwise", args, remote.log)
			}
		}
	}
}

// TestScaffoldCreatesItsFileExclusively checks that `schema scaffold` never
// writes over what is at its path without --force, however it got there: a
// file is refused, and so is a symbolic link that points nowhere, which a
// look at the path reports as missing and only an exclusive creation
// refuses. With --force both are written. Before, the file was written
// after the look, through whatever had appeared at the path in between.
func TestScaffoldCreatesItsFileExclusively(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "schemas", "users.json")
	if err := writeScaffoldFile(context.Background(), testDeps().Collections, path, "first", false); err != nil {
		t.Fatalf("a new file: %v", err)
	}
	err := writeScaffoldFile(context.Background(), testDeps().Collections, path, "second", false)
	if !errors.Is(err, collectionapp.ErrScaffoldFileExists) || err.Error() != "scaffold file already exists: "+path+" (use --force to overwrite)" {
		t.Fatalf("a file that exists: %v; want ErrScaffoldFileExists with the path and the remedy", err)
	}
	if got, _ := os.ReadFile(path); string(got) != "first" {
		t.Fatalf("the file that existed now holds %q", got)
	}
	if err := writeScaffoldFile(context.Background(), testDeps().Collections, path, "third", true); err != nil {
		t.Fatalf("--force: %v", err)
	}
	if got, _ := os.ReadFile(path); string(got) != "third" {
		t.Fatalf("--force wrote %q, want the new body", got)
	}

	if runtime.GOOS == "windows" {
		return // creating a symbolic link needs a privilege there
	}
	target, link := filepath.Join(dir, "elsewhere.json"), filepath.Join(dir, "link.json")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if err := writeScaffoldFile(context.Background(), testDeps().Collections, link, "through the link", false); !errors.Is(err, collectionapp.ErrScaffoldFileExists) {
		t.Fatalf("a link that points nowhere: %v; want ErrScaffoldFileExists", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the scaffold wrote through the link (stat error %v)", err)
	}
}
