// Package migrate_test tests the migration use case from outside, the way
// the CLI uses it: the service is built with the real file adapter,
// internal/infra/filesystem.MigrationFiles, so the migration files and the
// migrations directory are real, while the manifest store and the
// collection applier are fakes that record what they are asked. Being
// outside, the tests see only the exported API, as a caller does;
// discoverMigrations, the one unexported function they check, reaches them
// through export_test.go.
package migrate_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/migrate"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/filesystem"
)

// fakeApplier is a CollectionApplier that records the collection and a copy
// of the index specs of every call and returns err. Unlike charApplier of
// characterization_test.go, it does not record the schema.
type fakeApplier struct {
	calls []applyCall
	err   error
}

// applyCall is one fakeApplier.Apply call: the collection and the specs.
type applyCall struct {
	collection string
	indexes    []domain.IndexSpec
}

// Apply records the call and returns err.
func (f *fakeApplier) Apply(_ context.Context, collection string, _ []byte, indexes []domain.IndexSpec) error {
	f.calls = append(f.calls, applyCall{collection: collection, indexes: append([]domain.IndexSpec(nil), indexes...)})
	return f.err
}

// fakeManifest is a ManifestStore that holds one manifest in memory and
// counts the writes; it never fails.
type fakeManifest struct {
	manifest domain.Manifest
	writes   int
}

// LoadManifest returns the manifest held.
func (f *fakeManifest) LoadManifest(context.Context) (domain.Manifest, error) {
	return f.manifest, nil
}

// WriteManifest replaces the manifest held and counts the write.
func (f *fakeManifest) WriteManifest(_ context.Context, manifest domain.Manifest) error {
	f.manifest = manifest
	f.writes++
	return nil
}

// writeMigration writes the file name, holding body, into dir, creating dir
// when it is missing, and fails the test when it cannot.
//
// Time: O(b) | Space: O(b), where b is len(body).
func writeMigration(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
		t.Fatalf("write migration: %v", err)
	}
}

// TestStatusReportsApplyAndPending checks Status: the names the manifest
// lists are applied, and the migration on disk it does not name is pending.
func TestStatusReportsApplyAndPending(t *testing.T) {
	repo := t.TempDir()
	writeMigration(t, filepath.Join(repo, "migrations"), "0001_users.json", `{"collection":"users","schema":{"type":"object"}}`)
	writeMigration(t, filepath.Join(repo, "migrations"), "0002_orders.json", `{"collection":"orders","schema":{"type":"object"}}`)

	manifest := &fakeManifest{manifest: domain.Manifest{AppliedMigrations: []string{"0001_users"}}}
	svc := migrate.NewService(repo, migrate.Ports{Applier: &fakeApplier{}, Manifest: manifest, Files: filesystem.MigrationFiles{RepoPath: repo}})

	res, err := svc.Status(context.Background())
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if len(res.Applied) != 1 || res.Applied[0] != "0001_users" {
		t.Fatalf("applied: %v", res.Applied)
	}
	if len(res.Pending) != 1 || res.Pending[0] != "0002_orders" {
		t.Fatalf("pending: %v", res.Pending)
	}
}

// TestApplyRunsInOrderAndUpdatesManifest checks that Apply runs the pending
// migrations in the order of their numbers, whatever the order the files
// were written in, passes each one's collection and single-field indexes to
// the applier, and writes the manifest after each one.
func TestApplyRunsInOrderAndUpdatesManifest(t *testing.T) {
	repo := t.TempDir()
	writeMigration(t, filepath.Join(repo, "migrations"), "0002_orders.json", `{"collection":"orders","schema":{"type":"object"}}`)
	writeMigration(t, filepath.Join(repo, "migrations"), "0001_users.json", `{"collection":"users","schema":{"type":"object"},"indexes":["id"]}`)

	applier := &fakeApplier{}
	manifest := &fakeManifest{}
	svc := migrate.NewService(repo, migrate.Ports{Applier: applier, Manifest: manifest, Files: filesystem.MigrationFiles{RepoPath: repo}})

	res, err := svc.Apply(context.Background(), migrate.ApplyOptions{})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(res.Applied) != 2 || res.Applied[0] != "0001_users" || res.Applied[1] != "0002_orders" {
		t.Fatalf("applied order: %v", res.Applied)
	}
	if len(applier.calls) != 2 || applier.calls[0].collection != "users" || applier.calls[1].collection != "orders" {
		t.Fatalf("applier calls: %+v", applier.calls)
	}
	if len(applier.calls[0].indexes) != 1 || applier.calls[0].indexes[0].Name != "id" ||
		len(applier.calls[0].indexes[0].Fields) != 1 || applier.calls[0].indexes[0].Fields[0] != "id" {
		t.Fatalf("indexes not forwarded: %+v", applier.calls[0].indexes)
	}
	if manifest.writes != 2 {
		t.Fatalf("expected 2 manifest writes, got %d", manifest.writes)
	}
	if len(manifest.manifest.AppliedMigrations) != 2 {
		t.Fatalf("manifest state: %v", manifest.manifest.AppliedMigrations)
	}
}

// TestApplyIdempotent checks that an apply with every migration already in
// the manifest runs nothing.
func TestApplyIdempotent(t *testing.T) {
	repo := t.TempDir()
	writeMigration(t, filepath.Join(repo, "migrations"), "0001_users.json", `{"collection":"users","schema":{"type":"object"}}`)

	applier := &fakeApplier{}
	manifest := &fakeManifest{manifest: domain.Manifest{AppliedMigrations: []string{"0001_users"}}}
	svc := migrate.NewService(repo, migrate.Ports{Applier: applier, Manifest: manifest, Files: filesystem.MigrationFiles{RepoPath: repo}})

	res, err := svc.Apply(context.Background(), migrate.ApplyOptions{})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(res.Applied) != 0 {
		t.Fatalf("expected no applied, got %v", res.Applied)
	}
	if len(applier.calls) != 0 {
		t.Fatalf("expected no applier calls, got %d", len(applier.calls))
	}
}

// TestApplyDryRunDoesNotMutate checks that a dry run reports the pending
// plan and neither applies nor writes the manifest.
func TestApplyDryRunDoesNotMutate(t *testing.T) {
	repo := t.TempDir()
	writeMigration(t, filepath.Join(repo, "migrations"), "0001_users.json", `{"collection":"users","schema":{"type":"object"}}`)

	applier := &fakeApplier{}
	manifest := &fakeManifest{}
	svc := migrate.NewService(repo, migrate.Ports{Applier: applier, Manifest: manifest, Files: filesystem.MigrationFiles{RepoPath: repo}})

	res, err := svc.Apply(context.Background(), migrate.ApplyOptions{DryRun: true})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !res.DryRun {
		t.Fatalf("expected dry run flag")
	}
	if len(res.Pending) != 1 {
		t.Fatalf("pending: %v", res.Pending)
	}
	if len(applier.calls) != 0 || manifest.writes != 0 {
		t.Fatalf("dry run mutated state: calls=%d writes=%d", len(applier.calls), manifest.writes)
	}
}

// TestApplyTargetTruncates checks that a target stops the apply after the
// migration of that number.
func TestApplyTargetTruncates(t *testing.T) {
	repo := t.TempDir()
	writeMigration(t, filepath.Join(repo, "migrations"), "0001_a.json", `{"collection":"a","schema":{"type":"object"}}`)
	writeMigration(t, filepath.Join(repo, "migrations"), "0002_b.json", `{"collection":"b","schema":{"type":"object"}}`)
	writeMigration(t, filepath.Join(repo, "migrations"), "0003_c.json", `{"collection":"c","schema":{"type":"object"}}`)

	applier := &fakeApplier{}
	manifest := &fakeManifest{}
	svc := migrate.NewService(repo, migrate.Ports{Applier: applier, Manifest: manifest, Files: filesystem.MigrationFiles{RepoPath: repo}})

	res, err := svc.Apply(context.Background(), migrate.ApplyOptions{Target: 2})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(res.Applied) != 2 {
		t.Fatalf("applied: %v", res.Applied)
	}
	if applier.calls[len(applier.calls)-1].collection != "b" {
		t.Fatalf("last applier call: %+v", applier.calls)
	}
}

// TestApplyRejectsUnknownTarget checks that a target that is no migration's
// number is ErrTargetNotFound.
func TestApplyRejectsUnknownTarget(t *testing.T) {
	repo := t.TempDir()
	writeMigration(t, filepath.Join(repo, "migrations"), "0001_a.json", `{"collection":"a","schema":{"type":"object"}}`)

	svc := migrate.NewService(repo, migrate.Ports{Applier: &fakeApplier{}, Manifest: &fakeManifest{}, Files: filesystem.MigrationFiles{RepoPath: repo}})
	_, err := svc.Apply(context.Background(), migrate.ApplyOptions{Target: 99})
	if !errors.Is(err, migrate.ErrTargetNotFound) {
		t.Fatalf("expected migrate.ErrTargetNotFound, got %v", err)
	}
}

// TestDiscoverRejectsInvalidFilenames checks that a .json file whose name is
// not NNNN_slug.json is ErrInvalidMigrationName rather than skipped, so a
// misnamed migration cannot go unnoticed.
func TestDiscoverRejectsInvalidFilenames(t *testing.T) {
	repo := t.TempDir()
	writeMigration(t, filepath.Join(repo, "migrations"), "bogus.json", `{}`)

	svc := migrate.NewService(repo, migrate.Ports{Applier: &fakeApplier{}, Manifest: &fakeManifest{}, Files: filesystem.MigrationFiles{RepoPath: repo}})
	_, err := svc.Status(context.Background())
	if !errors.Is(err, migrate.ErrInvalidMigrationName) {
		t.Fatalf("expected migrate.ErrInvalidMigrationName, got %v", err)
	}
}

// TestStatusOnMissingMigrationsDir checks that a repository without
// migrations/ has nothing applied and nothing pending, rather than an error.
func TestStatusOnMissingMigrationsDir(t *testing.T) {
	repo := t.TempDir()
	svc := migrate.NewService(repo, migrate.Ports{Applier: &fakeApplier{}, Manifest: &fakeManifest{}, Files: filesystem.MigrationFiles{RepoPath: repo}})

	res, err := svc.Status(context.Background())
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if len(res.Applied) != 0 || len(res.Pending) != 0 {
		t.Fatalf("expected empty status, got %+v", res)
	}
}

// TestApplyKeepsWhatAnotherProcessWroteToTheManifest checks that an apply
// changes of db.yaml only its list of applied migrations, on the manifest
// as it is when the migration is recorded: what another process wrote there
// since the apply read it (here while the first migration runs: a repair
// that renames the repository and sets its layout, and a second apply that
// records a migration of its own) is still there afterwards, with the
// migrations of this apply after it. The apply once wrote back the copy it
// had read when it began, and undid both.
func TestApplyKeepsWhatAnotherProcessWroteToTheManifest(t *testing.T) {
	repo := charRepo(t, map[string]string{"0001_a.json": charMigration("a"), "0002_b.json": charMigration("b"), "0009_other.json": charMigration("other")})
	created := time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC)
	manifest := &charManifest{manifest: domain.Manifest{Version: 2, Name: "ledger", CreatedAt: created, StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend}}
	applier := &charApplier{}
	applier.before = func(call int) {
		if call == 1 {
			manifest.manifest.Name, manifest.manifest.StreamLayout = "renamed", domain.StreamLayoutFlat
			manifest.manifest.AppliedMigrations = []string{"0009_other"}
		}
	}
	result, err := migrate.NewService(repo, migrate.Ports{Applier: applier, Manifest: manifest, Files: filesystem.MigrationFiles{RepoPath: repo}}).Apply(context.Background(), migrate.ApplyOptions{Target: 2})
	if err != nil || !reflect.DeepEqual(result, migrate.ApplyResult{Applied: []string{"0001_a", "0002_b"}}) {
		t.Fatalf("Apply = %+v, %v", result, err)
	}
	want := domain.Manifest{Version: 2, Name: "renamed", CreatedAt: created, StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAppend,
		AppliedMigrations: []string{"0009_other", "0001_a", "0002_b"}}
	if !reflect.DeepEqual(manifest.manifest, want) {
		t.Fatalf("the manifest is\n %+v, want what the other process wrote with the two migrations recorded after it:\n %+v", manifest.manifest, want)
	}
	if len(manifest.writes) != 2 || !reflect.DeepEqual(manifest.writes[0].AppliedMigrations, []string{"0009_other", "0001_a"}) {
		t.Fatalf("manifest writes = %+v, want one for each migration, each on the manifest as it then was", manifest.writes)
	}
}

// TestApplyRecordsAMigrationOnce checks the two edges of recording a
// migration on a manifest read again: one that another apply recorded
// meanwhile is not written a second time, and a manifest that cannot be read
// again fails the apply as a manifest that cannot be written does, with the
// migration in the result and not in the manifest.
func TestApplyRecordsAMigrationOnce(t *testing.T) {
	repo := charRepo(t, map[string]string{"0001_a.json": charMigration("a")})
	manifest := &charManifest{}
	applier := &charApplier{before: func(int) { manifest.manifest.AppliedMigrations = []string{"0001_a"} }}
	result, err := migrate.NewService(repo, migrate.Ports{Applier: applier, Manifest: manifest, Files: filesystem.MigrationFiles{RepoPath: repo}}).Apply(context.Background(), migrate.ApplyOptions{})
	if err != nil || !reflect.DeepEqual(result, migrate.ApplyResult{Applied: []string{"0001_a"}}) || len(manifest.writes) != 0 ||
		!reflect.DeepEqual(manifest.manifest.AppliedMigrations, []string{"0001_a"}) {
		t.Fatalf("Apply of a migration recorded meanwhile = %+v, %v, with %d write(s) and the manifest %v; want it applied and listed once",
			result, err, len(manifest.writes), manifest.manifest.AppliedMigrations)
	}

	gone := errors.New("read manifest: gone")
	manifest = &charManifest{}
	applier = &charApplier{before: func(int) { manifest.loadErr = gone }}
	result, err = migrate.NewService(repo, migrate.Ports{Applier: applier, Manifest: manifest, Files: filesystem.MigrationFiles{RepoPath: repo}}).Apply(context.Background(), migrate.ApplyOptions{})
	if !errors.Is(err, gone) || err.Error() != "persist manifest after 0001_a: read manifest: gone" ||
		!reflect.DeepEqual(result, migrate.ApplyResult{Applied: []string{"0001_a"}}) || len(manifest.writes) != 0 {
		t.Fatalf("Apply with a manifest that cannot be read again = %+v, %v, with %d write(s)", result, err, len(manifest.writes))
	}
}

// TestSplitMigrationNameIsTheRuleOfItsRegularExpression compares the rule of
// a migration's file name, written by hand so that no process compiles a
// regular expression it may never use, with the expression it replaced, on
// every string of up to five symbols of an alphabet that holds each kind of
// byte the rule tells apart, alone and behind the prefixes that bring it to
// each part of a name: the two must agree on which names are migrations,
// and on the digits and the slug of each.
func TestSplitMigrationNameIsTheRuleOfItsRegularExpression(t *testing.T) {
	pattern := regexp.MustCompile(`^([0-9]{4,})_([A-Za-z0-9][A-Za-z0-9_-]*)\.json$`)
	check := func(name string) {
		digits, slug, ok := migrate.SplitMigrationName(name)
		want := pattern.FindStringSubmatch(name)
		if ok != (want != nil) || (ok && (digits != want[1] || slug != want[2])) {
			t.Fatalf("SplitMigrationName(%q) = %q, %q, %v; the expression gives %q", name, digits, slug, ok, want)
		}
	}
	for _, name := range []string{
		"0001_users.json", "00012_a.json", "0001_a_b-c.json", "0001_A9.json", "12345678901234567890123_x.json",
		"", ".json", "0001.json", "0001_.json", "0001__a.json", "0001_-a.json", "001_a.json", "0001_a.JSON", "0001_a.json ",
		"0001_a.json\n", " 0001_a.json", "0001_a.b.json", "0001_a.json.json", "0001_\u00e9.json", "\u0660\u0661\u0662\u0663_a.json",
		"0001-a.json", "0001_a", "x0001_a.json", "0001_a\x00.json", "0001_a/b.json",
	} {
		check(name)
	}
	alphabet := []string{"0", "9", "_", "-", "a", "Z", ".", "\u00e9", "json"}
	var walk func(prefix string, left int)
	walk = func(prefix string, left int) {
		for _, name := range []string{prefix, prefix + ".json", "000" + prefix + ".json", "0000_" + prefix + ".json", "0000" + prefix} {
			check(name)
		}
		if left == 0 {
			return
		}
		for _, symbol := range alphabet {
			walk(prefix+symbol, left-1)
		}
	}
	walk("", 5)
}
