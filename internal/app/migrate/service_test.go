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
	"testing"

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
