package migrate_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/migrate"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/filesystem"
)

// Characterization tests of the migration use case. They pin which files
// under migrations/ count as migrations and in which order, how applied and
// pending are computed, what one migration asks of the collection applier,
// what is written to the manifest and when, and the exact errors. The file
// reading is behind the MigrationFiles port, filled here with the real
// adapter as the CLI fills it; `migrate apply` and `migrate status` must
// keep doing all of this whatever the port's implementation.

// charManifest is a ManifestStore that records what it is asked. Like the
// store it stands for, it is bound to one repository, so no call names one.
type charManifest struct {
	manifest domain.Manifest
	loadErr  error
	// writeErr fails the write number writeErrAt (1-based).
	writeErr   error
	writeErrAt int

	loads  int
	writes []domain.Manifest
}

// LoadManifest counts the call and returns the manifest held and loadErr.
func (m *charManifest) LoadManifest() (domain.Manifest, error) {
	m.loads++
	return m.manifest, m.loadErr
}

// WriteManifest records the call, with a copy of the applied list, and
// fails the writeErrAt-th write with writeErr, which then leaves the
// manifest held as it was; any other write replaces it.
//
// Time: O(a) | Space: O(a), where a is the number of applied migrations.
func (m *charManifest) WriteManifest(_ context.Context, manifest domain.Manifest) error {
	// Keep a copy: the service reuses the slice it passes.
	manifest.AppliedMigrations = append([]string(nil), manifest.AppliedMigrations...)
	m.writes = append(m.writes, manifest)
	if m.writeErr != nil && len(m.writes) == m.writeErrAt {
		return m.writeErr
	}
	m.manifest = manifest
	return nil
}

// charApply is one call of the collection applier, with what the schema
// file held while the call ran. The applier is bound to the repository, so
// a call names none.
type charApply struct {
	collection string
	schemaDir  string
	schemaName string
	schema     string
	indexes    []domain.IndexSpec
}

// charApplier is a CollectionApplier that reads the schema file it is given
// and records the call. It needs t, through which it reports a schema file
// it cannot read.
type charApplier struct {
	t     *testing.T
	calls []charApply
	paths []string
	// err fails the call number errAt (1-based).
	err   error
	errAt int
	// before runs at the start of every call, with its number.
	before func(call int)
}

// Apply runs before with the number of this call, reads the schema file
// while the call runs (failing the test with t.Errorf when it cannot),
// records the call, and returns err when this is the errAt-th call.
//
// Time: O(s) | Space: O(s), where s is the size of the schema file.
func (a *charApplier) Apply(_ context.Context, collection, schemaPath string, indexes []domain.IndexSpec) error {
	if a.before != nil {
		a.before(len(a.calls) + 1)
	}
	schema, err := os.ReadFile(schemaPath)
	if err != nil {
		a.t.Errorf("the schema file of %s cannot be read during the call: %v", collection, err)
	}
	a.paths = append(a.paths, schemaPath)
	a.calls = append(a.calls, charApply{
		collection: collection,
		schemaDir:  filepath.Dir(schemaPath), schemaName: filepath.Base(schemaPath), schema: string(schema),
		indexes: indexes,
	})
	if a.err != nil && len(a.calls) == a.errAt {
		return a.err
	}
	return nil
}

// charTempDir points the process' temporary directory at a directory of the
// test, because applying a migration writes its schema to a temporary file.
// It sets TMPDIR, TMP and TEMP with t.Setenv, so its test must not run in
// parallel, and skips the test where the system ignores them. It returns
// the directory as the system spells it.
//
// Time: O(1) | Space: O(1): one directory and two stats.
func charTempDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(name, dir)
	}
	// The system may spell the directory differently: compare the files, and
	// use the system's spelling from here on.
	got := os.TempDir()
	want, wantErr := os.Stat(dir)
	have, haveErr := os.Stat(got)
	if wantErr != nil || haveErr != nil || !os.SameFile(want, have) {
		t.Skipf("cannot redirect the temporary directory on this system: %s", got)
	}
	return filepath.Clean(got)
}

// charRepo creates a repository directory with the given migration files
// (name -> body) in its migrations/, and fails the test when one cannot be
// written.
//
// Time: O(f + b) | Space: O(m), where f is len(files), b the total size of
// the bodies and m the size of the largest.
func charRepo(t *testing.T, files map[string]string) string {
	t.Helper()
	repo := t.TempDir()
	for name, body := range files {
		writeMigration(t, filepath.Join(repo, "migrations"), name, body)
	}
	return repo
}

// charMigration returns the body of a valid migration of collection, with
// the schema {"type":"object"}.
func charMigration(collection string) string {
	return fmt.Sprintf(`{"collection":%q,"schema":{"type":"object"}}`, collection)
}

// TestCharMigrateErrorTexts pins the text of the exported errors. The CLI
// prints them and maps them to its exit code for invalid input.
func TestCharMigrateErrorTexts(t *testing.T) {
	for err, want := range map[error]string{
		migrate.ErrInvalidMigrationName: "invalid migration filename (expected NNNN_slug.json)",
		migrate.ErrTargetNotFound:       "target migration not found",
		migrate.ErrAppliedMissing:       "applied migration missing from migrations directory",
	} {
		if err.Error() != want {
			t.Errorf("error text %q, want %q", err.Error(), want)
		}
	}
}

// TestCharDiscoveryOrderAndIgnoredEntries pins which entries of migrations/
// are migrations and their order: files named <4 or more digits>_<slug>.json
// sorted by the number as a number (so 10000 comes after 9999 and 00002
// equals 0002), then by name. Directories are skipped whatever they are
// called, and so is every file that does not end in ".json", in that exact
// case. The directory is listed through the MigrationFiles port, which
// returns the names in name order; a refactor that kept that order instead
// of sorting by number, or that started to choke on a README, would break
// this.
func TestCharDiscoveryOrderAndIgnoredEntries(t *testing.T) {
	repo := charRepo(t, map[string]string{
		"0010_b.json":     charMigration("b"),
		"0002_a.json":     charMigration("a"),
		"00002_c.json":    charMigration("c"),
		"10000_d.json":    charMigration("d"),
		"9999_e-f_G.json": charMigration("e"),
		"0001_first.json": charMigration("first"),
		"README.md":       "not a migration",
		"0003_x.json.bak": "not a migration",
		"0004_x.JSON":     "not a migration",
		"0005_x.jsonl":    "not a migration",
		".gitkeep":        "",
	})
	for _, dir := range []string{"0006_dir.json", "bogus.json", "nested"} {
		if err := os.MkdirAll(filepath.Join(repo, "migrations", dir), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
	}
	writeMigration(t, filepath.Join(repo, "migrations", "nested"), "0007_inside.json", charMigration("inside"))

	want := []string{"0001_first", "00002_c", "0002_a", "0010_b", "9999_e-f_G", "10000_d"}
	status, err := migrate.NewService(repo, &charApplier{t: t}, &charManifest{}, filesystem.MigrationFiles{RepoPath: repo}).Status(context.Background())
	if err != nil || !reflect.DeepEqual(status.Pending, want) {
		t.Fatalf("pending = %v, %v; want %v", status.Pending, err, want)
	}

	// The descriptor of each file.
	migrations, err := migrate.DiscoverMigrations(context.Background(), filesystem.MigrationFiles{RepoPath: repo})
	if err != nil {
		t.Fatalf("discoverMigrations: %v", err)
	}
	dir := filepath.Join(repo, "migrations")
	wantMigrations := []migrate.Migration{
		{Name: "0001_first", Number: 1, Slug: "first", FullPath: filepath.Join(dir, "0001_first.json")},
		{Name: "00002_c", Number: 2, Slug: "c", FullPath: filepath.Join(dir, "00002_c.json")},
		{Name: "0002_a", Number: 2, Slug: "a", FullPath: filepath.Join(dir, "0002_a.json")},
		{Name: "0010_b", Number: 10, Slug: "b", FullPath: filepath.Join(dir, "0010_b.json")},
		{Name: "9999_e-f_G", Number: 9999, Slug: "e-f_G", FullPath: filepath.Join(dir, "9999_e-f_G.json")},
		{Name: "10000_d", Number: 10000, Slug: "d", FullPath: filepath.Join(dir, "10000_d.json")},
	}
	if !reflect.DeepEqual(migrations, wantMigrations) {
		t.Fatalf("migrations:\n got %+v\nwant %+v", migrations, wantMigrations)
	}
}

// TestCharInvalidMigrationNames pins the error for a ".json" file whose name
// is not a migration name: ErrInvalidMigrationName followed by the file
// name, from `status` and from `apply` alike (even a dry run), before
// anything else happens. The table is the name grammar seen from outside:
// at least four digits, an underscore, then a slug of ASCII letters,
// digits, "-" and "_" that starts with a letter or digit. A number too
// large for an int is a different error, without the sentinel.
func TestCharInvalidMigrationNames(t *testing.T) {
	for _, name := range []string{
		"bogus.json",
		".json",
		"001_short.json",
		"0001-users.json",
		"0001_.json",
		"0001__x.json",
		"0001_-x.json",
		"0001_a b.json",
		"0001_a.b.json",
		"0001_üser.json",
		"x0001_users.json",
		"0001users.json",
	} {
		repo := charRepo(t, map[string]string{name: charMigration("users"), "0002_fine.json": charMigration("fine")})
		applier, manifest := &charApplier{t: t}, &charManifest{}
		service := migrate.NewService(repo, applier, manifest, filesystem.MigrationFiles{RepoPath: repo})
		want := "invalid migration filename (expected NNNN_slug.json): " + name

		_, err := service.Status(context.Background())
		if !errors.Is(err, migrate.ErrInvalidMigrationName) || err.Error() != want {
			t.Errorf("%s: Status = %v, want %q", name, err, want)
		}
		for _, opts := range []migrate.ApplyOptions{{}, {DryRun: true}, {Target: 2}} {
			result, err := service.Apply(context.Background(), opts)
			if !errors.Is(err, migrate.ErrInvalidMigrationName) || err.Error() != want || !reflect.DeepEqual(result, migrate.ApplyResult{}) {
				t.Errorf("%s: Apply(%+v) = %+v, %v; want %q", name, opts, result, err, want)
			}
		}
		if len(applier.calls) != 0 || len(manifest.writes) != 0 {
			t.Errorf("%s: an invalid name did not stop the run", name)
		}
	}

	// With several bad names the first in the order of the file names wins.
	repo := charRepo(t, map[string]string{"zz.json": "{}", "aa.json": "{}", "mm.json": "{}"})
	if _, err := migrate.NewService(repo, &charApplier{t: t}, &charManifest{}, filesystem.MigrationFiles{RepoPath: repo}).Status(context.Background()); err == nil ||
		err.Error() != "invalid migration filename (expected NNNN_slug.json): aa.json" {
		t.Fatalf("several invalid names: %v", err)
	}

	repo = charRepo(t, map[string]string{"99999999999999999999_big.json": charMigration("big")})
	_, err := migrate.NewService(repo, &charApplier{t: t}, &charManifest{}, filesystem.MigrationFiles{RepoPath: repo}).Status(context.Background())
	const wantRange = `parse migration number 99999999999999999999_big.json: strconv.Atoi: parsing "99999999999999999999": value out of range`
	if err == nil || err.Error() != wantRange || !errors.Is(err, strconv.ErrRange) || errors.Is(err, migrate.ErrInvalidMigrationName) {
		t.Fatalf("a number beyond int = %v, want %q", err, wantRange)
	}
}

// TestCharMigrationsDirectory pins the two special cases of the directory
// itself: a repository without migrations/ has no migrations (status is
// empty, apply does nothing), and a migrations entry that cannot be listed
// is the error "read migrations dir: <cause>". The service reads the
// manifest of the repository it is bound to, the path the driver resolved
// (internal/cli pins that a relative --repo is made absolute), and a blank
// bound path is refused first.
func TestCharMigrationsDirectory(t *testing.T) {
	bare := t.TempDir()
	manifest := &charManifest{}
	service := migrate.NewService(bare, &charApplier{t: t}, manifest, filesystem.MigrationFiles{RepoPath: bare})
	status, err := service.Status(context.Background())
	if err != nil || !reflect.DeepEqual(status, migrate.StatusResult{Applied: []string{}, Pending: []string{}}) {
		t.Fatalf("Status without migrations/ = %+v, %v", status, err)
	}
	result, err := service.Apply(context.Background(), migrate.ApplyOptions{})
	if err != nil || !reflect.DeepEqual(result, migrate.ApplyResult{}) || len(manifest.writes) != 0 {
		t.Fatalf("Apply without migrations/ = %+v, %v", result, err)
	}

	blocked := t.TempDir()
	if err := os.WriteFile(filepath.Join(blocked, "migrations"), []byte("a file, not a directory"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	blockedService := migrate.NewService(blocked, &charApplier{t: t}, manifest, filesystem.MigrationFiles{RepoPath: blocked})
	if runtime.GOOS == "windows" {
		// Windows answers a directory listing of a regular file with "path
		// not found", which reads as fs.ErrNotExist: the file reads as a
		// repository without migrations/, as it did before the refactor.
		status, err := blockedService.Status(context.Background())
		if err != nil || !reflect.DeepEqual(status, migrate.StatusResult{Applied: []string{}, Pending: []string{}}) {
			t.Fatalf("Status with a file named migrations (Windows) = %+v, %v", status, err)
		}
		result, err := blockedService.Apply(context.Background(), migrate.ApplyOptions{DryRun: true})
		if err != nil || !reflect.DeepEqual(result, migrate.ApplyResult{DryRun: true}) || len(manifest.writes) != 0 {
			t.Fatalf("Apply with a file named migrations (Windows) = %+v, %v", result, err)
		}
	} else {
		if _, err := blockedService.Status(context.Background()); err == nil || !strings.HasPrefix(err.Error(), "read migrations dir: ") || errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Status with a file named migrations = %v", err)
		}
		if _, err := blockedService.Apply(context.Background(), migrate.ApplyOptions{DryRun: true}); err == nil || !strings.HasPrefix(err.Error(), "read migrations dir: ") {
			t.Fatalf("Apply with a file named migrations = %v", err)
		}
	}

	// A relative --repo reaches the service as the absolute path the driver
	// made of it, and the manifest of that repository is read once.
	abs, err := filepath.Abs("some/repo")
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	relative := &charManifest{}
	if _, err := migrate.NewService(abs, &charApplier{t: t}, relative, filesystem.MigrationFiles{RepoPath: abs}).Status(context.Background()); err != nil {
		t.Fatalf("Status on a resolved relative path: %v", err)
	}
	if relative.loads != 1 {
		t.Fatalf("manifest loaded %d time(s), want once", relative.loads)
	}

	for _, empty := range []string{"", "  "} {
		untouched := &charManifest{}
		if _, err := migrate.NewService(empty, &charApplier{t: t}, untouched, filesystem.MigrationFiles{RepoPath: empty}).Status(context.Background()); err != domain.ErrRepoPathRequired {
			t.Errorf("Status(%q) = %v", empty, err)
		}
		if _, err := migrate.NewService(empty, &charApplier{t: t}, untouched, filesystem.MigrationFiles{RepoPath: empty}).Apply(context.Background(), migrate.ApplyOptions{}); err != domain.ErrRepoPathRequired {
			t.Errorf("Apply(%q) = %v", empty, err)
		}
		if untouched.loads != 0 {
			t.Errorf("the manifest was read for the repository path %q", empty)
		}
	}
}

// TestCharStatus pins what `migrate status` computes: applied is the
// manifest's list, in the manifest's order and as it is (a name that has no
// file any more is still listed: status does not check, apply does);
// pending is every migration on disk that the manifest does not name, in
// discovery order. Both lists are never nil, so they encode as [] and not
// as null, and the result does not share memory with the manifest.
func TestCharStatus(t *testing.T) {
	repo := charRepo(t, map[string]string{
		"0001_a.json": charMigration("a"),
		"0002_b.json": charMigration("b"),
		"0003_c.json": charMigration("c"),
	})
	for _, tc := range []struct {
		applied  []string
		wantJSON string
	}{
		{nil, `{"applied":[],"pending":["0001_a","0002_b","0003_c"]}`},
		{[]string{"0002_b"}, `{"applied":["0002_b"],"pending":["0001_a","0003_c"]}`},
		{[]string{"0003_c", "0001_a"}, `{"applied":["0003_c","0001_a"],"pending":["0002_b"]}`},
		{[]string{"0001_a", "0002_b", "0003_c"}, `{"applied":["0001_a","0002_b","0003_c"],"pending":[]}`},
		{[]string{"0001_a", "0000_gone", "0001_a"}, `{"applied":["0001_a","0000_gone","0001_a"],"pending":["0002_b","0003_c"]}`},
		// The manifest holds names, not file names.
		{[]string{"0001_a.json"}, `{"applied":["0001_a.json"],"pending":["0001_a","0002_b","0003_c"]}`},
	} {
		manifest := &charManifest{manifest: domain.Manifest{AppliedMigrations: tc.applied}}
		status, err := migrate.NewService(repo, &charApplier{t: t}, manifest, filesystem.MigrationFiles{RepoPath: repo}).Status(context.Background())
		if err != nil {
			t.Fatalf("applied %v: %v", tc.applied, err)
		}
		encoded, err := json.Marshal(status)
		if err != nil || string(encoded) != tc.wantJSON {
			t.Errorf("applied %v: status = %s (%v), want %s", tc.applied, encoded, err, tc.wantJSON)
		}
		if len(status.Applied) > 0 {
			status.Applied[0] = "changed by the caller"
			if manifest.manifest.AppliedMigrations[0] == "changed by the caller" {
				t.Errorf("applied %v: the result shares its slice with the manifest", tc.applied)
			}
		}
		if len(manifest.writes) != 0 {
			t.Errorf("applied %v: status wrote the manifest", tc.applied)
		}
	}

	failing := errors.New("manifest unreadable")
	if _, err := migrate.NewService(repo, &charApplier{t: t}, &charManifest{loadErr: failing}, filesystem.MigrationFiles{RepoPath: repo}).Status(context.Background()); err != failing {
		t.Fatalf("Status with an unreadable manifest = %v", err)
	}
	if _, err := migrate.NewService(repo, &charApplier{t: t}, &charManifest{loadErr: failing}, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{}); err != failing {
		t.Fatalf("Apply with an unreadable manifest = %v", err)
	}
}

// TestCharApplyPlan pins which migrations an apply selects, through dry
// runs, which report the plan and touch nothing (they do not even read the
// migration files, so a broken one is not noticed). Without a target every
// pending migration is selected. A target must be the number of a migration
// on disk, applied or not; the plan is then cut after the last pending
// migration with that number or a lower one, so two files sharing the
// number both run and older pending files are caught up. Zero or a negative
// target means none. A manifest that names a migration without a file stops
// the apply.
func TestCharApplyPlan(t *testing.T) {
	repo := charRepo(t, map[string]string{
		"0001_a.json": charMigration("a"),
		"0002_b.json": charMigration("b"),
		"0002_c.json": "this file is not JSON",
		"0003_d.json": charMigration("d"),
	})
	for _, tc := range []struct {
		applied  []string
		target   int
		wantJSON string
		wantErr  string
		sentinel error
	}{
		{nil, 0, `{"applied":null,"pending":["0001_a","0002_b","0002_c","0003_d"],"dry_run":true}`, "", nil},
		{nil, -4, `{"applied":null,"pending":["0001_a","0002_b","0002_c","0003_d"],"dry_run":true}`, "", nil},
		{[]string{"0002_b"}, 0, `{"applied":null,"pending":["0001_a","0002_c","0003_d"],"dry_run":true}`, "", nil},
		{nil, 1, `{"applied":null,"pending":["0001_a"],"dry_run":true}`, "", nil},
		{nil, 2, `{"applied":null,"pending":["0001_a","0002_b","0002_c"],"dry_run":true}`, "", nil},
		{nil, 3, `{"applied":null,"pending":["0001_a","0002_b","0002_c","0003_d"],"dry_run":true}`, "", nil},
		{[]string{"0002_b", "0002_c"}, 2, `{"applied":null,"pending":["0001_a"],"dry_run":true}`, "", nil},
		{[]string{"0001_a", "0002_b", "0002_c"}, 2, `{"applied":null,"pending":null,"dry_run":true}`, "", nil},
		{[]string{"0001_a", "0002_b", "0002_c", "0003_d"}, 0, `{"applied":null,"pending":null,"dry_run":true}`, "", nil},
		{[]string{"0003_d"}, 1, `{"applied":null,"pending":["0001_a"],"dry_run":true}`, "", nil},
		{nil, 4, "", "target migration not found: 0004", migrate.ErrTargetNotFound},
		{nil, 12345, "", "target migration not found: 12345", migrate.ErrTargetNotFound},
		{[]string{"0001_a", "0009_gone"}, 0, "", "applied migration missing from migrations directory: 0009_gone", migrate.ErrAppliedMissing},
		// The missing file is reported before the unknown target.
		{[]string{"0009_gone"}, 4, "", "applied migration missing from migrations directory: 0009_gone", migrate.ErrAppliedMissing},
	} {
		applier := &charApplier{t: t}
		manifest := &charManifest{manifest: domain.Manifest{AppliedMigrations: tc.applied}}
		result, err := migrate.NewService(repo, applier, manifest, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{Target: tc.target, DryRun: true})
		if len(applier.calls) != 0 || len(manifest.writes) != 0 {
			t.Errorf("applied %v, target %d: a dry run changed something", tc.applied, tc.target)
		}
		if tc.wantErr != "" {
			if !errors.Is(err, tc.sentinel) || err.Error() != tc.wantErr || !reflect.DeepEqual(result, migrate.ApplyResult{}) {
				t.Errorf("applied %v, target %d: Apply = %+v, %v; want %q", tc.applied, tc.target, result, err, tc.wantErr)
			}
			continue
		}
		encoded, _ := json.Marshal(result)
		if err != nil || string(encoded) != tc.wantJSON {
			t.Errorf("applied %v, target %d: plan = %s (%v), want %s", tc.applied, tc.target, encoded, err, tc.wantJSON)
		}
	}

	// The same errors without the dry run, and nothing was applied.
	applier := &charApplier{t: t}
	manifest := &charManifest{manifest: domain.Manifest{AppliedMigrations: []string{"0009_gone"}}}
	if _, err := migrate.NewService(repo, applier, manifest, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{}); !errors.Is(err, migrate.ErrAppliedMissing) {
		t.Fatalf("Apply with a missing applied migration = %v", err)
	}
	if _, err := migrate.NewService(repo, applier, &charManifest{}, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{Target: 4}); !errors.Is(err, migrate.ErrTargetNotFound) {
		t.Fatalf("Apply with an unknown target = %v", err)
	}
	if len(applier.calls) != 0 || len(manifest.writes) != 0 {
		t.Fatal("a refused apply changed something")
	}
}

// TestCharApplyRunsEachMigration pins one whole apply. For every selected
// migration, in order, the collection applier (bound, like the manifest
// store, to the repository of the service) is called with the trimmed
// collection, the path of a temporary file that holds the schema exactly as
// it is written in the migration (also when it is not an object), and one
// single-field index per non-blank entry of "indexes", trimmed. The
// temporary file is named ledgerdb-migrate-*.json, lives in the system's
// temporary directory and is gone when the migration is done. After each
// migration the manifest is written with that name appended to the applied
// list and every other field untouched, so an interrupted apply resumes
// where it stopped.
func TestCharApplyRunsEachMigration(t *testing.T) {
	tmp := charTempDir(t)
	repo := charRepo(t, map[string]string{
		"0001_users.json":  `{"collection":" users ","schema":{"type":"object","required":["email"]},"indexes":[" email ","", "  ", "org.id"]}`,
		"0002_orders.json": `{"collection":"orders","schema":true,"unknown":"keys are ignored"}`,
		"0003_done.json":   charMigration("done"),
		"0004_nulls.json":  `{"collection":"nulls","schema":null,"indexes":null}`,
	})
	created := time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC)
	manifest := &charManifest{manifest: domain.Manifest{
		Version: 2, Name: "ledger", CreatedAt: created,
		StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAmend,
		AppliedMigrations: []string{"0003_done"},
	}}
	applier := &charApplier{t: t}
	applier.before = func(call int) {
		// The schema file of the previous migration is already removed.
		for _, earlier := range applier.paths {
			if _, err := os.Stat(earlier); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("call %d: the schema file of an earlier migration is still there (%v)", call, err)
			}
		}
	}

	result, err := migrate.NewService(repo, applier, manifest, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if want := (migrate.ApplyResult{Applied: []string{"0001_users", "0002_orders", "0004_nulls"}}); !reflect.DeepEqual(result, want) {
		t.Fatalf("result = %+v, want %+v", result, want)
	}
	if encoded, _ := json.Marshal(result); string(encoded) != `{"applied":["0001_users","0002_orders","0004_nulls"],"pending":null,"dry_run":false}` {
		t.Fatalf("result encodes as %s", encoded)
	}

	wantCalls := []charApply{
		{collection: "users", schema: `{"type":"object","required":["email"]}`,
			indexes: []domain.IndexSpec{{Name: "email", Fields: []string{"email"}}, {Name: "org.id", Fields: []string{"org.id"}}}},
		{collection: "orders", schema: `true`, indexes: []domain.IndexSpec{}},
		{collection: "nulls", schema: `null`, indexes: []domain.IndexSpec{}},
	}
	if len(applier.calls) != len(wantCalls) {
		t.Fatalf("applier calls = %+v", applier.calls)
	}
	for i, got := range applier.calls {
		if got.schemaDir != tmp || !strings.HasPrefix(got.schemaName, "ledgerdb-migrate-") || !strings.HasSuffix(got.schemaName, ".json") {
			t.Errorf("call %d: schema file %s in %s, want ledgerdb-migrate-*.json in %s", i+1, got.schemaName, got.schemaDir, tmp)
		}
		got.schemaDir, got.schemaName = "", ""
		if !reflect.DeepEqual(got, wantCalls[i]) {
			t.Errorf("call %d = %+v, want %+v", i+1, got, wantCalls[i])
		}
	}
	if left, err := os.ReadDir(tmp); err != nil || len(left) != 0 {
		t.Fatalf("temporary files left behind: %v (%v)", left, err)
	}

	wantApplied := [][]string{
		{"0003_done", "0001_users"},
		{"0003_done", "0001_users", "0002_orders"},
		{"0003_done", "0001_users", "0002_orders", "0004_nulls"},
	}
	if len(manifest.writes) != len(wantApplied) {
		t.Fatalf("manifest writes = %+v", manifest.writes)
	}
	for i, written := range manifest.writes {
		want := domain.Manifest{Version: 2, Name: "ledger", CreatedAt: created, StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAmend, AppliedMigrations: wantApplied[i]}
		if !reflect.DeepEqual(written, want) {
			t.Errorf("manifest write %d = %+v, want %+v", i+1, written, want)
		}
	}

	// Applying again finds nothing to do and writes nothing.
	again, err := migrate.NewService(repo, applier, manifest, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{})
	if err != nil || !reflect.DeepEqual(again, migrate.ApplyResult{}) || len(applier.calls) != 3 || len(manifest.writes) != 3 {
		t.Fatalf("second Apply = %+v, %v", again, err)
	}
}

// TestCharApplyKeepsTheSchemaBytes pins that the schema reaches the applier
// byte for byte as the migration file has it: the order of its keys and its
// spacing are not normalised on the way. The collection use case stores
// what it reads from that file, so a refactor that decodes and re-encodes
// the schema would change the collection files written to the repository.
func TestCharApplyKeepsTheSchemaBytes(t *testing.T) {
	charTempDir(t)
	const schema = `{ "type" : "object",
  "properties": {"z": {"type":"string"}, "a": {"type":"number"}},
	"description": "<b>&amp;</b>" }`
	repo := charRepo(t, map[string]string{"0001_spaced.json": `{"collection":"spaced", "schema": ` + schema + ` }`})
	applier := &charApplier{t: t}
	if _, err := migrate.NewService(repo, applier, &charManifest{}, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(applier.calls) != 1 || applier.calls[0].schema != schema {
		t.Fatalf("schema given to the applier:\n%q\nwant\n%q", applier.calls[0].schema, schema)
	}
}

// TestCharApplyFailures pins how an apply stops. The failure of migration N
// is "apply N: <cause>" with the cause in the chain; the migrations before
// it stay applied and recorded, and the result lists them. A migration file
// is only read when its turn comes. Two details matter to whoever resumes:
// a manifest that cannot be written is "persist manifest after N: <cause>",
// and N is then already in the result's applied list although the manifest
// does not hold it, so the next apply runs N again; and the temporary
// schema file is removed on failure too.
func TestCharApplyFailures(t *testing.T) {
	boom := errors.New("boom")

	t.Run("migration file content", func(t *testing.T) {
		tmp := charTempDir(t)
		for _, tc := range []struct {
			body     string
			wantErr  string
			exact    bool
			applied  int
			wantCall bool
		}{
			{`{`, "apply 0002_bad: parse migration: ", false, 1, false},
			{``, "apply 0002_bad: parse migration: ", false, 1, false},
			{`[]`, "apply 0002_bad: parse migration: ", false, 1, false},
			{`{"collection":"bad","schema":{},"indexes":[{"name":"x"}]}`, "apply 0002_bad: parse migration: ", false, 1, false},
			{`{"schema":{}}`, "apply 0002_bad: migration 0002_bad: collection is required", true, 1, false},
			{`{"collection":"  ","schema":{}}`, "apply 0002_bad: migration 0002_bad: collection is required", true, 1, false},
			{`{"collection":"bad"}`, "apply 0002_bad: migration 0002_bad: schema is required", true, 1, false},
			{`{}`, "apply 0002_bad: migration 0002_bad: collection is required", true, 1, false},
		} {
			repo := charRepo(t, map[string]string{"0001_ok.json": charMigration("ok"), "0002_bad.json": tc.body, "0003_never.json": charMigration("never")})
			applier, manifest := &charApplier{t: t}, &charManifest{}
			result, err := migrate.NewService(repo, applier, manifest, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{})
			if err == nil || !strings.HasPrefix(err.Error(), tc.wantErr) || (tc.exact && err.Error() != tc.wantErr) {
				t.Errorf("body %q: Apply = %v, want %q", tc.body, err, tc.wantErr)
			}
			if !reflect.DeepEqual(result, migrate.ApplyResult{Applied: []string{"0001_ok"}}) || len(applier.calls) != 1 ||
				!reflect.DeepEqual(manifest.manifest.AppliedMigrations, []string{"0001_ok"}) {
				t.Errorf("body %q: result %+v, %d applier call(s), manifest %v", tc.body, result, len(applier.calls), manifest.manifest.AppliedMigrations)
			}
		}
		if left, err := os.ReadDir(tmp); err != nil || len(left) != 0 {
			t.Fatalf("temporary files left behind: %v (%v)", left, err)
		}
	})

	t.Run("applier", func(t *testing.T) {
		tmp := charTempDir(t)
		repo := charRepo(t, map[string]string{"0001_a.json": charMigration("a"), "0002_b.json": charMigration("b"), "0003_c.json": charMigration("c")})
		applier, manifest := &charApplier{t: t, err: boom, errAt: 2}, &charManifest{}
		result, err := migrate.NewService(repo, applier, manifest, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{})
		if !errors.Is(err, boom) || err.Error() != "apply 0002_b: boom" {
			t.Fatalf("Apply = %v", err)
		}
		if !reflect.DeepEqual(result, migrate.ApplyResult{Applied: []string{"0001_a"}}) || len(applier.calls) != 2 || len(manifest.writes) != 1 ||
			!reflect.DeepEqual(manifest.manifest.AppliedMigrations, []string{"0001_a"}) {
			t.Fatalf("result %+v, %d applier call(s), manifest writes %+v", result, len(applier.calls), manifest.writes)
		}
		if left, err := os.ReadDir(tmp); err != nil || len(left) != 0 {
			t.Fatalf("temporary files left behind: %v (%v)", left, err)
		}
	})

	t.Run("manifest write", func(t *testing.T) {
		charTempDir(t)
		repo := charRepo(t, map[string]string{"0001_a.json": charMigration("a"), "0002_b.json": charMigration("b"), "0003_c.json": charMigration("c")})
		applier, manifest := &charApplier{t: t}, &charManifest{writeErr: boom, writeErrAt: 2}
		result, err := migrate.NewService(repo, applier, manifest, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{})
		if !errors.Is(err, boom) || err.Error() != "persist manifest after 0002_b: boom" {
			t.Fatalf("Apply = %v", err)
		}
		// 0002_b ran and is reported, but the manifest still ends at 0001_a.
		if !reflect.DeepEqual(result, migrate.ApplyResult{Applied: []string{"0001_a", "0002_b"}}) || len(applier.calls) != 2 ||
			!reflect.DeepEqual(manifest.manifest.AppliedMigrations, []string{"0001_a"}) {
			t.Fatalf("result %+v, %d applier call(s), manifest %v", result, len(applier.calls), manifest.manifest.AppliedMigrations)
		}
	})

	t.Run("no temporary directory", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "missing")
		for _, name := range []string{"TMPDIR", "TMP", "TEMP"} {
			t.Setenv(name, missing)
		}
		if filepath.Clean(os.TempDir()) != missing {
			t.Skipf("cannot redirect the temporary directory on this system: %s", os.TempDir())
		}
		repo := charRepo(t, map[string]string{"0001_a.json": charMigration("a")})
		applier, manifest := &charApplier{t: t}, &charManifest{}
		result, err := migrate.NewService(repo, applier, manifest, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{})
		if !errors.Is(err, fs.ErrNotExist) || !strings.HasPrefix(err.Error(), "apply 0001_a: create temp schema: ") {
			t.Fatalf("Apply = %v", err)
		}
		if !reflect.DeepEqual(result, migrate.ApplyResult{}) || len(applier.calls) != 0 || len(manifest.writes) != 0 {
			t.Fatalf("result %+v, %d applier call(s), manifest writes %+v", result, len(applier.calls), manifest.writes)
		}
	})

	t.Run("migration file removed meanwhile", func(t *testing.T) {
		charTempDir(t)
		repo := charRepo(t, map[string]string{"0001_a.json": charMigration("a"), "0002_b.json": charMigration("b")})
		applier, manifest := &charApplier{t: t}, &charManifest{}
		applier.before = func(int) {
			if err := os.Remove(filepath.Join(repo, "migrations", "0002_b.json")); err != nil {
				t.Errorf("remove: %v", err)
			}
		}
		result, err := migrate.NewService(repo, applier, manifest, filesystem.MigrationFiles{RepoPath: repo}).Apply(context.Background(), migrate.ApplyOptions{})
		if !errors.Is(err, fs.ErrNotExist) || !strings.HasPrefix(err.Error(), "apply 0002_b: read migration: ") {
			t.Fatalf("Apply = %v", err)
		}
		if !reflect.DeepEqual(result, migrate.ApplyResult{Applied: []string{"0001_a"}}) || len(manifest.writes) != 1 {
			t.Fatalf("result %+v, manifest writes %+v", result, manifest.writes)
		}
	})
}
