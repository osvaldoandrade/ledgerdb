package migrate

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Service runs and reports on the ordered migrations of one repository.
//
// Invariants: the ports are bound to one repository, the path the driver
// resolved, so the service holds no path: a blank one is refused by the
// manifest store, the first port every call asks (ManifestStore).
// Concurrency: the fields are set by NewService and never change; see the
// package comment.
type Service struct {
	applier  CollectionApplier
	manifest ManifestStore
	files    MigrationFiles
}

// NewService constructs a migration Service over ports bound to one
// repository.
func NewService(ports Ports) *Service {
	return &Service{applier: ports.Applier, manifest: ports.Manifest, files: ports.Files}
}

// Apply runs pending migrations in order: the migrations on disk that the
// manifest does not name, cut after opts.Target when it is positive. After
// each one it records that name in the manifest (record): appended to the
// applied list of the manifest as it is by then, every other field
// untouched, so an interrupted apply resumes where it stopped. A dry run
// reports the plan and touches nothing; it does not even read the migration
// files.
//
// Guarantees: before anything is applied, every name the manifest lists
// must have its file, and a positive target must be the number of a
// migration on disk, applied or not; the plan then ends with the last
// pending migration of that number or lower, so two files sharing the
// number both run and older pending files are caught up.
// Errors: those of load; ErrAppliedMissing with the first such name in the
// manifest's order; ErrTargetNotFound with the target in at least four
// digits, after the check of the applied names; all with the zero result.
// Then the error of applyOne or of record (the manifest read again, or its
// write), wrapped with the step and the name of the migration, with the
// result listing the migrations applied so far; after a failed record it
// lists that migration too, although the manifest does not, so the next
// apply runs it again.
// Concurrency: see the package comment.
//
// Time: O(n + m·log m + a + p·a) | Space: O(n + a), plus the ports' costs,
// where n is the number of files listed, m the number of migrations among
// them, a the number of names the manifest lists and p the number of
// migrations applied, each of which reads and writes the manifest once.
func (s *Service) Apply(ctx context.Context, opts ApplyOptions) (ApplyResult, error) {
	manifest, migrations, err := s.load(ctx)
	if err != nil {
		return ApplyResult{}, err
	}
	if err := verifyAppliedExist(manifest.AppliedMigrations, migrations); err != nil {
		return ApplyResult{}, err
	}
	pending := filterPending(migrations, manifest.AppliedMigrations)
	if opts.Target > 0 {
		if pending, err = truncateAtTarget(pending, migrations, opts.Target); err != nil {
			return ApplyResult{}, err
		}
	}

	result := ApplyResult{DryRun: opts.DryRun}
	if opts.DryRun {
		for _, m := range pending {
			result.Pending = append(result.Pending, m.Name)
		}
		return result, nil
	}
	for _, m := range pending {
		if err := s.applyOne(ctx, m); err != nil {
			return result, fmt.Errorf("apply %s: %w", m.Name, err)
		}
		result.Applied = append(result.Applied, m.Name)
		if err := s.record(ctx, m.Name); err != nil {
			return result, fmt.Errorf("persist manifest after %s: %w", m.Name, err)
		}
	}
	return result, nil
}

// record adds name to the migrations the manifest lists as applied: it
// reads the manifest again and writes it back with name appended, and
// nothing else of it changed.
//
// Guarantees: what another process wrote to the manifest between the start
// of the apply and this read is kept: its fields, and the migrations it
// recorded. A manifest that already lists name is not written.
// Errors: the manifest store's, of the read or of the write, as they are.
// Concurrency: no lock: a write that lands between this read and this write
// is lost, which the read being the last thing before the write keeps to
// an instant. Holding the repository lock across the two would close it,
// and make every apply wait for the writes and the maintenance in flight.
// Why read again, when Apply holds a manifest: that one is as old as the
// apply, which may have run migrations for minutes since.
//
// Time: O(a) | Space: O(a), plus the store's read and write, where a is the
// number of names the manifest lists.
func (s *Service) record(ctx context.Context, name string) error {
	manifest, err := s.manifest.LoadManifest(ctx)
	if err != nil || slices.Contains(manifest.AppliedMigrations, name) {
		return err
	}
	// Clipped, so that the append copies: the slice the store returned may
	// be shared.
	manifest.AppliedMigrations = append(slices.Clip(manifest.AppliedMigrations), name)
	return s.manifest.WriteManifest(ctx, manifest)
}

// Status reports applied vs pending migrations: applied is the manifest's
// list in its order and as it is (a name without a file is listed: status
// does not check, apply does), pending the migrations on disk the manifest
// does not name, in the order they apply.
//
// Guarantees: neither list is nil, and the result shares no memory with the
// manifest; nothing is written.
// Errors: those of load.
// Concurrency: see the package comment.
//
// Time: O(n + m·log m + a) | Space: O(n + a), plus the ports' costs, with
// n, m and a as in Apply.
func (s *Service) Status(ctx context.Context) (StatusResult, error) {
	manifest, migrations, err := s.load(ctx)
	if err != nil {
		return StatusResult{}, err
	}
	pending := filterPending(migrations, manifest.AppliedMigrations)
	result := StatusResult{
		Applied: append([]string{}, manifest.AppliedMigrations...),
		Pending: make([]string, 0, len(pending)),
	}
	for _, m := range pending {
		result.Pending = append(result.Pending, m.Name)
	}
	return result, nil
}

// load reads what Apply and Status start from: the manifest, then the
// migrations on disk in the order they apply.
//
// Errors: the manifest store's error as it is, domain.ErrRepoPathRequired
// among them for a store bound to a blank path, which it answers before it
// reads anything, so that nothing else is asked; those of
// discoverMigrations.
// Concurrency: see the package comment.
//
// Time: O(n + m·log m) | Space: O(n), plus the ports' costs, with n and m
// as in discoverMigrations.
func (s *Service) load(ctx context.Context) (domain.Manifest, []Migration, error) {
	manifest, err := s.manifest.LoadManifest(ctx)
	if err != nil {
		return domain.Manifest{}, nil, err
	}
	migrations, err := discoverMigrations(ctx, s.files)
	if err != nil {
		return domain.Manifest{}, nil, err
	}
	return manifest, migrations, nil
}

// applyOne applies the migration m to the bound repository: it reads
// and parses the migration file, then calls the collection applier with the
// trimmed collection, the schema exactly as the file holds it and one
// single-field index per non-blank entry of "indexes", trimmed. The file is
// read only now, when its turn comes, so a broken file stops the apply there
// and dry runs never notice it.
//
// Errors: the applier's error as it is. Other errors name the failed step
// (the read, the parse) or the field the file lacks (collection, schema),
// and carry no sentinel of this package. Apply prefixes them with the
// migration's name.
// Concurrency: see the package comment.
//
// Time: O(b + i) | Space: O(b + i), where b is the size of the migration file
// and i the number of its indexes, plus what the applier costs.
func (s *Service) applyOne(ctx context.Context, m Migration) error {
	data, err := s.files.Read(ctx, m.FullPath)
	if err != nil {
		return fmt.Errorf("read migration: %w", err)
	}
	var payload MigrationPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("parse migration: %w", err)
	}
	collection := strings.TrimSpace(payload.Collection)
	if collection == "" {
		return fmt.Errorf("migration %s: collection is required", m.Name)
	}
	if len(payload.Schema) == 0 {
		return fmt.Errorf("migration %s: schema is required", m.Name)
	}
	specs := make([]domain.IndexSpec, 0, len(payload.Indexes))
	for _, field := range payload.Indexes {
		if field = strings.TrimSpace(field); field != "" {
			specs = append(specs, domain.IndexSpec{Name: field, Fields: []string{field}})
		}
	}
	return s.applier.Apply(ctx, collection, payload.Schema, specs)
}

// discoverMigrations returns the migrations of the repository files is
// bound to, in the order they apply. Among the files of its migrations
// directory, those named <4 or more digits>_<slug>.json are migrations, the
// slug made of ASCII letters, digits, "-" and "_" and starting with a letter
// or a digit; they are sorted by the number as a number (so 10000 comes
// after 9999 and 00002 equals 0002), then by name. Other files ending in
// ".json", in that exact case, are errors; every other file is ignored.
//
// Errors: the error of List, wrapped, when the directory cannot be listed;
// ErrInvalidMigrationName, followed by the file name, for the first bad
// name in the order of the file names; an error that names the file,
// without the sentinel, for a number too large for an int.
// Concurrency: see the package comment.
//
// Time: O(m·log m + n) | Space: O(n), where n is the number of files listed
// and m the number of migrations among them.
func discoverMigrations(ctx context.Context, files MigrationFiles) ([]Migration, error) {
	dir, names, err := files.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("read migrations dir: %w", err)
	}
	migrations := make([]Migration, 0, len(names))
	for _, name := range names {
		digits, slug, ok := splitMigrationName(name)
		if !ok {
			if strings.HasSuffix(name, ".json") {
				return nil, fmt.Errorf("%w: %s", ErrInvalidMigrationName, name)
			}
			continue
		}
		number, err := strconv.Atoi(digits)
		if err != nil {
			return nil, fmt.Errorf("parse migration number %s: %w", name, err)
		}
		migrations = append(migrations, Migration{
			Name:     strings.TrimSuffix(name, ".json"),
			Number:   number,
			Slug:     slug,
			FullPath: filepath.Join(dir, name),
		})
	}
	// Names are unique in a directory, so the order is total.
	slices.SortFunc(migrations, func(a, b Migration) int {
		return cmp.Or(cmp.Compare(a.Number, b.Number), strings.Compare(a.Name, b.Name))
	})
	return migrations, nil
}

// splitMigrationName splits the file name NNNN_slug.json into its digits and
// its slug: at least four ASCII digits, an underscore, and a slug of ASCII
// letters, digits, "-" and "_" that starts with a letter or a digit, then
// ".json" in that exact case. ok is false for any other name.
//
// Concurrency: pure; safe from any goroutine.
// Why by hand: the rule was a regular expression compiled when the package
// was initialised, which every process paid for, the ones that run no
// migration too; this costs nothing until a migration file is listed, and
// then less.
//
// Time: O(n) | Space: O(1), where n is len(name).
func splitMigrationName(name string) (digits, slug string, ok bool) {
	stem, found := strings.CutSuffix(name, ".json")
	n := 0
	for n < len(stem) && stem[n] >= '0' && stem[n] <= '9' {
		n++
	}
	if !found || n < 4 || n+1 >= len(stem) || stem[n] != '_' || stem[n+1] == '_' || stem[n+1] == '-' {
		return "", "", false
	}
	digits, slug = stem[:n], stem[n+1:]
	for i := range len(slug) {
		c := slug[i]
		if (c < '0' || c > '9') && (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') && c != '_' && c != '-' {
			return "", "", false
		}
	}
	return digits, slug, true
}

// filterPending returns the migrations whose names applied does not hold, in
// the order of migrations.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(m + a) | Space: O(m + a), where m is len(migrations) and a
// len(applied).
func filterPending(migrations []Migration, applied []string) []Migration {
	done := make(map[string]struct{}, len(applied))
	for _, name := range applied {
		done[name] = struct{}{}
	}
	pending := make([]Migration, 0, len(migrations))
	for _, m := range migrations {
		if _, ok := done[m.Name]; !ok {
			pending = append(pending, m)
		}
	}
	return pending
}

// verifyAppliedExist checks that every name of applied is the name of one of
// migrations, in the order of applied.
//
// Errors: ErrAppliedMissing, followed by the first name without a
// migration.
// Concurrency: pure; safe from any goroutine.
// Why in the order of applied: the first missing name in the manifest is
// the one reported, whatever the number missing.
//
// Time: O(m + a) | Space: O(m), where m is len(migrations) and a
// len(applied).
func verifyAppliedExist(applied []string, migrations []Migration) error {
	known := make(map[string]struct{}, len(migrations))
	for _, m := range migrations {
		known[m.Name] = struct{}{}
	}
	for _, name := range applied {
		if _, ok := known[name]; !ok {
			return fmt.Errorf("%w: %s", ErrAppliedMissing, name)
		}
	}
	return nil
}

// truncateAtTarget cuts pending after its last migration numbered target or
// lower, once target is the number of one of all, applied or not.
//
// Requires: pending is in the order of all (by number).
// Guarantees: a prefix of pending, sharing its memory.
// Errors: ErrTargetNotFound, followed by target in at least four digits,
// when no migration of all has that number.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(m) | Space: O(1), where m is len(all).
func truncateAtTarget(pending, all []Migration, target int) ([]Migration, error) {
	if !slices.ContainsFunc(all, func(m Migration) bool { return m.Number == target }) {
		return nil, fmt.Errorf("%w: %04d", ErrTargetNotFound, target)
	}
	end := 0
	for end < len(pending) && pending[end].Number <= target {
		end++
	}
	return pending[:end], nil
}
