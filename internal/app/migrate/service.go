// Package migrate hosts ordered schema migration use cases.
//
// A migration is a file NNNN_slug.json in the repository's migrations
// directory that holds a collection, its JSON Schema and its indexes;
// applying it is a `collection apply` of that collection, and the manifest
// (db.yaml) records the names of the applied ones. The package decides which
// files are migrations and in which order they apply, which are pending, and
// what is recorded after each one.
//
// The package does no I/O itself: the migration files are reached through
// MigrationFiles (internal/infra/filesystem implements it), the manifest and
// the collection use case through ManifestStore and CollectionApplier, given
// to NewService as named Ports. A Service is bound to one repository, the
// path the driver resolved once, and so are its ports: no method or port
// takes a repository path.
//
// Errors: the sentinels below can be matched with errors.Is. The CLI prints
// their texts and reports them as invalid input, so the texts never change.
//
// Concurrency: a Service holds only its bound path and its ports and never
// changes them, so it is safe for concurrent use whenever its ports are; two
// applies on one repository are not coordinated here, and take no lock. An
// apply changes of the manifest only the list of applied migrations, and
// reads the manifest again right before each write (Service.record), so
// what another process wrote there since the apply began (a repair, the
// migration another apply recorded) is kept; only a write that lands in the
// instant between that read and the write is still lost.
package migrate

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Errors a caller can match with errors.Is; each comes wrapped with the
// name or number it is about ("<sentinel>: <name>").
var (
	// ErrInvalidMigrationName is returned when a migration filename does
	// not match NNNN_slug.json.
	ErrInvalidMigrationName = errors.New("invalid migration filename (expected NNNN_slug.json)")
	// ErrTargetNotFound is returned when --target references an unknown
	// migration number.
	ErrTargetNotFound = errors.New("target migration not found")
	// ErrAppliedMissing is returned when a previously-applied migration is
	// missing on disk.
	ErrAppliedMissing = errors.New("applied migration missing from migrations directory")
)

// CollectionApplier executes a single migration step (collection apply) on
// the repository it is bound to, the service's: it stores schema, byte for
// byte as the migration holds it, as the schema of collection.
type CollectionApplier interface {
	Apply(ctx context.Context, collection string, schema []byte, indexes []domain.IndexSpec) error
}

// ManifestStore reads and writes the manifest of the repository it is bound
// to.
type ManifestStore interface {
	// LoadManifest returns the manifest: db.yaml, or, without it, the
	// format the store detects from the documents, which ctx can end.
	LoadManifest(ctx context.Context) (domain.Manifest, error)
	// WriteManifest writes manifest as db.yaml.
	WriteManifest(ctx context.Context, manifest domain.Manifest) error
}

// MigrationFiles is the file side of migrations: the migration files of the
// repository it is bound to. An implementation must be safe for concurrent
// use.
type MigrationFiles interface {
	// List returns the migrations directory of the repository and the
	// names of the files in it, in name order; directories are left out,
	// whatever their name. A repository without that directory has no
	// files: no names and no error. The error of a directory that cannot be
	// read is returned unwrapped.
	List(ctx context.Context) (dir string, names []string, err error)
	// Read returns the content of the migration file at path, a name List
	// returned joined to its directory. Its error is unwrapped.
	Read(ctx context.Context, path string) ([]byte, error)
}

// Ports are the ports of a Service, all bound to its repository: the
// collection use case that applies a migration, the manifest that records
// the applied ones, and the migration files.
//
// Why named fields: three ports of one constructor read better by name.
type Ports struct {
	Applier  CollectionApplier
	Manifest ManifestStore
	Files    MigrationFiles
}

// Service runs and reports on the ordered migrations of one repository.
//
// Invariants: repoPath is the repository the service is bound to, which the
// driver resolved; the ports are bound to the same repository, so the
// service only checks that it is not blank.
// Concurrency: the fields are set by NewService and never change; see the
// package comment.
type Service struct {
	repoPath string
	applier  CollectionApplier
	manifest ManifestStore
	files    MigrationFiles
}

// NewService constructs a migration Service bound to the repository at
// repoPath, over ports bound to the same repository.
func NewService(repoPath string, ports Ports) *Service {
	return &Service{repoPath: repoPath, applier: ports.Applier, manifest: ports.Manifest, files: ports.Files}
}

// Migration is a single migration file descriptor. Name, the file name
// without ".json", is what the manifest records. No code reads Slug: it
// stays because TestCharDiscoveryOrderAndIgnoredEntries compares whole
// Migration values.
type Migration struct {
	Name     string // e.g. "0001_users"
	Number   int    // the leading digits as a number: 1
	Slug     string // the rest of the name: "users"
	FullPath string // the .json file: the directory List returned, joined with the name
}

// MigrationPayload is the on-disk shape for a migration file. Schema is kept
// as the file holds it, byte for byte; each entry of Indexes is a field
// that becomes a single-field index named after it. Unknown keys are
// ignored.
type MigrationPayload struct {
	Collection string          `json:"collection"`
	Schema     json.RawMessage `json:"schema"`
	Indexes    []string        `json:"indexes,omitempty"`
}

// ApplyOptions controls Apply behaviour.
type ApplyOptions struct {
	Target int  // 0 or negative = apply all pending; else stop after number Target
	DryRun bool // do not mutate state: report the plan in ApplyResult.Pending
}

// ApplyResult summarizes an Apply run. A list with nothing in it is nil, so
// it encodes as null (the CLI prints its own [] instead). Only tests encode
// it and StatusResult by their JSON tags: TestCharApplyRunsEachMigration,
// TestCharApplyPlan and TestCharStatus pin that form.
type ApplyResult struct {
	Applied []string `json:"applied"` // the migrations applied, in order
	Pending []string `json:"pending"` // a dry run's plan; nil otherwise
	DryRun  bool     `json:"dry_run"`
}

// StatusResult summarizes migration status. Neither list is ever nil, so
// both encode as [] when empty.
type StatusResult struct {
	Applied []string `json:"applied"` // the manifest's list, as it is
	Pending []string `json:"pending"` // the migrations on disk it does not name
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

// load checks the bound repository path and reads what Apply and Status
// start from: the manifest, then the migrations on disk in the order they
// apply.
//
// Errors: domain.ErrRepoPathRequired for a blank bound path, before any
// port is called; the manifest store's error as it is; those of
// discoverMigrations.
// Concurrency: see the package comment.
//
// Time: O(n + m·log m) | Space: O(n), plus the ports' costs, with n and m
// as in discoverMigrations.
func (s *Service) load(ctx context.Context) (domain.Manifest, []Migration, error) {
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return domain.Manifest{}, nil, err
	}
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
