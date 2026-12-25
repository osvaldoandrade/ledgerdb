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
// the collection use case through ManifestStore and CollectionApplier.
//
// Concurrency: a Service holds only its ports and never changes them, so it
// is safe for concurrent use whenever its ports are; two applies on one
// repository are not coordinated here.
package migrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// ErrInvalidMigrationName is returned when a migration filename does not match NNNN_slug.json.
var ErrInvalidMigrationName = errors.New("invalid migration filename (expected NNNN_slug.json)")

// ErrTargetNotFound is returned when --target references an unknown migration number.
var ErrTargetNotFound = errors.New("target migration not found")

// ErrAppliedMissing is returned when a previously-applied migration is missing on disk.
var ErrAppliedMissing = errors.New("applied migration missing from migrations directory")

// migrationFilePattern matches NNNN_slug.json.
var migrationFilePattern = regexp.MustCompile(`^([0-9]{4,})_([A-Za-z0-9][A-Za-z0-9_-]*)\.json$`)

// CollectionApplier executes a single migration step (collection apply).
type CollectionApplier interface {
	Apply(ctx context.Context, repoPath, collection, schemaPath string, indexes []domain.IndexSpec) error
}

// ManifestStore reads and writes the repository manifest.
type ManifestStore interface {
	LoadManifest(repoPath string) (domain.Manifest, error)
	WriteManifest(ctx context.Context, repoPath string, manifest domain.Manifest) error
}

// MigrationFiles is the file side of migrations: the migration files of a
// repository, and the temporary file a migration's schema travels in to the
// collection applier, which reads a schema from a path. An implementation
// must be safe for concurrent use.
type MigrationFiles interface {
	// List returns the migrations directory of the repository at repoPath
	// and the names of the files in it, in name order; directories are left
	// out, whatever their name. A repository without that directory has no
	// files: no names and no error. The error of a directory that cannot be
	// read is returned unwrapped.
	List(ctx context.Context, repoPath string) (dir string, names []string, err error)
	// Read returns the content of the migration file at path, a name List
	// returned joined to its directory. Its error is unwrapped.
	Read(ctx context.Context, path string) ([]byte, error)
	// WithSchemaFile writes schema, byte for byte, to a new temporary file,
	// calls use with its path and removes the file when use returns, also
	// when use fails. use's error is returned as it is; the errors of the
	// temporary file say which step failed.
	WithSchemaFile(ctx context.Context, schema []byte, use func(path string) error) error
}

// Service runs and reports on ordered migrations.
type Service struct {
	applier  CollectionApplier
	manifest ManifestStore
	files    MigrationFiles
}

// NewService constructs a migration Service over its ports.
func NewService(applier CollectionApplier, manifest ManifestStore, files MigrationFiles) *Service {
	return &Service{applier: applier, manifest: manifest, files: files}
}

// Migration is a single migration file descriptor.
type Migration struct {
	Name     string // e.g. "0001_users"
	Number   int    // 1
	Slug     string // "users"
	FullPath string // absolute path to the .json file
}

// MigrationPayload is the on-disk shape for a migration file.
type MigrationPayload struct {
	Collection string          `json:"collection"`
	Schema     json.RawMessage `json:"schema"`
	Indexes    []string        `json:"indexes,omitempty"`
}

// ApplyOptions controls Apply behaviour.
type ApplyOptions struct {
	Target int  // 0 = apply all pending
	DryRun bool // do not mutate state
}

// ApplyResult summarizes an Apply run.
type ApplyResult struct {
	Applied []string `json:"applied"`
	Pending []string `json:"pending"`
	DryRun  bool     `json:"dry_run"`
}

// StatusResult summarizes migration status.
type StatusResult struct {
	Applied []string `json:"applied"`
	Pending []string `json:"pending"`
}

// Apply runs pending migrations in order.
func (s *Service) Apply(ctx context.Context, repoPath string, opts ApplyOptions) (ApplyResult, error) {
	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return ApplyResult{}, err
	}

	manifest, err := s.manifest.LoadManifest(absRepoPath)
	if err != nil {
		return ApplyResult{}, err
	}

	migrations, err := discoverMigrations(ctx, s.files, absRepoPath)
	if err != nil {
		return ApplyResult{}, err
	}

	applied := append([]string(nil), manifest.AppliedMigrations...)
	appliedSet := stringSet(applied)
	if err := verifyAppliedExist(appliedSet, migrations); err != nil {
		return ApplyResult{}, err
	}

	pending := filterPending(migrations, appliedSet)

	if opts.Target > 0 {
		pending, err = truncateAtTarget(pending, opts.Target, migrations, appliedSet)
		if err != nil {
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
		if err := s.applyOne(ctx, absRepoPath, m); err != nil {
			return result, fmt.Errorf("apply %s: %w", m.Name, err)
		}

		applied = append(applied, m.Name)
		result.Applied = append(result.Applied, m.Name)

		manifest.AppliedMigrations = applied
		if err := s.manifest.WriteManifest(ctx, absRepoPath, manifest); err != nil {
			return result, fmt.Errorf("persist manifest after %s: %w", m.Name, err)
		}
	}

	return result, nil
}

// Status reports applied vs pending migrations.
func (s *Service) Status(ctx context.Context, repoPath string) (StatusResult, error) {
	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return StatusResult{}, err
	}

	manifest, err := s.manifest.LoadManifest(absRepoPath)
	if err != nil {
		return StatusResult{}, err
	}

	migrations, err := discoverMigrations(ctx, s.files, absRepoPath)
	if err != nil {
		return StatusResult{}, err
	}

	appliedSet := stringSet(manifest.AppliedMigrations)
	pending := filterPending(migrations, appliedSet)
	pendingNames := make([]string, 0, len(pending))
	for _, m := range pending {
		pendingNames = append(pendingNames, m.Name)
	}

	applied := append([]string(nil), manifest.AppliedMigrations...)
	if applied == nil {
		applied = []string{}
	}
	if pendingNames == nil {
		pendingNames = []string{}
	}

	return StatusResult{Applied: applied, Pending: pendingNames}, nil
}

// applyOne applies the migration m to the repository at repoPath: it reads
// and parses the migration file, then calls the collection applier with the
// trimmed collection, the schema exactly as the file holds it (in a
// temporary file, since the applier reads a schema from a path) and one
// single-field index per non-blank entry of "indexes", trimmed. The file is
// read only now, when its turn comes, so a broken file stops the apply there
// and dry runs never notice it.
//
// Errors: "read migration: <cause>", "parse migration: <cause>", "migration
// <name>: collection is required", "migration <name>: schema is required",
// the errors of MigrationFiles.WithSchemaFile, and the applier's error as it
// is. Apply prefixes them with the migration's name.
//
// Time: O(b + i) | Space: O(b + i), where b is the size of the migration file
// and i the number of its indexes, plus what the applier costs.
func (s *Service) applyOne(ctx context.Context, repoPath string, m Migration) error {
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
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}
		specs = append(specs, domain.IndexSpec{Name: field, Fields: []string{field}})
	}

	return s.files.WithSchemaFile(ctx, payload.Schema, func(schemaPath string) error {
		return s.applier.Apply(ctx, repoPath, collection, schemaPath, specs)
	})
}

// discoverMigrations returns the migrations of the repository at repoPath in
// the order they apply. Among the files of its migrations directory, those
// named <4 or more digits>_<slug>.json are migrations, the slug made of
// ASCII letters, digits, "-" and "_" and starting with a letter or a digit;
// they are sorted by the number as a number (so 10000 comes after 9999 and
// 00002 equals 0002), then by name. Other files ending in ".json", in that
// exact case, are errors; every other file is ignored.
//
// Errors: "read migrations dir: <cause>" when the directory cannot be
// listed; ErrInvalidMigrationName, followed by the file name, for the first
// bad name in the order of the file names; "parse migration number <file>:
// <cause>" (without the sentinel) for a number too large for an int.
//
// Time: O(m·log m + n) | Space: O(n), where n is the number of files listed
// and m the number of migrations among them.
func discoverMigrations(ctx context.Context, files MigrationFiles, repoPath string) ([]Migration, error) {
	dir, names, err := files.List(ctx, repoPath)
	if err != nil {
		return nil, fmt.Errorf("read migrations dir: %w", err)
	}

	migrations := make([]Migration, 0, len(names))
	for _, name := range names {
		matches := migrationFilePattern.FindStringSubmatch(name)
		if matches == nil {
			if strings.HasSuffix(name, ".json") {
				return nil, fmt.Errorf("%w: %s", ErrInvalidMigrationName, name)
			}
			continue
		}
		number, err := strconv.Atoi(matches[1])
		if err != nil {
			return nil, fmt.Errorf("parse migration number %s: %w", name, err)
		}
		migrations = append(migrations, Migration{
			Name:     strings.TrimSuffix(name, ".json"),
			Number:   number,
			Slug:     matches[2],
			FullPath: filepath.Join(dir, name),
		})
	}

	sort.Slice(migrations, func(i, j int) bool {
		if migrations[i].Number != migrations[j].Number {
			return migrations[i].Number < migrations[j].Number
		}
		return migrations[i].Name < migrations[j].Name
	})

	return migrations, nil
}

func stringSet(values []string) map[string]struct{} {
	set := make(map[string]struct{}, len(values))
	for _, v := range values {
		set[v] = struct{}{}
	}
	return set
}

func filterPending(migrations []Migration, applied map[string]struct{}) []Migration {
	pending := make([]Migration, 0, len(migrations))
	for _, m := range migrations {
		if _, ok := applied[m.Name]; ok {
			continue
		}
		pending = append(pending, m)
	}
	return pending
}

func verifyAppliedExist(applied map[string]struct{}, migrations []Migration) error {
	known := make(map[string]struct{}, len(migrations))
	for _, m := range migrations {
		known[m.Name] = struct{}{}
	}
	for name := range applied {
		if _, ok := known[name]; !ok {
			return fmt.Errorf("%w: %s", ErrAppliedMissing, name)
		}
	}
	return nil
}

func truncateAtTarget(pending []Migration, target int, all []Migration, applied map[string]struct{}) ([]Migration, error) {
	found := false
	for _, m := range all {
		if m.Number == target {
			found = true
			break
		}
	}
	if !found {
		return nil, fmt.Errorf("%w: %04d", ErrTargetNotFound, target)
	}

	truncated := make([]Migration, 0, len(pending))
	for _, m := range pending {
		if m.Number > target {
			break
		}
		truncated = append(truncated, m)
	}
	return truncated, nil
}
