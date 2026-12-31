package filesystem

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// migrationsDir is the directory of a repository, beside db.yaml, that holds
// its migration files.
const migrationsDir = "migrations"

// MigrationFiles implements migrate.MigrationFiles on the local file system:
// it lists and reads the files of the migrations directory of the repository
// at RepoPath. The composition roots set RepoPath to the path
// the driver resolved, the one the migration use case is bound to; the zero
// value lists the migrations of the working directory, since an empty
// RepoPath names it.
//
// Contexts: List and Read honour theirs before they touch the file system:
// the migration use case lists the directory once and reads one file for
// each migration it applies, so an apply whose context ends stops between
// two files; WithSchemaFile writes nothing with a context that has ended.
// Concurrency: RepoPath is set before the value is used and never changes,
// so one value may serve any number of goroutines.
type MigrationFiles struct {
	// RepoPath is the repository whose migrations directory List lists.
	RepoPath string
}

// List returns dir, the directory <RepoPath>/migrations, and the name of
// every entry of it that is not a directory, in name order (os.ReadDir sorts
// them). A symbolic link counts as a file, wherever it points. A repository
// without the directory has no files: nil names and no error. Names and not
// paths: the use case joins a name to dir only for the files that are
// migrations.
//
// Errors: ctx.Err(), as it is, once ctx has ended, with nothing read; the
// error of os.ReadDir, unwrapped (also when migrations is a file: it cannot
// be listed); the use case says it was reading the migrations directory.
// Concurrency: safe from any goroutine; it only reads the directory.
//
// Time: O(n·log n) | Space: O(n), where n is the number of entries of the
// directory.
func (f MigrationFiles) List(ctx context.Context) (string, []string, error) {
	dir := filepath.Join(f.RepoPath, migrationsDir)
	if err := ctx.Err(); err != nil {
		return dir, nil, err
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return dir, nil, nil
	}
	if err != nil {
		return dir, nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			names = append(names, entry.Name())
		}
	}
	return dir, names, nil
}

// Read returns the content of the migration file at path, byte for byte.
//
// Errors: ctx.Err(), as it is, once ctx has ended, with nothing read; the
// error of os.ReadFile, unwrapped (a file removed since it was listed reads
// as fs.ErrNotExist); the use case says it was reading a migration.
// Concurrency: safe from any goroutine.
//
// Time: O(b) | Space: O(b), where b is the size of the file.
func (MigrationFiles) Read(ctx context.Context, path string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return os.ReadFile(path)
}

// WithSchemaFile writes schema to a new file named ledgerdb-migrate-*.json
// (the * random) in the system's temporary directory, private to the user,
// calls use with its path, and removes the file when use returns, whatever
// happened. No production code calls it since the collection use case takes
// a schema as bytes, which a migration hands over directly; it stays
// because TestMigrationFilesWithSchemaFile pins it.
//
// Requires: use is done with the path when it returns.
// Guarantees: use sees schema byte for byte; it is not called when the file
// cannot be written; no file is left behind, unless removing it fails.
// Errors: ctx.Err(), as it is, once ctx has ended, before the file is
// created; use's error as it is. Other errors name the failed step
// (creating, writing or closing the file) and wrap the operating system's
// error. A failure to remove the file is ignored.
// Concurrency: safe from any goroutine; every call has a file of its own.
//
// Time: O(b) | Space: O(1), where b is the size of schema, plus what use
// costs.
func (MigrationFiles) WithSchemaFile(ctx context.Context, schema []byte, use func(path string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tmp, err := os.CreateTemp("", "ledgerdb-migrate-*.json")
	if err != nil {
		return fmt.Errorf("create temp schema: %w", err)
	}
	path := tmp.Name()
	defer func() {
		_ = os.Remove(path)
	}()
	if _, err := tmp.Write(schema); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp schema: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp schema: %w", err)
	}
	return use(path)
}
