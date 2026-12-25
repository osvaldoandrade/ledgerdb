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
// it lists and reads the files of a repository's migrations directory, and
// hands a migration's schema to the collection applier through a temporary
// file. The zero value is ready to use and holds no state, so one value may
// serve any number of goroutines.
//
// None of its methods consults ctx: each one is a short system call or two on
// a small file, and the migration use case has always noticed cancellation
// in the collection applier and the manifest store, not here.
type MigrationFiles struct{}

// List returns dir, the directory <repoPath>/migrations, and the name of
// every entry of it that is not a directory, in name order (os.ReadDir sorts
// them). A symbolic link counts as a file, wherever it points. A repository
// without the directory has no files: nil names and no error. Names and not
// paths: the use case joins a name to dir only for the files that are
// migrations.
//
// Errors: the error of os.ReadDir, unwrapped (also when migrations is a file:
// it cannot be listed); the use case says it was reading the migrations
// directory.
//
// Time: O(n·log n) | Space: O(n), where n is the number of entries of the
// directory.
func (MigrationFiles) List(_ context.Context, repoPath string) (string, []string, error) {
	dir := filepath.Join(repoPath, migrationsDir)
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

// Read returns the content of the migration file at path.
//
// Errors: the error of os.ReadFile, unwrapped (a file removed since it was
// listed reads as fs.ErrNotExist).
//
// Time: O(b) | Space: O(b), where b is the size of the file.
func (MigrationFiles) Read(_ context.Context, path string) ([]byte, error) {
	return os.ReadFile(path)
}

// WithSchemaFile writes schema to a new file named ledgerdb-migrate-*.json
// (the * random) in the system's temporary directory, private to the user,
// calls use with its path, and removes the file when use returns, whatever
// happened.
//
// Errors: "create temp schema: <cause>", "write temp schema: <cause>",
// "close temp schema: <cause>"; use's error as it is.
//
// Time: O(b) | Space: O(1), where b is the size of schema, plus what use
// costs.
func (MigrationFiles) WithSchemaFile(_ context.Context, schema []byte, use func(path string) error) error {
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
