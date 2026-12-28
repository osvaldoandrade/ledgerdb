package sqliteindex

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// SnapshotTo writes a transactionally consistent copy of the SQLite database
// at srcPath into dstPath, which must not exist yet.
//
// Copying the database file byte by byte while an indexer writes to it can
// capture a torn mix of old and new pages, and in WAL mode the most recent
// commits live only in the -wal file, so a plain copy silently loses them.
// VACUUM INTO reads the database inside a single read transaction (WAL readers
// do not block writers) and writes a compact standalone file that needs no
// -wal or -shm companion.
//
// The source is opened by OpenExisting, which never creates it and, being
// read-write at the file level, removes the -wal and -shm files it has to
// create for a WAL database nobody else has open (see OpenExisting for why
// that matters to a backup run as another user). The connection only ever
// executes VACUUM INTO, which does not modify the source.
//
// Relative paths are resolved against the working directory, and errors
// name the absolute paths.
// Guarantees: a failed snapshot leaves no destination file, and a refused
// one touches neither path.
// Errors: the context's error, bare, before anything is done; "sqlite
// snapshot source path required" and "sqlite snapshot destination path
// required"; checkSnapshotPaths' (the source is checked before the
// destination). Other errors name the failed step and the source ("open
// sqlite <src>: ", "snapshot sqlite <src>: ", "close sqlite <src>: ") and
// wrap the cause; backup prints them as they are.
// Concurrency: safe to call from any goroutine; it shares the source file
// with its writers through SQLite's locks, and waits up to the busy timeout
// for an exclusive one (rollback-journal databases only; WAL readers never
// wait).
//
// Time: O(d) | Space: O(1), where d is the size of the database, read once
// and written once.
func SnapshotTo(ctx context.Context, srcPath, dstPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	src, err := snapshotAbsPath(srcPath, "sqlite snapshot source")
	if err != nil {
		return err
	}
	dst, err := snapshotAbsPath(dstPath, "sqlite snapshot destination")
	if err != nil {
		return err
	}
	if err := checkSnapshotPaths(src, dst); err != nil {
		return err
	}

	db, err := OpenExisting(src, false)
	if err != nil {
		return fmt.Errorf("open sqlite %s: %w", src, err)
	}
	if _, err := db.ExecContext(ctx, "VACUUM INTO ?", dst); err != nil {
		_ = db.Close()
		// Never leave a partial snapshot behind for the caller to archive.
		_ = os.Remove(dst)
		return fmt.Errorf("snapshot sqlite %s: %w", src, err)
	}
	if err := db.Close(); err != nil {
		return fmt.Errorf("close sqlite %s: %w", src, err)
	}
	return nil
}

// snapshotAbsPath returns path made absolute; label names it in errors.
//
// Errors: "<label> path required" for a blank path; "resolve <label> path: "
// and the cause when the working directory cannot be read.
//
// Time: O(n) | Space: O(n), where n is the length of the path; a relative
// path adds a system call for the working directory.
func snapshotAbsPath(path, label string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", fmt.Errorf("%s path required", label)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve %s path: %w", label, err)
	}
	return abs, nil
}

// checkSnapshotPaths checks that src is a regular file and that nothing,
// not even a dangling link, is at dst.
//
// Errors: "sqlite snapshot source <src> does not exist: " and the cause,
// which matches fs.ErrNotExist; "sqlite snapshot source <src> is not a
// regular file"; "sqlite snapshot destination <dst> already exists"; "stat
// sqlite snapshot source: " and "stat sqlite snapshot destination: " with
// the cause.
// Why refuse any existing destination: a failed snapshot removes dst, which
// must then be a partial file of its own, never a file the caller had.
//
// Time: O(1) | Space: O(1): two system calls.
func checkSnapshotPaths(src, dst string) error {
	info, err := os.Stat(src)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("sqlite snapshot source %s does not exist: %w", src, err)
		}
		return fmt.Errorf("stat sqlite snapshot source: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("sqlite snapshot source %s is not a regular file", src)
	}
	if _, err := os.Lstat(dst); err == nil {
		return fmt.Errorf("sqlite snapshot destination %s already exists", dst)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat sqlite snapshot destination: %w", err)
	}
	return nil
}
