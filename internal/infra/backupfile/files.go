package backupfile

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
)

// Files implements dr.BackupFiles and dr.RestoreFiles on the local file
// system. The zero value is ready to use for a restore; a backup sets
// RepoPath.
//
// Concurrency: the fields are set before the value is used and never
// changed; see the package comment.
type Files struct {
	// RepoPath is the repository whose files RepoFiles archives: the path
	// the driver resolved, which the backup use case is bound to too. A
	// restore leaves it empty, since it never calls RepoFiles; with it
	// empty, RepoFiles reads its roots relative to the working directory.
	RepoPath string
	// createTemp creates the temporary file WriteArchive writes an archive
	// to; nil means os.CreateTemp. Tests set it to inject write, sync and
	// close failures.
	createTemp func(dir, pattern string) (archiveFile, error)
}

// archiveFile is the temporary file an archive is written to before it is
// renamed into place. *os.File satisfies it; tests give a file that fails on
// demand.
//
// Concurrency: one WriteArchive call owns its file.
type archiveFile interface {
	io.Writer
	Name() string
	Sync() error
	Close() error
}

// Abs returns path made absolute against the working directory of the
// process and cleaned, as filepath.Abs does.
//
// Errors: the error of filepath.Abs (the working directory cannot be read),
// unwrapped: the use case says which path it was resolving.
// Concurrency: safe; it only reads the working directory.
//
// Time: O(n) | Space: O(n), where n is the length of the result.
func (Files) Abs(path string) (string, error) {
	return filepath.Abs(path)
}

// Scratch creates a new directory, private to the user (0700), named prefix
// followed by random digits (see os.MkdirTemp), and returns it with remove,
// which deletes it and everything it holds. With near it is made in the
// directory near, or, while near does not exist, in the nearest directory
// above it that does: on the file system where the work of the caller ends
// (the archive of a backup, the target of a restore), so that what is staged
// there needs no room in the system's temporary directory and can be renamed
// into place. With an empty near it is made in the system's temporary
// directory.
//
// Requires: near is absolute and clean, or empty.
// Errors: the error of os.MkdirTemp, unwrapped: the use case says what the
// directory is for. For a directory that does not exist it is the error of
// its stat; with near, that of the last directory tried, which exists: one
// that cannot be written, or a file where a directory was expected. Nothing
// is created then. remove ignores errors, so what it cannot delete stays
// behind.
// Concurrency: safe; every call gets a directory of its own. ctx is not
// consulted: creating one directory is not worth cancelling, and a canceled
// operation stops in its next copy, as it always has.
// Why the walk upwards only for a directory that does not exist: a backup
// creates the directories of its output, and a restore those of its target,
// only once the work is done; until then the nearest directory that exists
// is on the file system they will be on.
//
// Time: O(k), and O(n) for remove | Space: O(1), where k is the number of
// directories above near that do not exist (none: one system call) and n the
// number of entries under the directory when remove runs.
func (Files) Scratch(_ context.Context, near, prefix string) (string, func(), error) {
	dir, err := os.MkdirTemp(near, prefix)
	for near != "" && errors.Is(err, fs.ErrNotExist) {
		parent := filepath.Dir(near)
		if parent == near {
			break
		}
		near = parent
		dir, err = os.MkdirTemp(near, prefix)
	}
	if err != nil {
		return "", nil, err
	}
	return dir, func() { _ = os.RemoveAll(dir) }, nil
}

// contextReader stops a long copy (multi-GB bundles) when ctx is canceled:
// every Read first returns ctx.Err() once ctx has ended.
//
// Concurrency: one copy reads it at a time, like the reader it wraps.
// Why between reads: io.Copy has no context, and a read already under way
// cannot be interrupted portably, so a canceled copy stops at its next read,
// at most one buffer later.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

// Read reads from the wrapped reader unless ctx has ended.
//
// Errors: ctx.Err() as it is once ctx has ended, with nothing read; else the
// wrapped reader's.
//
// Time: O(len(p)) | Space: O(1).
func (c *contextReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// invalidf returns dr.ErrInvalidBackup wrapped with the formatted reason, the
// form every error of the use cases about a bad archive takes:
// "invalid backup archive: <reason>", which errors.Is matches. The reason is
// text, so a cause formatted into it is not in the chain.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is the length of the message.
func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", dr.ErrInvalidBackup, fmt.Sprintf(format, args...))
}
