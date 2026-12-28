// Package sqlitemaint maintains and probes the SQLite index sidecar.
//
// It deliberately does not use sqliteindex.Store: opening a Store creates and
// migrates the schema, while maintenance and doctor must never create a
// sidecar they were only asked to compact or inspect (a desktop consumer
// compares the bytes of an empty sidecar). It opens the file through
// sqliteindex.OpenExisting instead, the open string every connection to an
// existing sidecar shares.
//
// Errors: an error says what was being done and wraps its cause, the
// driver's or the file system's error, when there is one. A missing sidecar
// is not an error: Maintain reports it skipped and IndexHead reports it
// absent.
//
// Concurrency: a Sidecar is a value without state; every call opens its own
// connection and closes it before returning, so calls may run at once, with
// each other and with an index sync, whose locks they wait for up to the
// busy timeout.
package sqlitemaint

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"

	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
)

// Sidecar implements maintenance.SidecarMaintainer and doctor.SidecarProbe.
// The zero value is ready to use.
type Sidecar struct{}

// New returns a Sidecar. It returns the zero value, which is ready to use;
// it stays because the composition root (internal/wire/core) and a test of
// the CLI call it.
func New() Sidecar {
	return Sidecar{}
}

// Maintain checkpoints the write-ahead log (truncating it) and refreshes the
// query planner statistics. A missing database is skipped, not created.
//
// Guarantees: report.Path is dbPath whatever happens; a skipped report says
// why; Optimized is set only when both steps succeeded. A sidecar deleted
// after the existence check is not created either (OpenExisting opens with
// mode=rw).
// Errors: databaseExists' and open's; "sqlite wal checkpoint: " and "sqlite
// optimize: " with the cause.
//
// Time: O(w) | Space: O(1), where w is the size of the write-ahead log, which
// the checkpoint copies into the database; plus what PRAGMA optimize decides
// to analyze.
func (Sidecar) Maintain(ctx context.Context, dbPath string) (maintenanceapp.SidecarReport, error) {
	report := maintenanceapp.SidecarReport{Path: dbPath}
	exists, err := databaseExists(dbPath)
	if err != nil {
		return report, err
	}
	if !exists {
		report.Skipped = true
		report.Reason = "database not found"
		return report, nil
	}
	db, err := open(dbPath, false)
	if err != nil {
		return report, err
	}
	defer func() { _ = db.Close() }()

	// TRUNCATE waits (busy handler) for readers to leave the WAL and then
	// resets it to zero bytes; Busy=1 means readers kept it from completing.
	// LogFrames is -1 when the database is not in WAL mode.
	row := db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)")
	if err := row.Scan(&report.Busy, &report.LogFrames, &report.CheckpointedFrames); err != nil {
		return report, fmt.Errorf("sqlite wal checkpoint: %w", err)
	}
	if _, err := db.ExecContext(ctx, "PRAGMA optimize"); err != nil {
		return report, fmt.Errorf("sqlite optimize: %w", err)
	}
	report.Optimized = true
	return report, nil
}

// IndexHead reads ledger_index_state.last_commit on a query-only connection.
//
// Guarantees: a missing database reports Exists false and is not created,
// not even when it disappears after the existence check; an existing one
// reports Exists true, errors included, with an empty LastCommit when it was
// never synced (no state row) and the commit trimmed of spaces otherwise.
// Nothing is written, and a WAL sidecar nobody else has open is left
// without -wal and -shm files (see sqliteindex.OpenExisting).
// Errors: databaseExists' and open's; "read ledger_index_state: " and the
// cause, for a database that is not a sidecar among others.
//
// Time: O(1) | Space: O(1): one query.
func (Sidecar) IndexHead(ctx context.Context, dbPath string) (doctorapp.SidecarHead, error) {
	exists, err := databaseExists(dbPath)
	if err != nil {
		return doctorapp.SidecarHead{}, err
	}
	if !exists {
		return doctorapp.SidecarHead{}, nil
	}
	db, err := open(dbPath, true)
	if err != nil {
		return doctorapp.SidecarHead{Exists: true}, err
	}
	defer func() { _ = db.Close() }()

	var lastCommit string
	err = db.QueryRowContext(ctx, "SELECT last_commit FROM ledger_index_state WHERE id = 1").Scan(&lastCommit)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return doctorapp.SidecarHead{Exists: true}, nil
	case err != nil:
		return doctorapp.SidecarHead{Exists: true}, fmt.Errorf("read ledger_index_state: %w", err)
	}
	return doctorapp.SidecarHead{Exists: true, LastCommit: strings.TrimSpace(lastCommit)}, nil
}

// open returns sqliteindex.OpenExisting's one-connection handle on the
// database at dbPath, query-only when queryOnly. Nothing is opened until the
// first query, and the file is never created.
//
// Errors: "sqlite path <path> must not contain '?'", quoted; "open sqlite: "
// and the cause.
// Why a '?' is refused although the open string would keep it: the Store
// refuses such a path (sqliteindex.OpenWithOptions), so no sync can ever
// write a sidecar there, and maintenance and doctor say so in the same way;
// TestSidecarRejectsAmbiguousPaths pins it.
// Why no context: sql.Open does no I/O; the queries that follow take the
// caller's.
//
// Time: O(n) | Space: O(n), where n is the length of the path; a relative
// path adds a system call for the working directory.
func open(dbPath string, queryOnly bool) (*sql.DB, error) {
	if strings.Contains(dbPath, "?") {
		return nil, fmt.Errorf("sqlite path %q must not contain '?'", dbPath)
	}
	db, err := sqliteindex.OpenExisting(dbPath, queryOnly)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	return db, nil
}

// databaseExists reports whether a file is at dbPath, without creating
// anything.
//
// Errors: "sqlite path required" for a blank path; "sqlite path <path> is a
// directory"; "stat sqlite database: " and the cause, but for a missing
// file, which is false.
//
// Time: O(1) | Space: O(1): one stat.
func databaseExists(dbPath string) (bool, error) {
	if strings.TrimSpace(dbPath) == "" {
		return false, errors.New("sqlite path required")
	}
	info, err := os.Stat(dbPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("stat sqlite database: %w", err)
	}
	if info.IsDir() {
		return false, fmt.Errorf("sqlite path %s is a directory", dbPath)
	}
	return true, nil
}
