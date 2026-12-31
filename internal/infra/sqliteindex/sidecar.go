package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"

	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
)

// Sidecar works on a sidecar file that exists, without a Store: it
// implements maintenance.SidecarMaintainer (Maintain), doctor.SidecarProbe
// (IndexHead) and what `query explain` asks its plan of (ExplainQueryPlan,
// in explain.go), and tells a root whether there is a file at all (Exists). The zero value is
// ready to use.
//
// Invariants: it never creates a sidecar and never touches its schema.
// Concurrency: a value without state; every call opens its own connection
// and closes it before returning, so calls may run at once, with each other
// and with an index sync, whose locks they wait for up to the busy timeout.
// Why not a Store: opening a Store creates and migrates the schema, while
// maintenance, doctor and query explain must never create a sidecar they
// were only asked to compact, inspect or read (a desktop consumer compares
// the bytes of an empty sidecar). Every method opens the file through
// OpenExisting instead, the open string every connection to an existing
// sidecar shares.
type Sidecar struct{}

// Maintain checkpoints the write-ahead log (truncating it) and refreshes the
// query planner statistics. A missing database is skipped, not created.
//
// Guarantees: report.Path is dbPath whatever happens; a skipped report says
// why; Optimized is set only when both steps succeeded. A sidecar deleted
// after the existence check is not created either (OpenExisting opens with
// mode=rw).
// Errors: databaseExists' and openSidecar's. Other errors name the failed
// step and wrap the cause.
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
	db, err := openSidecar(dbPath, false)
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
// without -wal and -shm files (see OpenExisting).
// Errors: databaseExists' and openSidecar's. Other errors name the failed
// step and wrap the cause, for a database that is not a sidecar among
// others.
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
	db, err := openSidecar(dbPath, true)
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

// Exists reports whether a sidecar file is at dbPath, for a root that has
// the sidecar examined only when there is one (the SDK's Doctor): it asks
// before it names the path to the diagnosis, which reports a sidecar that
// is missing as a finding.
//
// Guarantees: nothing is opened or created. A blank path and a directory
// are no sidecar: false, without an error.
// Errors: that of the stat, as it is, for anything but a missing file: the
// caller says what it was doing.
//
// Time: O(1) | Space: O(1): one stat.
func (Sidecar) Exists(dbPath string) (bool, error) {
	if strings.TrimSpace(dbPath) == "" {
		return false, nil
	}
	info, err := os.Stat(dbPath)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return false, nil
	case err != nil:
		return false, err
	}
	return !info.IsDir(), nil
}

// openSidecar returns OpenExisting's one-connection handle on the database
// at dbPath for Maintain and IndexHead, query-only when queryOnly. Nothing
// is opened until the first query, and the file is never created.
//
// Errors: one that quotes the path, and wraps nothing, for a path with a
// '?'; OpenExisting's, wrapped under the name of the step.
// Why a '?' is refused although the open string would keep it: the Store
// refuses such a path (OpenWithOptions), so no sync can ever write a sidecar
// there, and maintenance and doctor say so in the same way;
// TestSidecarRejectsAmbiguousPaths pins it.
// Why no context: sql.Open does no I/O; the queries that follow take the
// caller's.
//
// Time: O(n) | Space: O(n), where n is the length of the path; a relative
// path adds a system call for the working directory.
func openSidecar(dbPath string, queryOnly bool) (*sql.DB, error) {
	if strings.Contains(dbPath, "?") {
		return nil, fmt.Errorf("sqlite path %q must not contain '?'", dbPath)
	}
	db, err := OpenExisting(dbPath, queryOnly)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	return db, nil
}

// databaseExists reports whether a file is at dbPath, without creating
// anything.
//
// Errors: ErrPathRequired, itself, for a blank path; one that names the
// path, and wraps nothing, for a directory; the error of the stat, wrapped
// under the name of the step, but for a missing file, which is false.
//
// Time: O(1) | Space: O(1): one stat.
func databaseExists(dbPath string) (bool, error) {
	if strings.TrimSpace(dbPath) == "" {
		return false, ErrPathRequired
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
