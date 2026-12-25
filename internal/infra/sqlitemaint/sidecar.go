// Package sqlitemaint maintains and probes the SQLite index sidecar.
//
// It deliberately does not use sqliteindex.Store: opening a Store creates and
// migrates the schema, while maintenance and doctor must never create a
// sidecar they were only asked to compact or inspect (a desktop consumer compares the
// bytes of an empty sidecar).
//
// Errors: an error says what was being done and wraps its cause, the
// driver's or the file system's error, when there is one. A missing sidecar
// is not an error: Maintain reports it skipped and IndexHead reports it
// absent.
//
// Concurrency: a Sidecar is a value that never changes; every call opens its
// own connection and closes it before returning, so calls may run at once,
// with each other and with an index sync, whose locks they wait for up to
// the busy timeout.
package sqlitemaint

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	_ "modernc.org/sqlite"
)

// DefaultBusyTimeout bounds waits on locks held by other connections (an
// index sync, external readers).
const DefaultBusyTimeout = 5 * time.Second

// Sidecar implements maintenance.SidecarMaintainer and doctor.SidecarProbe.
//
// BusyTimeout bounds how long a call waits for another connection's lock; a
// zero or negative value means DefaultBusyTimeout.
type Sidecar struct {
	BusyTimeout time.Duration
}

// New returns a Sidecar with DefaultBusyTimeout.
func New() Sidecar {
	return Sidecar{BusyTimeout: DefaultBusyTimeout}
}

// Maintain checkpoints the write-ahead log (truncating it) and refreshes the
// query planner statistics. A missing database is skipped, not created.
//
// Guarantees: report.Path is dbPath whatever happens; a skipped report says
// why; Optimized is set only when both steps succeeded.
// Errors: databaseExists' and open's; "sqlite wal checkpoint: " and "sqlite
// optimize: " with the cause.
//
// Time: O(w) | Space: O(1), where w is the size of the write-ahead log, which
// the checkpoint copies into the database; plus what PRAGMA optimize decides
// to analyze.
func (s Sidecar) Maintain(ctx context.Context, dbPath string) (maintenanceapp.SidecarReport, error) {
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
	db, err := s.open(dbPath, false)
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
// Guarantees: a missing database reports Exists false and is not created;
// an existing one reports Exists true, errors included, with an empty
// LastCommit when it was never synced (no state row) and the commit trimmed
// of spaces otherwise.
// Errors: databaseExists' and open's; "read ledger_index_state: " and the
// cause, for a database that is not a sidecar among others.
//
// Time: O(1) | Space: O(1): one query.
func (s Sidecar) IndexHead(ctx context.Context, dbPath string) (doctorapp.SidecarHead, error) {
	exists, err := databaseExists(dbPath)
	if err != nil {
		return doctorapp.SidecarHead{}, err
	}
	if !exists {
		return doctorapp.SidecarHead{}, nil
	}
	db, err := s.open(dbPath, true)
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

// open returns a one-connection handle on the database at dbPath whose
// connection waits s.BusyTimeout for locks and, when queryOnly, refuses
// every write. Nothing is opened until the first query, and the file is
// never created here: the callers check that it exists first.
//
// Errors: "sqlite path <path> must not contain '?'", quoted, for a path the
// driver would cut at the '?', opening another file; "open sqlite: " and
// the cause.
// Why no context: sql.Open does no I/O; the queries that follow take the
// caller's.
//
// Time: O(n) | Space: O(n), where n is the length of the path.
func (s Sidecar) open(dbPath string, queryOnly bool) (*sql.DB, error) {
	if strings.Contains(dbPath, "?") {
		return nil, fmt.Errorf("sqlite path %q must not contain '?'", dbPath)
	}
	timeout := s.BusyTimeout
	if timeout <= 0 {
		timeout = DefaultBusyTimeout
	}
	query := url.Values{}
	query.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", timeout.Milliseconds()))
	if queryOnly {
		// Refuse any write, even one a future query would attempt by mistake.
		query.Add("_pragma", "query_only(1)")
	}
	db, err := sql.Open("sqlite", dbPath+"?"+query.Encode())
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// One connection: pragmas from the DSN apply to it and the checkpoint is
	// not raced by a second pooled connection of our own.
	db.SetMaxOpenConns(1)
	return db, nil
}

// databaseExists reports whether a file is at dbPath, without creating
// anything.
//
// Errors: "sqlite path required" for a blank path; "stat sqlite database: "
// and the cause, but for a missing file, which is false; "sqlite path <path>
// is a directory".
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
