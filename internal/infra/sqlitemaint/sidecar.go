// Package sqlitemaint maintains and probes the SQLite index sidecar.
//
// It deliberately does not use sqliteindex.Store: opening a Store creates and
// migrates the schema, while maintenance and doctor must never create a
// sidecar they were only asked to compact or inspect (a desktop consumer compares the
// bytes of an empty sidecar).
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
type Sidecar struct {
	BusyTimeout time.Duration
}

// New returns a Sidecar with DefaultBusyTimeout.
func New() Sidecar {
	return Sidecar{BusyTimeout: DefaultBusyTimeout}
}

// Maintain checkpoints the write-ahead log (truncating it) and refreshes the
// query planner statistics. A missing database is skipped, not created.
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
