package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	_ "modernc.org/sqlite"
)

// ErrPathRequired reports a blank sidecar path. OpenWithOptions and the
// methods of Sidecar return it, itself; the CLI prints its text.
var ErrPathRequired = errors.New("sqlite path required")

// busyTimeout is how long every connection this package opens waits for a
// lock that another connection holds (another sync, a checkpoint, a writer's
// commit) before it fails with SQLITE_BUSY.
const busyTimeout = 5 * time.Second

// walSizeLimit truncates the WAL after checkpoints so one large batch does not
// leave a large -wal file behind.
const walSizeLimit = 64 << 20

// OpenOptions are what a caller may choose of a Store: its connection
// settings and its clock.
type OpenOptions struct {
	// Fast trades durability of the last transactions on power loss for
	// speed (synchronous=NORMAL, larger cache). The default is
	// synchronous=FULL. Both modes use WAL, so the database never corrupts.
	Fast bool
	// Clock gives the time a duplicate key of a unique spec is stamped with
	// when a sync first sees it colliding (ledger_index_violations
	// .detected_at, in Unix nanoseconds). A composition root passes the wall
	// clock of its process; nil is that clock too (platform.RealClock).
	Clock chain.Clock
}

// Open opens the sidecar at path with the default, durable settings; see
// OpenWithOptions. Only tests call it, in this package, in gitrepo and in
// the SDK: production code chooses its settings through OpenWithOptions.
//
// Time: see OpenWithOptions.
func Open(ctx context.Context, path string) (*Store, error) {
	return OpenWithOptions(ctx, path, OpenOptions{})
}

// OpenWithOptions opens the sidecar at path, creating it and its directories
// when they are missing, and brings its schema to SchemaVersion. path is a
// file path, a "file:" URI (passed on as it is: its directory must exist) or
// ":memory:".
//
// Guarantees: an up-to-date sidecar opens with reads only, so it opens while
// another process writes to it; any other sidecar is created or migrated in
// one transaction, which a ctx that ends rolls back. A refused path creates
// nothing.
// Errors: ErrPathRequired, itself, for a blank path, and dataSourceName's
// for a path with '?', exact; ErrSchemaTooNew, wrapped, for a sidecar of a
// newer release; one that wraps nothing for a version marker that is not a
// number. Other errors name the failed step and wrap the cause, the error
// of ctx among them.
// Concurrency: safe from any goroutine; each call opens a handle of its own.
// The schema check and the migration run under ctx, and wait for the locks
// of other connections up to the busy timeout.
//
// Time: O(c + i) | Space: O(u) for an up-to-date sidecar, where c is the
// number of collections, i the number of indexes of their tables and u the
// number of legacy UNIQUE indexes (see schemaCurrent); a migration adds
// migrateSchema's cost.
func OpenWithOptions(ctx context.Context, path string, opts OpenOptions) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, ErrPathRequired
	}
	dsn, err := dataSourceName(path, opts)
	if err != nil {
		return nil, err
	}
	if path != ":memory:" && !strings.HasPrefix(path, "file:") {
		if dir := filepath.Dir(path); dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("create sqlite dir: %w", err)
			}
		}
	}

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	store := &Store{db: db, clock: opts.Clock}
	if store.clock == nil {
		store.clock = platform.RealClock{}
	}
	current, err := store.schemaCurrent(ctx)
	if err == nil && !current {
		err = store.migrateSchema(ctx)
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

// dataSourceName applies the connection settings through modernc's _pragma
// parameters, which run on every new connection: PRAGMAs executed once after
// sql.Open would be lost if database/sql ever replaced the pooled connection.
//
//   - WAL lets readers (desktop consumers, sqlite3, SDK queries) read while a sync
//     writes, and lets the sync commit while readers hold a snapshot.
//   - busy_timeout makes writers queue behind each other instead of failing.
//   - _txlock=immediate takes the write lock at BEGIN, where busy_timeout
//     applies. A deferred transaction that reads and then writes fails at
//     once with SQLITE_BUSY in WAL mode when another writer committed in
//     between; busy_timeout cannot help there.
//
// A "file:" URI keeps its own parameters, and the settings follow them.
// Errors: one that names the path, and wraps nothing, for a plain path with
// a '?', which the driver would cut there, silently opening another file.
// Why not fileURI, which keeps a '?' in the name: the caller's path goes to
// SQLite as it is, so a URI or ":memory:" keeps working, and a plain path,
// which SQLite never reads as a URI, has no other character to escape; the
// text is pinned by TestCharConnectionSettings and the refusal by
// TestCharOpenPathRules.
//
// Time: O(n) | Space: O(n), where n is the length of path.
func dataSourceName(path string, opts OpenOptions) (string, error) {
	isURI := strings.HasPrefix(path, "file:")
	if !isURI && strings.Contains(path, "?") {
		return "", fmt.Errorf("sqlite path must not contain '?': %s", path)
	}
	pragmas := []string{
		fmt.Sprintf("busy_timeout(%d)", busyTimeout.Milliseconds()),
		"journal_mode(WAL)",
		fmt.Sprintf("journal_size_limit(%d)", walSizeLimit),
		"foreign_keys(1)",
	}
	if opts.Fast {
		pragmas = append(pragmas, "synchronous(NORMAL)", "temp_store(MEMORY)", "cache_size(-20000)")
	} else {
		pragmas = append(pragmas, "synchronous(FULL)")
	}
	params := url.Values{}
	for _, pragma := range pragmas {
		params.Add("_pragma", pragma)
	}
	params.Set("_txlock", "immediate")
	separator := "?"
	if isURI && strings.Contains(path, "?") {
		separator = "&"
	}
	return path + separator + params.Encode(), nil
}

// OpenExisting opens the SQLite file at path, which must exist, on a pool of
// one connection, for the callers that inspect or maintain a sidecar without
// migrating it: SnapshotTo and the methods of Sidecar.
// The open string is fileURI's, so '?', '#' and '%' stay part of the file
// name, with mode=rw, the busy timeout and, when queryOnly, query_only(1).
//
// Requires: path is not blank; each caller refuses a blank one in its own
// words.
// Guarantees: a missing file is never created, not even when it disappears
// after the caller checked it (mode=rw); with queryOnly a statement that
// writes is refused, as long as none switches it off: query_only is a
// PRAGMA, so a caller that runs a text it did not write lets it hold one
// statement only (ExplainQueryPlan). Nothing is opened before the first
// query.
// Errors: those of filepath.Abs (the working directory cannot be read) and
// of sql.Open, bare: each caller names the step.
// Concurrency: safe from any goroutine; each call opens a handle of its own,
// which shares the file with other connections through SQLite's locks.
// Why mode=rw even to read: the connection is then read-write at the file
// level, so when it closes as the last one on a WAL database it checkpoints
// and removes the -wal and -shm files it had to create. mode=ro leaves them
// behind, possibly owned by another user (a root backup job), and the next
// sync fails on them. query_only(1) refuses the writes of the statements
// these callers run all the same.
// Why one connection: the pragmas of the open string apply to it, and the
// caller's statements run on one session.
//
// Time: O(n) | Space: O(n), where n is the length of path; a relative path
// adds a system call for the working directory.
func OpenExisting(path string, queryOnly bool) (*sql.DB, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	query := url.Values{"mode": {"rw"}, "_pragma": {fmt.Sprintf("busy_timeout(%d)", busyTimeout.Milliseconds())}}
	if queryOnly {
		query.Add("_pragma", "query_only(1)")
	}
	db, err := sql.Open("sqlite", fileURI(abs, query))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

// fileURI builds the SQLite URI filename of an absolute path, followed by
// query. A URI (rather than a plain path) is required for the mode
// parameter, and its percent-encoding keeps paths with '?', '#' or '%'
// intact; the driver would otherwise cut a plain path at the first '?', and
// SQLite would end a URI's path at a '?' or '#'.
//
// Requires: absPath is absolute; a relative one would read as the URI's
// authority.
//
// Time: O(n) | Space: O(n), where n is the length of the path and the query.
func fileURI(absPath string, query url.Values) string {
	p := filepath.ToSlash(absPath)
	if filepath.VolumeName(absPath) != "" && !strings.HasPrefix(p, "/") {
		// Windows: file:///C:/dir/index.db
		p = "/" + p
	}
	u := url.URL{Scheme: "file", Path: p, RawQuery: query.Encode()}
	return u.String()
}
