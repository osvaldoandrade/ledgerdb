package ledgerdbsdk

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

type IndexSyncResult struct {
	Reset        bool
	Fetched      bool
	Commits      int
	TxsApplied   int
	DocsUpserted int
	DocsDeleted  int
	Collections  int
	LastCommit   string
	// UniqueViolations is the number of duplicate keys currently recorded for
	// unique index specs (ledger_index_violations). Uniqueness is not enforced
	// at write time; the sidecar reports violations instead of failing.
	UniqueViolations int
}

type IndexedDoc struct {
	DocID             string
	Payload           json.RawMessage
	TxHash            string
	TxID              string
	Op                string
	SchemaVersion     string
	UpdatedAtUnixNano int64
	Deleted           bool
}

// OpenIndex opens the SQLite index database.
func (c *Client) OpenIndex(ctx context.Context) error {
	c.mu.Lock()
	if c.indexStore != nil {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	store, err := sqliteindex.OpenWithOptions(c.cfg.Index.DBPath, sqliteindex.OpenOptions{Fast: c.cfg.Index.Fast})
	if err != nil {
		return err
	}
	if err := store.DB().PingContext(ctx); err != nil {
		_ = store.Close()
		return fmt.Errorf("ping sqlite: %w", err)
	}

	c.mu.Lock()
	c.indexStore = store
	c.db = store.DB()
	c.mu.Unlock()
	return nil
}

// DB exposes the SQLite database handle.
func (c *Client) DB() (*sql.DB, error) {
	return c.indexDB()
}

// Query runs a SQL query against the SQLite sidecar.
func (c *Client) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	db, err := c.indexDB()
	if err != nil {
		return nil, err
	}
	return db.QueryContext(ctx, query, args...)
}

// QueryCursorVersion is the current schema version of paginated-query cursors.
const QueryCursorVersion = 1

// DefaultQueryPageLimit is the page size used by QueryPaginated when limit <= 0.
const DefaultQueryPageLimit = 100

// QueryRow is a single materialized row returned by QueryPaginated. Keys are
// the column names from the query.
type QueryRow map[string]any

type queryCursor struct {
	Version int `json:"v"`
	Offset  int `json:"off"`
}

// QueryPaginated runs a SQL query with cursor-based pagination.
//
// Constraints:
//   - query MUST include an ORDER BY clause so that pages are stable across
//     calls; otherwise SQLite is free to return rows in any order. The check is
//     a best-effort textual scan.
//   - query MUST NOT include its own LIMIT/OFFSET; QueryPaginated appends them.
//
// The cursor is opaque (base64-encoded JSON). Pass "" to read the first page;
// when the returned nextCursor is empty there are no more rows.
//
// Rows are materialized into memory because pagination already implies bounded
// page size. Use Query() for streaming reads when you do not need pagination.
func (c *Client) QueryPaginated(ctx context.Context, query string, args []any, cursor string, limit int) ([]QueryRow, string, error) {
	db, err := c.indexDB()
	if err != nil {
		return nil, "", err
	}
	if !hasOrderBy(query) {
		return nil, "", ErrMissingOrderBy
	}
	if limit <= 0 {
		limit = DefaultQueryPageLimit
	}

	offset := 0
	if cursor != "" {
		decoded, err := decodeQueryCursor(cursor)
		if err != nil {
			return nil, "", err
		}
		offset = decoded.Offset
	}

	// Request one extra row so we can detect whether more pages exist without
	// running a separate count.
	paged := strings.TrimRight(strings.TrimSpace(query), ";")
	paged = fmt.Sprintf("%s LIMIT %d OFFSET %d", paged, limit+1, offset)

	rows, err := db.QueryContext(ctx, paged, args...)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = rows.Close() }()

	cols, err := rows.Columns()
	if err != nil {
		return nil, "", err
	}

	out := make([]QueryRow, 0, limit)
	hasMore := false
	for rows.Next() {
		if len(out) >= limit {
			hasMore = true
			break
		}
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, "", err
		}
		row := make(QueryRow, len(cols))
		for i, name := range cols {
			row[name] = raw[i]
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}

	nextCursor := ""
	if hasMore {
		nextCursor = encodeQueryCursor(offset + limit)
	}
	return out, nextCursor, nil
}

// hasOrderBy is a best-effort textual check that the query contains an ORDER BY
// clause. It does not attempt to parse SQL.
func hasOrderBy(query string) bool {
	upper := strings.ToUpper(query)
	return strings.Contains(upper, "ORDER BY")
}

func encodeQueryCursor(offset int) string {
	raw, err := json.Marshal(queryCursor{Version: QueryCursorVersion, Offset: offset})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeQueryCursor(token string) (queryCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return queryCursor{}, fmt.Errorf("%w: %v", ErrInvalidCursor, err)
	}
	var c queryCursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return queryCursor{}, fmt.Errorf("%w: %v", ErrInvalidCursor, err)
	}
	if c.Version != QueryCursorVersion {
		return queryCursor{}, fmt.Errorf("%w: unsupported version %d", ErrInvalidCursor, c.Version)
	}
	if c.Offset < 0 {
		return queryCursor{}, fmt.Errorf("%w: negative offset", ErrInvalidCursor)
	}
	return c, nil
}

// GetIndexed reads a document from the SQLite sidecar (key-value path).
func (c *Client) GetIndexed(ctx context.Context, collection, docID string) (IndexedDoc, error) {
	db, err := c.indexDB()
	if err != nil {
		return IndexedDoc{}, err
	}
	table := sqliteindex.TableNameForCollection(collection)
	stmt := fmt.Sprintf(
		`SELECT doc_id, payload, tx_hash, tx_id, op, schema_version, updated_at, deleted FROM %s WHERE doc_id = ?`,
		sqliteindex.QuoteIdent(table),
	)
	var payload []byte
	var schemaVersion sql.NullString
	var updatedAt int64
	var deleted int
	var record IndexedDoc
	err = db.QueryRowContext(ctx, stmt, docID).Scan(
		&record.DocID,
		&payload,
		&record.TxHash,
		&record.TxID,
		&record.Op,
		&schemaVersion,
		&updatedAt,
		&deleted,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return IndexedDoc{}, ErrNotFound
		}
		return IndexedDoc{}, err
	}
	if schemaVersion.Valid {
		record.SchemaVersion = schemaVersion.String
	}
	record.Payload = payload
	record.UpdatedAtUnixNano = updatedAt
	record.Deleted = deleted == 1
	return record, nil
}

// GetIndexedInto reads a document from the SQLite sidecar and unmarshals it.
func (c *Client) GetIndexedInto(ctx context.Context, collection, docID string, target any) (IndexedDoc, error) {
	doc, err := c.GetIndexed(ctx, collection, docID)
	if err != nil {
		return IndexedDoc{}, err
	}
	if len(doc.Payload) > 0 {
		if err := json.Unmarshal(doc.Payload, target); err != nil {
			return IndexedDoc{}, err
		}
	}
	return doc, nil
}

// SyncIndex runs a single index sync.
func (c *Client) SyncIndex(ctx context.Context) (IndexSyncResult, error) {
	service, opts, err := c.indexSyncService()
	if err != nil {
		return IndexSyncResult{}, err
	}
	result, err := service.Sync(ctx, c.cfg.RepoPath, opts)
	if err != nil {
		return IndexSyncResult{}, err
	}
	return toIndexSyncResult(result), nil
}

// watchMaxBackoff caps the retry delay after consecutive sync failures
// (unless Index.Interval is longer, which is then used as is).
const watchMaxBackoff = time.Minute

// watchState is one running index watch.
type watchState struct {
	cancel context.CancelFunc
	// done is closed after the loop has returned and closed both channels.
	done chan struct{}
	// results and errs hold at most one pending value each; the loop never
	// blocks on them (see offerResult and offerError).
	results chan IndexSyncResult
	errs    chan error
}

func newWatchState(cancel context.CancelFunc) *watchState {
	return &watchState{
		cancel:  cancel,
		done:    make(chan struct{}),
		results: make(chan IndexSyncResult, 1),
		errs:    make(chan error, 1),
	}
}

// end marks the loop as finished and closes its channels. done is closed
// first: a caller that sees WatchResults or WatchErrors closed must also see
// the loop as finished, so that StartIndexWatch right after does not report
// ErrWatchRunning. (Deferred closes ran in reverse order and closed done
// last.)
func (w *watchState) end() {
	close(w.done)
	close(w.errs)
	close(w.results)
}

// finished reports whether the loop has exited (its context was canceled).
func (w *watchState) finished() bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

// watchLoopConfig is the subset of IndexConfig that drives the loop.
type watchLoopConfig struct {
	interval    time.Duration
	jitter      time.Duration
	maxBackoff  time.Duration
	emit        bool
	onlyChanges bool
}

// retryDelay returns the wait before the next sync after failures
// consecutive failures: the poll interval, doubled per extra failure and
// capped at maxBackoff (never shorter than the interval itself).
func (cfg watchLoopConfig) retryDelay(failures int) time.Duration {
	delay := cfg.interval
	limit := max(cfg.maxBackoff, cfg.interval)
	for i := 1; i < failures && delay < limit; i++ {
		delay *= 2
	}
	return min(delay, limit)
}

// StartIndexWatch starts a polling loop that keeps SQLite in sync until ctx
// is canceled or StopIndexWatch (or Close) is called.
//
// Sync failures do not stop the loop: each one is reported on WatchErrors and
// retried with exponential backoff (starting at Index.Interval, capped at one
// minute). The loop never waits for consumers: unread values are coalesced
// (see WatchResults and WatchErrors), so reading the channels is optional.
func (c *Client) StartIndexWatch(ctx context.Context) error {
	if c.cfg.Index.Interval <= 0 {
		return fmt.Errorf("index watch interval must be > 0")
	}
	if c.cfg.Index.Jitter < 0 {
		return fmt.Errorf("index watch jitter must be >= 0")
	}

	// Hold the lock for the whole start so concurrent calls cannot both start
	// a loop.
	c.watchMu.Lock()
	defer c.watchMu.Unlock()
	if c.watch != nil {
		if !c.watch.finished() {
			return ErrWatchRunning
		}
		// The previous loop ended because its parent context was canceled.
		c.watch.cancel()
		c.watch = nil
	}

	service, opts, err := c.indexSyncService()
	if err != nil {
		return err
	}

	watchCtx, cancel := context.WithCancel(ctx)
	w := newWatchState(cancel)
	cfg := watchLoopConfig{
		interval:    c.cfg.Index.Interval,
		jitter:      c.cfg.Index.Jitter,
		maxBackoff:  watchMaxBackoff,
		emit:        c.cfg.Index.EmitResults,
		onlyChanges: c.cfg.Index.OnlyChanges,
	}
	repoPath := c.cfg.RepoPath
	syncOnce := func(ctx context.Context) (indexapp.SyncResult, error) {
		return service.Sync(ctx, repoPath, opts)
	}
	go runWatchLoop(watchCtx, cfg, syncOnce, w)

	c.watch = w
	return nil
}

// runWatchLoop syncs until ctx is canceled. It only ever blocks inside
// syncOnce and while waiting for the next round, both of which honor ctx, so
// canceling ctx always ends it promptly.
func runWatchLoop(ctx context.Context, cfg watchLoopConfig, syncOnce func(context.Context) (indexapp.SyncResult, error), w *watchState) {
	defer w.end()

	failures := 0
	for {
		result, err := syncOnce(ctx)
		if ctx.Err() != nil {
			// Errors caused by the cancellation itself are not failures.
			return
		}
		if err != nil {
			failures++
			offerError(w.errs, err)
		} else {
			failures = 0
			if cfg.emit && (!cfg.onlyChanges || hasIndexChanges(result)) {
				offerResult(w.results, toIndexSyncResult(result))
			}
		}

		wait := cfg.retryDelay(failures)
		if cfg.jitter > 0 {
			wait += time.Duration(rand.Int64N(int64(cfg.jitter)))
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// offerResult delivers result without blocking. When an unread result is
// pending, the two are merged so counters keep adding up. Only the loop
// sends on results, so after draining the pending value the send succeeds.
func offerResult(results chan IndexSyncResult, result IndexSyncResult) {
	for {
		select {
		case results <- result:
			return
		default:
		}
		select {
		case pending := <-results:
			result = mergeIndexSyncResults(pending, result)
		default:
		}
	}
}

// offerError delivers err without blocking, replacing an unread (older) error.
func offerError(errs chan error, err error) {
	for {
		select {
		case errs <- err:
			return
		default:
		}
		select {
		case <-errs: //nolint:errcheck // dropping the stale error to keep only the latest
		default:
		}
	}
}

// mergeIndexSyncResults folds a newer summary into an unread older one.
func mergeIndexSyncResults(older, newer IndexSyncResult) IndexSyncResult {
	return IndexSyncResult{
		Reset:        older.Reset || newer.Reset,
		Fetched:      older.Fetched || newer.Fetched,
		Commits:      older.Commits + newer.Commits,
		TxsApplied:   older.TxsApplied + newer.TxsApplied,
		DocsUpserted: older.DocsUpserted + newer.DocsUpserted,
		DocsDeleted:  older.DocsDeleted + newer.DocsDeleted,
		// Distinct collections cannot be summed across syncs.
		Collections:      max(older.Collections, newer.Collections),
		LastCommit:       newer.LastCommit,
		UniqueViolations: newer.UniqueViolations,
	}
}

func toIndexSyncResult(result indexapp.SyncResult) IndexSyncResult {
	return IndexSyncResult{
		Reset:        result.Reset,
		Fetched:      result.Fetched,
		Commits:      result.Commits,
		TxsApplied:   result.TxsApplied,
		DocsUpserted: result.DocsUpserted,
		DocsDeleted:  result.DocsDeleted,
		Collections:  result.Collections,
		LastCommit:   result.LastCommit,

		UniqueViolations: result.UniqueViolations,
	}
}

// WatchResults returns the channel of index sync summaries of the current
// watch, or nil when none was started or after StopIndexWatch (receiving from
// nil blocks forever). It holds at most one unread summary: when the consumer
// falls behind, newer summaries are merged into it (counters summed, flags
// OR-ed, LastCommit newest, Collections the largest per-sync count) instead
// of blocking the watch. The channel is closed when the watch stops.
func (c *Client) WatchResults() <-chan IndexSyncResult {
	c.watchMu.Lock()
	defer c.watchMu.Unlock()
	if c.watch == nil {
		return nil
	}
	return c.watch.results
}

// WatchErrors returns the channel of sync failures of the current watch, or
// nil when none was started or after StopIndexWatch. Failures do not stop the
// watch, which keeps retrying with backoff. It holds at most one unread
// failure, the most recent one. The channel is closed when the watch stops.
func (c *Client) WatchErrors() <-chan error {
	c.watchMu.Lock()
	defer c.watchMu.Unlock()
	if c.watch == nil {
		return nil
	}
	return c.watch.errs
}

// StopIndexWatch stops the watch loop and waits for it to exit. It never
// waits for channel consumers; an in-flight sync is interrupted through its
// context. Sync failures are reported only on WatchErrors, so it returns nil.
func (c *Client) StopIndexWatch() error {
	c.watchMu.Lock()
	w := c.watch
	c.watch = nil
	c.watchMu.Unlock()

	if w == nil {
		return nil
	}
	w.cancel()
	<-w.done
	return nil
}

func (c *Client) indexSyncService() (*indexapp.SyncService, indexapp.SyncOptions, error) {
	store, err := c.ensureIndexStore()
	if err != nil {
		return nil, indexapp.SyncOptions{}, err
	}
	opts, err := c.syncOptions()
	if err != nil {
		return nil, indexapp.SyncOptions{}, err
	}
	service := indexapp.NewSyncService(
		c.store,
		c.store,
		store,
		canonicaljson.Canonicalizer{},
		txv3.Decoder{},
		jsonpatch.Patcher{},
		hash.SHA256{},
	)
	return service, opts, nil
}

func hasIndexChanges(result indexapp.SyncResult) bool {
	return result.Commits > 0 || result.TxsApplied > 0 || result.DocsUpserted > 0 || result.DocsDeleted > 0
}
