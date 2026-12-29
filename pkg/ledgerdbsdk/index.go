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
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
)

// IndexSyncResult reports what one index sync did, or what the syncs a
// watch merged did (see WatchResults).
type IndexSyncResult struct {
	// Reset reports that the sidecar was emptied and rebuilt because the
	// commit it recorded left the history of main (amend mode).
	Reset bool
	// Fetched reports that the sync fetched origin first.
	Fetched bool
	// Commits counts the commits a history sync replayed; a state sync
	// counts one when main moved, however far.
	Commits      int
	TxsApplied   int
	DocsUpserted int
	DocsDeleted  int
	// Collections counts the collections the sync met.
	Collections int
	// LastCommit is the commit the sidecar corresponds to after the sync.
	LastCommit string
	// UniqueViolations is the number of duplicate keys currently recorded for
	// unique index specs (ledger_index_violations). Uniqueness is not enforced
	// at write time; the sidecar reports violations instead of failing. Every
	// sync re-checks the unique specs its collections declare, so the count
	// is the one of the sidecar as the sync left it.
	UniqueViolations int
}

// IndexedDoc is the row of a document in the sidecar, as the last sync left
// it.
type IndexedDoc struct {
	DocID string
	// Payload is the document as canonical JSON; empty once deleted.
	Payload json.RawMessage
	// TxHash, TxID and Op name the transaction that wrote the row.
	TxHash        string
	TxID          string
	Op            string
	SchemaVersion string
	// UpdatedAtUnixNano is the time of that transaction.
	UpdatedAtUnixNano int64
	// Deleted reports a deleted document, which keeps its row.
	Deleted bool
}

// OpenIndex opens the sidecar at Config.Index.DBPath, creating it and its
// directories and bringing its schema up to date, and checks that it
// answers. It does nothing when the sidecar is open.
//
// Requires: no other call opens the sidecar of the client at the same time:
// the opening runs outside mu, and of two racing first calls the handle set
// first is replaced and stays open. Open opens it before the client is
// shared.
// Guarantees: a ctx that has ended opens and creates nothing; one that ends
// while the schema is checked or migrated stops the opening there, with
// nothing left open.
// Errors: "ping sqlite: <cause>" for a ctx that has ended, and when the
// sidecar does not answer, with the handle closed; those of opening the
// sidecar (see sqliteindex.OpenWithOptions), among them the error of a ctx
// that ended meanwhile, wrapped.
// Concurrency: takes mu, but not while it opens the sidecar.
// Why an ended ctx reads as a failed ping: it always did (the opening
// ignored ctx and the ping then failed on it), and callers match the text.
//
// Time: O(1) | Space: O(1) for an up-to-date sidecar; a migration of its
// schema costs what sqliteindex documents.
func (c *Client) OpenIndex(ctx context.Context) error {
	c.mu.Lock()
	open := c.indexStore != nil
	c.mu.Unlock()
	if open {
		return nil
	}

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("ping sqlite: %w", err)
	}
	store, err := sqliteindex.OpenWithOptions(ctx, c.cfg.Index.DBPath, sqliteindex.OpenOptions{Fast: c.cfg.Index.Fast})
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

// DB exposes the SQLite database handle of the open sidecar, for the
// caller's own queries. The client owns it: Close closes it, and the caller
// must not.
//
// Requires: the caller closes the rows of its queries. The sidecar has a
// single connection, which open rows hold, so every other use of the
// sidecar, a sync of the watch included, waits until they are closed.
// Errors: ErrIndexNotOpen before OpenIndex and after Close.
// Concurrency: takes mu; the handle itself is safe for concurrent use
// (database/sql).
func (c *Client) DB() (*sql.DB, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.db == nil {
		return nil, ErrIndexNotOpen
	}
	return c.db, nil
}

// Query runs a SQL query against the SQLite sidecar.
//
// Requires: the caller closes the rows (see DB).
// Errors: ErrIndexNotOpen; those of database/sql, as they are.
// Concurrency: see DB.
//
// Time: O(1) | Space: O(1) here, plus the cost of the query; the rows
// stream as the caller reads them.
func (c *Client) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	db, err := c.DB()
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

// queryCursor is the content of a paginated-query cursor: its version
// (QueryCursorVersion) and the offset of the page it resumes at.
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
//
// Errors, in this order: ErrIndexNotOpen; ErrMissingOrderBy, itself;
// ErrInvalidCursor, wrapped with the reason; those of database/sql, as they
// are.
// Concurrency: see DB.
//
// Time: O(o + l·k) | Space: O(l·k), plus the cost of the query, where o is
// the offset SQLite skips, l the limit and k the number of columns.
func (c *Client) QueryPaginated(ctx context.Context, query string, args []any, cursor string, limit int) ([]QueryRow, string, error) {
	db, err := c.DB()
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

	// One row more than the page tells whether another page follows,
	// without a separate count.
	paged := fmt.Sprintf("%s LIMIT %d OFFSET %d", strings.TrimRight(strings.TrimSpace(query), ";"), limit+1, offset)
	rows, err := db.QueryContext(ctx, paged, args...)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return nil, "", err
	}

	// Scan copies every column of a row into raw, bytes included, so one
	// raw and its pointers serve every row.
	raw, ptrs := make([]any, len(cols)), make([]any, len(cols))
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	out := make([]QueryRow, 0, limit)
	hasMore := false
	for rows.Next() {
		if len(out) >= limit {
			hasMore = true
			break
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
	if !hasMore {
		return out, "", nil
	}
	return out, encodeQueryCursor(offset + limit), nil
}

// hasOrderBy is a best-effort textual check that the query contains an ORDER BY
// clause. It does not attempt to parse SQL.
//
// Time: O(q) | Space: O(q), where q is the length of query.
func hasOrderBy(query string) bool {
	return strings.Contains(strings.ToUpper(query), "ORDER BY")
}

// encodeQueryCursor returns the cursor of the page that starts at offset:
// the JSON of queryCursor in unpadded base64url.
//
// Time: O(1) | Space: O(1).
func encodeQueryCursor(offset int) string {
	raw, _ := json.Marshal(queryCursor{Version: QueryCursorVersion, Offset: offset}) // two ints always encode
	return base64.RawURLEncoding.EncodeToString(raw)
}

// decodeQueryCursor returns the content of token, a cursor encodeQueryCursor
// made.
//
// Errors: ErrInvalidCursor, wrapped, with the reason: a token that is not
// unpadded base64url or not the JSON of a cursor, another version, or a
// negative offset. The cause of a decoding failure is text only, so that
// ErrInvalidCursor is the one error a caller can match.
//
// Time: O(n) | Space: O(n), where n is the length of token.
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

// GetIndexed reads a document from the SQLite sidecar (key-value path),
// through the sidecar adapter (sqliteindex.Store.ReadDoc), which knows the
// table of every collection.
//
// Guarantees: a deleted document is returned with Deleted set, not as
// ErrNotFound. The row is the one of collection itself, also when another
// collection has the same name in another letter case, whose table SQLite
// would otherwise take for it.
// Errors: ErrIndexNotOpen; ErrNotFound when the sidecar has no row for the
// document; those of database/sql, as they are, among them SQLite's for a
// collection the sidecar has no table for.
// Concurrency: see DB; takes mu to read the handle of the sidecar.
//
// Time: O(log c + log r + p) | Space: O(p), where c is the number of
// collections, r the number of rows of the collection and p the size of the
// payload.
func (c *Client) GetIndexed(ctx context.Context, collection, docID string) (IndexedDoc, error) {
	c.mu.Lock()
	store := c.indexStore
	c.mu.Unlock()
	if store == nil {
		return IndexedDoc{}, ErrIndexNotOpen
	}
	record, found, err := store.ReadDoc(ctx, collection, docID)
	if err != nil {
		return IndexedDoc{}, err
	}
	if !found {
		return IndexedDoc{}, ErrNotFound
	}
	return IndexedDoc{
		DocID:             record.DocID,
		Payload:           record.Payload,
		TxHash:            record.TxHash,
		TxID:              record.TxID,
		Op:                record.Op,
		SchemaVersion:     record.SchemaVersion,
		UpdatedAtUnixNano: record.UpdatedAt,
		Deleted:           record.Deleted,
	}, nil
}

// GetIndexedInto reads a document from the SQLite sidecar and unmarshals it.
// An empty payload, that of a deleted document, leaves target untouched.
//
// Errors: GetIndexed's; the decoding error as it is.
// Concurrency: see DB.
//
// Time: O(log r + p) | Space: O(p), as GetIndexed, plus the decoding.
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
//
// Errors: those of indexSyncService; those of the sync (see
// indexapp.SyncService.Sync), with a zero result.
// Concurrency: safe from any goroutine; the sidecar runs one call at a
// time on its single connection, so concurrent syncs take turns.
//
// Time: O(c + t·log k) | Space: O(c + k + n), as indexapp.SyncService.Sync
// defines them: c commits listed, t transactions applied, k transactions
// decoded at once and n collections met.
func (c *Client) SyncIndex(ctx context.Context) (IndexSyncResult, error) {
	service, opts, err := c.indexSyncService()
	if err != nil {
		return IndexSyncResult{}, err
	}
	result, err := service.Sync(ctx, opts)
	if err != nil {
		return IndexSyncResult{}, err
	}
	return toIndexSyncResult(result), nil
}

// indexSyncService returns the sync of the client's sidecar from its
// repository, and the options its index settings give: SyncIndex runs them
// once, the watch every round.
//
// Guarantees: the sync is the one the CLI runs (core.Repo.IndexSyncService):
// it materializes the secondary indexes the collections declare and
// re-checks the duplicate keys of the unique ones.
// Errors, in this order: ErrIndexNotOpen; "invalid index mode: <mode>" for a
// mode New let through (it does not check it).
// Concurrency: takes mu.
// Why AllowReset follows the history mode (indexapp.ResetAllowed): in amend
// mode every commit is a root, so the commit the sidecar recorded leaves
// the history of main, and the sync must rebuild the sidecar instead of
// failing.
// Why the options are not validated: New already made BatchCommits at
// least one, the only rule indexapp.SyncOptions.Validate has.
//
// Time: O(1) | Space: O(1).
func (c *Client) indexSyncService() (*indexapp.SyncService, indexapp.SyncOptions, error) {
	c.mu.Lock()
	store := c.indexStore
	c.mu.Unlock()
	if store == nil {
		return nil, indexapp.SyncOptions{}, ErrIndexNotOpen
	}
	mode, err := setting(indexModes, "index mode", c.cfg.Index.Mode)
	if err != nil {
		return nil, indexapp.SyncOptions{}, err
	}
	return c.repo.IndexSyncService(store, nil), indexapp.SyncOptions{
		Fetch:        c.cfg.Index.Fetch,
		AllowReset:   indexapp.ResetAllowed(c.historyMode),
		BatchCommits: c.cfg.Index.BatchCommits,
		Mode:         mode,
	}, nil
}

// toIndexSyncResult returns result in the form of the SDK, which does not
// report the number of SQLite transactions.
func toIndexSyncResult(result indexapp.SyncResult) IndexSyncResult {
	return IndexSyncResult{
		Reset:            result.Reset,
		Fetched:          result.Fetched,
		Commits:          result.Commits,
		TxsApplied:       result.TxsApplied,
		DocsUpserted:     result.DocsUpserted,
		DocsDeleted:      result.DocsDeleted,
		Collections:      result.Collections,
		LastCommit:       result.LastCommit,
		UniqueViolations: result.UniqueViolations,
	}
}

// watchMaxBackoff caps the retry delay after consecutive sync failures
// (unless Index.Interval is longer, which is then used as is).
const watchMaxBackoff = time.Minute

// watchState is one running index watch: how to stop its loop, how to know
// it ended, and the two channels it reports on.
//
// Invariants: made by newWatchState; the loop is the only sender on results
// and errs and closes done, errs and results, in this order, when it ends.
// Concurrency: the channels and cancel are safe from any goroutine; the
// Client guards the pointer to the state with watchMu.
type watchState struct {
	// cancel cancels the context of the loop.
	cancel context.CancelFunc
	// done is closed after the loop has returned and closed both channels.
	done chan struct{}
	// results and errs hold at most one pending value each; the loop never
	// blocks on them (see offer).
	results chan IndexSyncResult
	errs    chan error
}

// newWatchState returns the state of a watch whose loop cancel stops.
//
// Time: O(1) | Space: O(1).
func newWatchState(cancel context.CancelFunc) *watchState {
	return &watchState{
		cancel:  cancel,
		done:    make(chan struct{}),
		results: make(chan IndexSyncResult, 1),
		errs:    make(chan error, 1),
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
//
// Time: O(log(maxBackoff/interval)) | Space: O(1): the doubling stops at the
// cap.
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
//
// Errors, in this order: "index watch interval must be > 0" and "index
// watch jitter must be >= 0" (the rules of indexapp.WatchLoop.Validate, in
// the words this package always gave them); ErrWatchRunning while a watch
// runs; those of indexSyncService.
// Concurrency: safe from any goroutine: watchMu is held for the whole start,
// so two calls never both start a loop. The loop runs on a goroutine of its
// own (runWatchLoop), which the client owns through its watch: StopIndexWatch
// and Close cancel it and wait for its end. It also ends by itself when ctx
// ends; the next start then drops it.
//
// Time: O(1) | Space: O(1).
func (c *Client) StartIndexWatch(ctx context.Context) error {
	schedule := indexapp.WatchLoop{Interval: c.cfg.Index.Interval, Jitter: c.cfg.Index.Jitter}
	switch err := schedule.Validate(); {
	case errors.Is(err, indexapp.ErrInvalidInterval):
		return errors.New("index watch interval must be > 0")
	case errors.Is(err, indexapp.ErrInvalidJitter):
		return errors.New("index watch jitter must be >= 0")
	}

	c.watchMu.Lock()
	defer c.watchMu.Unlock()
	if c.watch != nil {
		select {
		case <-c.watch.done: // the loop ended with the context it was given
		default:
			return ErrWatchRunning
		}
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
	syncOnce := func(ctx context.Context) (indexapp.SyncResult, error) {
		return service.Sync(ctx, opts)
	}
	go runWatchLoop(watchCtx, cfg, syncOnce, w)

	c.watch = w
	return nil
}

// runWatchLoop syncs until ctx is canceled. It only ever blocks inside
// syncOnce and while waiting for the next round, both of which honor ctx, so
// canceling ctx always ends it promptly.
//
// Guarantees: a sync that fails because ctx ended is not reported. When it
// returns, done is closed before the channels: a caller that sees
// WatchResults or WatchErrors closed also sees the loop as finished, so
// StartIndexWatch right after does not report ErrWatchRunning.
// Concurrency: the body of the watch goroutine, which w's owner stops
// through ctx and awaits on done; the only sender on w's channels.
//
// Time: O(r) | Space: O(1) per round, besides syncOnce, where r is the
// number of rounds.
func runWatchLoop(ctx context.Context, cfg watchLoopConfig, syncOnce func(context.Context) (indexapp.SyncResult, error), w *watchState) {
	defer func() {
		close(w.done)
		close(w.errs)
		close(w.results)
	}()

	failures := 0
	for {
		result, err := syncOnce(ctx)
		if ctx.Err() != nil {
			// Errors caused by the cancellation itself are not failures.
			return
		}
		if err != nil {
			failures++
			offer(w.errs, err, func(_, newer error) error { return newer })
		} else {
			failures = 0
			if cfg.emit && (!cfg.onlyChanges || result.Changed()) {
				offer(w.results, toIndexSyncResult(result), mergeIndexSyncResults)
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

// offer delivers v on ch without blocking. ch holds at most one value: when
// an unread one is pending, it is taken back and folded into v with merge
// (errors keep the newer, results merge so counters keep adding up), and
// the send is tried again. Only the loop sends on ch, so once it took the
// pending value back the send succeeds; a consumer that reads meanwhile
// only makes it succeed sooner.
//
// Concurrency: called by the loop, the one sender; consumers may receive at
// any time.
//
// Time: O(1) | Space: O(1): at most two passes.
func offer[T any](ch chan T, v T, merge func(older, newer T) T) {
	for {
		select {
		case ch <- v:
			return
		default:
		}
		select {
		case older := <-ch:
			v = merge(older, v)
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

// WatchResults returns the channel of index sync summaries of the current
// watch, or nil when none was started or after StopIndexWatch (receiving from
// nil blocks forever). It holds at most one unread summary: when the consumer
// falls behind, newer summaries are merged into it (counters summed, flags
// OR-ed, LastCommit newest, Collections the largest per-sync count) instead
// of blocking the watch. The channel is closed when the watch stops.
//
// Concurrency: takes watchMu.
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
//
// Concurrency: takes watchMu.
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
//
// Concurrency: safe from any goroutine, any number of times: it detaches the
// watch under watchMu and waits for the loop without the lock, so a start
// or another stop never waits behind it.
//
// Time: O(1) | Space: O(1), besides the wait for the sync in flight.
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
