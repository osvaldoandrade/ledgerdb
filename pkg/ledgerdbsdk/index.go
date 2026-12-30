package ledgerdbsdk

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
)

// IndexSyncResult reports what one index sync did, or what the syncs a
// watch merged did (see WatchResults).
type IndexSyncResult struct {
	// Reset reports that the sidecar was emptied and rebuilt because the
	// commit it recorded left the history of main: in amend mode with every
	// write, in append mode when a history sync finds that Sync, or a write
	// that syncs, replayed the local commits it had indexed on top of
	// origin's.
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
// Guarantees: a ctx that has ended opens and creates nothing; one that ends
// while the schema is checked or migrated stops the opening there, with
// nothing left open. Of the calls that open the sidecar at the same time,
// one handle becomes the client's and every other is closed before its call
// returns: the client never holds, or leaves open, more than one.
// The sidecar stamps what it records with the wall clock of the process,
// the one the writes of every client take their timestamps from.
// Errors: "ping sqlite: <cause>" for a ctx that has ended, and when the
// sidecar does not answer, with the handle closed; those of opening the
// sidecar (see sqliteindex.OpenWithOptions), among them the error of a ctx
// that ended meanwhile, wrapped. A call whose handle lost returns nil: the
// sidecar is open.
// Concurrency: safe from any goroutine. Takes mu to look and to set, not
// while it opens the sidecar.
// Why the opening runs outside mu: it may migrate the schema or wait out
// the lock of another process, and DB, Query, GetIndexed and Close, which
// take mu, must answer meanwhile instead of waiting behind it. The price is
// a second look under mu, and a handle opened for nothing when two calls
// race.
// Why an ended ctx reads as a failed ping: callers match the text of that
// failure.
//
// Time: see sqliteindex.OpenWithOptions, plus one ping of the sidecar.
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
	store, err := sqliteindex.OpenWithOptions(ctx, c.cfg.Index.DBPath, sqliteindex.OpenOptions{Fast: c.cfg.Index.Fast, Clock: process().Codecs.Clock})
	if err != nil {
		return err
	}
	if err := store.DB().PingContext(ctx); err != nil {
		_ = store.Close()
		return fmt.Errorf("ping sqlite: %w", err)
	}

	c.mu.Lock()
	lost := c.indexStore != nil
	if !lost {
		c.indexStore, c.db = store, store.DB()
	}
	c.mu.Unlock()
	if lost {
		// Another call opened the sidecar meanwhile, and its handle is the
		// client's. This one holds nothing uncommitted, so closing it has
		// nothing to report.
		_ = store.Close()
	}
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

// maxQueryPageLimit is the largest limit QueryPaginated accepts.
//
// Why a maximum: SQLite is asked for one row more than the limit, a sum the
// largest int overflows.
// Why this one: it is far above any page that fits in memory, so the bound
// costs no caller a page it could read, and one more than it still fits an
// int64 where an int has 32 bits.
const maxQueryPageLimit = math.MaxInt32

// QueryPaginated runs a SQL query with cursor-based pagination.
//
// Constraints:
//   - query MUST include an ORDER BY clause so that pages are stable across
//     calls; otherwise SQLite is free to return rows in any order. The check is
//     a best-effort textual scan (see hasOrderBy).
//   - query MUST NOT include its own LIMIT/OFFSET; QueryPaginated appends
//     them on a line of their own, after dropping a final ';', so query may
//     end in a "--" comment. A ';' with a comment after it stays, and SQLite
//     then refuses the clause that follows it.
//   - limit is at most 2,147,483,647 (math.MaxInt32); zero or less means
//     DefaultQueryPageLimit.
//
// The cursor is opaque (base64-encoded JSON). Pass "" to read the first page;
// when the returned cursor is empty there are no more rows.
//
// Rows are materialized into memory because pagination already implies bounded
// page size. Use Query() for streaming reads when you do not need pagination.
//
// Guarantees: args reach SQLite as they are, and only they are bound, so a
// query binds what it binds through Query. The memory a call takes follows
// the rows it returns, not limit.
// Errors, in this order: ErrIndexNotOpen; ErrMissingOrderBy, itself;
// ErrInvalidCursor, wrapped with the reason, for a cursor that does not
// decode and then for a limit above the maximum; those of database/sql, as
// they are.
// Concurrency: see DB.
// Why the limit and the offset are written into the statement, not bound:
// the driver ignores the arguments a statement has no parameter for and
// names the first parameter it has no argument for, and a query may give
// its parameters numbers or names; two more arguments would shift what a
// call with one argument too many or too few binds and reports today. Both
// are integers the SDK made, so there is nothing to escape.
//
// Time: O(q + o + r·k) | Space: O(q + r·k), plus the cost of the query,
// where q is the length of query, o the offset SQLite skips, r the number
// of rows returned, at most limit, and k the number of columns.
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
	if limit > maxQueryPageLimit {
		return nil, "", fmt.Errorf("%w: limit %d exceeds %d", ErrInvalidCursor, limit, maxQueryPageLimit)
	}

	// One row more than the page tells whether another page follows,
	// without a separate count. The line break ends a "--" comment the
	// query may end in, which would otherwise swallow the clause and return
	// the first page for every cursor.
	paged := fmt.Sprintf("%s\nLIMIT %d OFFSET %d", strings.TrimRight(strings.TrimSpace(query), ";"), int64(limit)+1, offset)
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
	// Room for a small page only: limit is the caller's number, and the
	// query may have far fewer rows than a large one promises.
	out := make([]QueryRow, 0, min(limit, 256))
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

// orderBy matches the two keywords of an ORDER BY clause: whole words, in
// any letter case, with any white space between them, a line break
// included. Read-only.
var orderBy = regexp.MustCompile(`(?i)\border\s+by\b`)

// hasOrderBy is a best-effort textual check that the query contains an ORDER BY
// clause. It does not attempt to parse SQL: the keywords count wherever they
// stand, in a string or a comment too, but not as part of a longer word
// ("reorder by").
//
// Concurrency: a compiled regexp is safe from any goroutine.
//
// Time: O(q) | Space: O(1), where q is the length of query.
func hasOrderBy(query string) bool {
	return orderBy.MatchString(query)
}

// encodeQueryCursor returns the cursor of the page that starts at offset:
// the JSON of queryCursor in unpadded base64url.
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
		return queryCursor{}, fmt.Errorf("%w: %v", ErrInvalidCursor, err) //nolint:errorlint // the cause stays text: ErrInvalidCursor is the one error a caller matches
	}
	var c queryCursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return queryCursor{}, fmt.Errorf("%w: %v", ErrInvalidCursor, err) //nolint:errorlint // the cause stays text: ErrInvalidCursor is the one error a caller matches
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
// Time: O(log c + log r + p) | Space: O(p), as GetIndexed, plus the
// decoding, where c is the number of collections, r the number of rows of
// the collection and p the size of the payload.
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
// Guarantees: a history sync (IndexModeHistory) whose indexed commit left
// the history of main because Sync, or a write that syncs, replayed it on
// top of origin's rebuilds the sidecar from main and says so
// (IndexSyncResult.Reset), instead of failing from then on.
// Errors: those of indexSyncService; those of the sync (see
// indexapp.SyncService.Sync), with a zero result. Among them, with no
// sentinel of this package to match, "last indexed commit not found in
// repo": the repository no longer holds the commit a history sidecar was
// built from (another repository's sidecar, a history rewritten and pruned
// away); the way out is a new sidecar file.
// Concurrency: safe from any goroutine; the sidecar runs one call at a
// time on its single connection, so concurrent syncs take turns.
//
// Time: see indexapp.SyncService.Sync.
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
// Why ResetReplayed is always set: the client's own Sync replays local
// commits on top of origin's, also in append mode, and a history sidecar
// that had indexed one of them would otherwise fail every sync after it:
// the SDK has no call that rebuilds a sidecar. The sync rebuilds only while
// the repository still holds the commit that left main; one that is gone
// stays an error.
// Why the options are not validated: New already made BatchCommits at
// least one, the only rule indexapp.SyncOptions.Validate has.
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
		Fetch:         c.cfg.Index.Fetch,
		AllowReset:    indexapp.ResetAllowed(c.historyMode),
		ResetReplayed: true,
		BatchCommits:  c.cfg.Index.BatchCommits,
		Mode:          mode,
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

// watchState is one index watch: how to stop its loop, how to know it
// ended, and the two channels it reports on.
//
// Invariants: made by newWatchState; run is its loop, the only sender on
// results and errs, and closes done, errs and results, in this order, when
// it ends. A watch is running, then stopping once cancel was called, then
// ended once done is closed; a context that ends takes it from running to
// ended by itself.
// Concurrency: the channels and cancel are safe from any goroutine; the
// Client guards the pointer to the state with watchMu.
type watchState struct {
	// cancel cancels the context of the loop; calling it again does
	// nothing.
	cancel context.CancelFunc
	// done is closed after the loop has returned.
	done chan struct{}
	// results and errs hold at most one pending value each; the loop never
	// blocks on them (see offer).
	results chan IndexSyncResult
	errs    chan error
}

// newWatchState returns the state of a watch whose loop cancel stops.
func newWatchState(cancel context.CancelFunc) *watchState {
	return &watchState{
		cancel:  cancel,
		done:    make(chan struct{}),
		results: make(chan IndexSyncResult, 1),
		errs:    make(chan error, 1),
	}
}

// run is the body of the goroutine of a watch: the watch loop of the use
// case (indexapp.WatchLoop.Run), on the schedule and with the sync of loop,
// reporting on the channels of w: every failure on errs and, with emit, the
// result of every sync, or with onlyChanges only of those that changed
// something, on results.
//
// Requires: loop has its Sync, and neither Once nor ExitAfterErrors, so
// that only the end of ctx ends it; its OnResult and OnError are replaced.
// Guarantees: the timing is the use case's: a sync at once, then one every
// Interval, and after failures the wait doubles per failure up to
// max(MaxBackoff, Interval), each wait lengthened by a random part below
// Jitter. It only ever blocks inside the sync and while waiting for the
// next round, both of which honor ctx, so canceling ctx always ends it
// promptly. A sync that fails because ctx ended is not reported. When it
// returns, done is closed before the channels: a caller that sees
// WatchResults or WatchErrors closed also sees the loop as finished, so
// StartIndexWatch right after does not report ErrWatchRunning.
// Concurrency: runs on a goroutine of its own, which the owner of w stops
// through ctx and awaits on done; the only sender on the channels of w.
// Why loop comes by value: the callbacks are set on a copy no one else
// holds, and a WatchLoop must not change while it runs.
//
// Time: O(r) | Space: O(1) per round, besides the sync, where r is the
// number of rounds.
func (w *watchState) run(ctx context.Context, loop indexapp.WatchLoop, emit, onlyChanges bool) {
	defer func() {
		close(w.done)
		close(w.errs)
		close(w.results)
	}()
	loop.OnResult = func(result indexapp.SyncResult) error {
		if emit && (!onlyChanges || result.Changed()) {
			offer(w.results, toIndexSyncResult(result), mergeIndexSyncResults)
		}
		return nil
	}
	loop.OnError = func(failure indexapp.WatchFailure) {
		offer(w.errs, failure.Err, func(_, newer error) error { return newer })
	}
	_ = loop.Run(ctx) // nil: with Sync set and no stop condition, Run ends with ctx only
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
// the words of this package); ErrWatchRunning while a watch
// runs, one that StopIndexWatch or Close is still waiting for included;
// those of indexSyncService.
// Concurrency: safe from any goroutine: watchMu is held for the whole start,
// so two calls never both start a loop, and a watch stays the client's
// until its loop has ended, so no loop starts next to one that is stopping.
// The loop runs on a goroutine of its own (watchState.run), which the
// client owns through its watch: StopIndexWatch and Close cancel it and
// wait for its end. It also ends by itself when ctx ends; the next start
// then drops it.
//
// Time: O(1) | Space: O(1) to start the watch; see watchState.run for its
// loop.
func (c *Client) StartIndexWatch(ctx context.Context) error {
	loop := indexapp.WatchLoop{Interval: c.cfg.Index.Interval, Jitter: c.cfg.Index.Jitter, MaxBackoff: watchMaxBackoff}
	switch err := loop.Validate(); {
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
	loop.Sync = func(ctx context.Context) (indexapp.SyncResult, error) {
		return service.Sync(ctx, opts)
	}
	watchCtx, cancel := context.WithCancel(ctx)
	c.watch = newWatchState(cancel)
	go c.watch.run(watchCtx, loop, c.cfg.Index.EmitResults, c.cfg.Index.OnlyChanges)
	return nil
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
// watch, or nil when none was started or once StopIndexWatch or Close has
// stopped it (receiving from nil blocks forever). It holds at most one
// unread summary: when the consumer falls behind, newer summaries are merged
// into it (counters summed, flags OR-ed, LastCommit newest, Collections the
// largest per-sync count) instead of blocking the watch. The channel is
// closed when the watch stops.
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
// nil when none was started or once StopIndexWatch or Close has stopped it.
// Failures do not stop the watch, which keeps retrying with backoff. It
// holds at most one unread failure, the most recent one. The channel is
// closed when the watch stops.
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
// Guarantees: when it returns, the loop of the watch it found has ended,
// also when another StopIndexWatch or Close was already stopping that
// watch.
// Concurrency: safe from any goroutine, any number of times: it reads the
// watch under watchMu and waits for the loop without the lock (endWatch),
// so WatchResults, WatchErrors and a start answer meanwhile.
//
// Time: O(1) | Space: O(1), besides the wait for the sync in flight.
func (c *Client) StopIndexWatch() error {
	c.watchMu.Lock()
	w := c.watch
	c.watchMu.Unlock()
	c.endWatch(w)
	return nil
}

// endWatch stops w, the watch a stopper read from the client, or does
// nothing for nil: it cancels the loop, waits for its end, and then takes w
// off the client, unless a newer watch already took its place.
//
// Guarantees: when it returns, the loop of w has ended. Every stopper of
// one watch waits for the same end, because the watch stays the client's
// until then: the one that comes while another waits finds it too.
// Concurrency: safe from any goroutine; takes watchMu only after the wait,
// never during it.
// Why the watch stays until its loop has ended: taken off first, a second
// stopper would find none and return while the loop still ran, and a start
// would run a second loop next to it.
//
// Time: O(1) | Space: O(1), besides the wait for the sync in flight.
func (c *Client) endWatch(w *watchState) {
	if w == nil {
		return
	}
	w.cancel()
	<-w.done
	c.watchMu.Lock()
	if c.watch == w {
		c.watch = nil
	}
	c.watchMu.Unlock()
}
