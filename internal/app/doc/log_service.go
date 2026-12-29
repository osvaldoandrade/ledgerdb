package doc

import (
	"context"
	"math"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// DefaultLogPageLimit is the page size used when callers do not set Limit.
const DefaultLogPageLimit = 100

// LogService lists the history of a document: the transactions of its head
// chain, newest first, down to the first one; whole (Log) or a page at a
// time (LogPaginated).
//
// Concurrency: see the package comment.
type LogService struct {
	repoPath string // the repository store is bound to; only checked (see locate)
	store    ReadStore
	decoder  Decoder
	hasher   Hasher
	layout   domain.StreamLayout // flat or sharded
}

// LogOptions configures cursor-based pagination for LogService.LogPaginated.
type LogOptions struct {
	// Limit caps the number of entries returned in this page. Values <= 0 use
	// DefaultLogPageLimit.
	Limit int
	// Cursor is an opaque token returned by a previous page. Empty means start
	// at the head (newest entry).
	Cursor string
}

// LogPage is the result of a paginated log call.
type LogPage struct {
	// Entries are newest first, and never nil in a page that was served.
	Entries []LogEntry
	// NextCursor resumes after the last entry; empty when the history ends
	// with this page.
	NextCursor string
}

// NewLogService builds a LogService bound to the repository at repoPath,
// over its ports; store must be bound to the same repository. A layout that
// is not valid falls back to sharded.
func NewLogService(repoPath string, store ReadStore, decoder Decoder, hasher Hasher, layout domain.StreamLayout) *LogService {
	return &LogService{repoPath: repoPath, store: store, decoder: decoder, hasher: hasher, layout: domain.NormalizeStreamLayout(layout)}
}

// Log returns the full transaction history for a document of the repository
// the service is bound to, head-first.
//
// Guarantees: one entry per transaction of the head chain, down to the root:
// snapshots and tombstones end a replay, not a history. A store that walks
// and one that does not give the same entries.
// Errors: those of locate; ErrDocNotFound for a document without a stream;
// the structural errors of package chain and the store's, as they are.
// Concurrency: see the package comment.
//
// Time: O(b) | Space: O(b), where b is the bytes read: the head chain's
// transactions when the store walks, every transaction file otherwise.
func (s *LogService) Log(ctx context.Context, collection, docID string) ([]LogEntry, error) {
	ref, err := locate(s.layout, s.repoPath, collection, docID, nil)
	if err != nil {
		return nil, err
	}
	never := func([]chain.Entry) bool { return false }
	entries, err := chain.Load(ctx, NewChainSource(s.store, ref.stream()), s.decoder, s.hasher, chain.LoadOptions{Until: never})
	if err != nil {
		return nil, mapChainErr(err)
	}
	return toLogEntries(entries), nil
}

// LogPaginated returns a slice of the transaction history bounded by opts.Limit
// and anchored at opts.Cursor. Entries are emitted head-first (newest first).
//
// The cursor is opaque (base64(JSON)). It is stable across calls: as long as
// the underlying tx chain is not rewritten (history-mode append), the same
// cursor will resume on the same boundary. With a store that can walk streams
// lazily a page costs O(limit) reads: the cursor names the tx file the
// previous page ended at and the page resumes there after checking that file
// still has the anchored content hash. Otherwise (or when the walk cannot
// link the chain) the page is cut from the full chain, as before.
//
// Guarantees: at most the limit's entries, and a next cursor only when the
// page is full and its last entry has a parent. A store that walks and one
// that does not return the same pages and cursors.
// Errors: those of locate; for a cursor that does not decode, the store's
// error reading the head, then ErrDocNotFound for a document without a
// stream, then ErrInvalidCursor wrapped with the reason; ErrInvalidCursor
// itself for a cursor whose transaction is not on the head chain; otherwise
// those of Log. A walk that fails is not retried through the full read.
// Concurrency: see the package comment.
//
// Time: O(b) | Space: O(b), where b is the bytes read: the page's
// transactions and its anchor when the store walks and the cursor names a
// file, the whole stream otherwise.
func (s *LogService) LogPaginated(ctx context.Context, collection, docID string, opts LogOptions) (LogPage, error) {
	limit := opts.Limit
	if limit <= 0 {
		limit = DefaultLogPageLimit
	}
	if limit == math.MaxInt {
		limit-- // a resumed page links limit+1 entries (the anchor first)
	}
	ref, err := locate(s.layout, s.repoPath, collection, docID, nil)
	if err != nil {
		return LogPage{}, err
	}
	streamPath := ref.stream()
	anchor, err := decodeLogCursor(opts.Cursor)
	if err != nil {
		// The historical precedence: a missing document is reported before
		// a malformed cursor.
		head, headErr := s.store.LoadStreamHead(ctx, streamPath)
		switch {
		case headErr != nil:
			return LogPage{}, headErr
		case head == "":
			return LogPage{}, ErrDocNotFound
		}
		return LogPage{}, err
	}
	if walker, ok := s.store.(StreamWalker); ok {
		if page, done, err := s.pageLazy(ctx, walker, streamPath, anchor, limit); err != nil || done {
			return page, err
		}
	}
	return s.pageFull(ctx, streamPath, anchor, limit)
}

// pageLazy cuts the page from a walk of the stream: from the head without a
// cursor, otherwise from the anchor's file, re-linking the anchor itself
// first to prove that the cursor still matches the stream's content. done
// reports that the page was served; when it is false and err is nil the
// caller must cut the page from the full chain (a cursor without a file
// name, a walk that could not link the chain).
//
// Requires: limit >= 1 and limit < math.MaxInt.
// Errors: the walker's and the chain's, through mapChainErr.
// Concurrency: see the package comment.
//
// Time: O(b) | Space: O(b), where b is the bytes of the blobs the walk
// visits: the page's transactions and its anchor, and any visited out of
// order.
func (s *LogService) pageLazy(ctx context.Context, walker StreamWalker, streamPath string, anchor logCursor, limit int) (LogPage, bool, error) {
	head, from, skip := "", "", 0
	if anchor.TxHash != "" {
		if anchor.Name == "" {
			// v1 cursors (or v2 without a file name) carry no position: only
			// the full chain can locate the anchor.
			return LogPage{}, false, nil
		}
		head, from, skip = anchor.TxHash, anchor.Name, 1
	}
	n := limit + skip
	f := chain.NewFollow(s.decoder, s.hasher, chain.FollowOptions{Head: head, Until: func(entries []chain.Entry) bool { return len(entries) >= n }})
	if err := walkChain(ctx, walker, streamPath, WalkOptions{From: from}, f); err != nil {
		return LogPage{}, false, mapChainErr(err)
	}
	if !f.Complete() {
		return LogPage{}, false, nil
	}
	return buildLogPage(f.Entries()[skip:], limit), true, nil
}

// pageFull cuts the page from the full chain: every transaction of the
// stream, linked from the head to the root, after the anchor when there is
// one.
//
// Requires: limit >= 1.
// Errors: those of loadStream and of chain.Index.Chain, as they are;
// ErrInvalidCursor itself when the anchor's hash is not on the head chain.
// Concurrency: see the package comment.
//
// Time: O(b + h) | Space: O(b + h), where b is the bytes of the stream's
// transactions and h the length of the head chain.
func (s *LogService) pageFull(ctx context.Context, streamPath string, anchor logCursor, limit int) (LogPage, error) {
	index, head, err := loadStream(ctx, s.store, s.decoder, s.hasher, streamPath)
	if err != nil {
		return LogPage{}, err
	}
	entries, err := index.Chain(head)
	if err != nil {
		return LogPage{}, err
	}
	if anchor.TxHash != "" {
		at := 0
		for at < len(entries) && entries[at].Hash != anchor.TxHash {
			at++
		}
		if at == len(entries) {
			return LogPage{}, ErrInvalidCursor
		}
		entries = entries[at+1:]
	}
	return buildLogPage(entries, limit), nil
}

// buildLogPage renders up to limit entries of a newest-first chain. A next
// cursor is emitted when the page is full and its last entry has a parent,
// i.e. history continues.
//
// Requires: limit >= 1.
//
// Time: O(l) | Space: O(l), where l is the number of entries rendered.
func buildLogPage(entries []chain.Entry, limit int) LogPage {
	if len(entries) > limit {
		entries = entries[:limit]
	}
	page := LogPage{Entries: toLogEntries(entries)}
	if len(entries) == limit && entries[limit-1].Tx.ParentHash != "" {
		page.NextCursor = encodeLogCursor(entries[limit-1])
	}
	return page
}

// toLogEntries lists entries, a newest-first chain, as log entries, in the
// same order. The result is never nil.
//
// Time: O(l) | Space: O(l), where l is len(entries).
func toLogEntries(entries []chain.Entry) []LogEntry {
	out := make([]LogEntry, len(entries))
	for i := range entries {
		e := &entries[i]
		out[i] = LogEntry{TxID: e.Tx.TxID, TxHash: e.Hash, ParentHash: e.Tx.ParentHash, Timestamp: e.Tx.Timestamp, Op: e.Tx.Op}
	}
	return out
}
