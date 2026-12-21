package doc

import (
	"context"
	"math"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// DefaultLogPageLimit is the page size used when callers do not set Limit.
const DefaultLogPageLimit = 100

type LogService struct {
	store   ReadStore
	decoder Decoder
	hasher  Hasher
	layout  domain.StreamLayout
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
	Entries    []LogEntry
	NextCursor string
}

func NewLogService(store ReadStore, decoder Decoder, hasher Hasher, layout domain.StreamLayout) *LogService {
	layout = domain.NormalizeStreamLayout(layout)
	return &LogService{
		store:   store,
		decoder: decoder,
		hasher:  hasher,
		layout:  layout,
	}
}

// Log returns the full transaction history for a document, head-first.
func (s *LogService) Log(ctx context.Context, repoPath, collection, docID string) ([]LogEntry, error) {
	absRepoPath, streamPath, err := s.resolve(repoPath, collection, docID)
	if err != nil {
		return nil, err
	}
	never := func([]chain.Entry) bool { return false }
	entries, err := chain.Load(ctx, NewChainSource(s.store, absRepoPath, streamPath), s.decoder, s.hasher, chain.LoadOptions{Until: never})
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
func (s *LogService) LogPaginated(ctx context.Context, repoPath, collection, docID string, opts LogOptions) (LogPage, error) {
	limit := opts.Limit
	if limit <= 0 {
		limit = DefaultLogPageLimit
	}
	if limit == math.MaxInt {
		limit-- // a resumed page links limit+1 entries (the anchor first)
	}

	absRepoPath, streamPath, err := s.resolve(repoPath, collection, docID)
	if err != nil {
		return LogPage{}, err
	}

	var anchor *logCursor
	if opts.Cursor != "" {
		decoded, err := decodeLogCursor(opts.Cursor)
		if err != nil {
			return LogPage{}, s.cursorError(ctx, absRepoPath, streamPath, err)
		}
		anchor = &decoded
	}

	if walker, ok := s.store.(StreamWalker); ok {
		page, done, err := s.pageLazy(ctx, walker, absRepoPath, streamPath, anchor, limit)
		if err != nil || done {
			return page, err
		}
	}
	return s.pageFull(ctx, absRepoPath, streamPath, anchor, limit)
}

// cursorError keeps the historical precedence: a missing document is reported
// before a malformed cursor.
func (s *LogService) cursorError(ctx context.Context, repoPath, streamPath string, cursorErr error) error {
	headHash, err := s.store.LoadStreamHead(ctx, repoPath, streamPath)
	if err != nil {
		return err
	}
	if headHash == "" {
		return ErrDocNotFound
	}
	return cursorErr
}

func (s *LogService) pageLazy(ctx context.Context, walker StreamWalker, repoPath, streamPath string, anchor *logCursor, limit int) (LogPage, bool, error) {
	follow := chain.FollowOptions{Until: atLeast(limit)}
	walk := WalkOptions{}
	skip := 0
	if anchor != nil {
		if anchor.Name == "" {
			// v1 cursors (or v2 without a file name) carry no position: only
			// the full chain can locate the anchor.
			return LogPage{}, false, nil
		}
		// Re-link the anchor itself (proves the cursor still matches the
		// stream content), then the next page.
		follow = chain.FollowOptions{Head: anchor.TxHash, Until: atLeast(limit + 1)}
		walk.From = anchor.Name
		skip = 1
	}

	linker := chain.NewFollow(s.decoder, s.hasher, follow)
	err := walker.WalkStreamTxs(ctx, repoPath, streamPath, walk, func(blob TxBlob) (bool, error) {
		return linker.Visit(blob.Path, blob.Bytes)
	})
	if err != nil {
		return LogPage{}, false, mapChainErr(err)
	}
	if !linker.Complete() {
		return LogPage{}, false, nil
	}
	return buildLogPage(linker.Entries()[skip:], limit), true, nil
}

func (s *LogService) pageFull(ctx context.Context, repoPath, streamPath string, anchor *logCursor, limit int) (LogPage, error) {
	entries, err := loadFullChain(ctx, s.store, s.decoder, s.hasher, repoPath, streamPath)
	if err != nil {
		return LogPage{}, err
	}

	start := 0
	if anchor != nil {
		idx := findEntryByHash(entries, anchor.TxHash)
		if idx < 0 {
			return LogPage{}, ErrInvalidCursor
		}
		start = idx + 1
	}
	return buildLogPage(entries[start:], limit), nil
}

// buildLogPage renders up to limit entries of a newest-first chain. A next
// cursor is emitted when the last entry has a parent, i.e. history continues.
func buildLogPage(entries []chain.Entry, limit int) LogPage {
	if len(entries) > limit {
		entries = entries[:limit]
	}
	page := LogPage{Entries: toLogEntries(entries)}
	if len(entries) == limit && limit > 0 {
		if last := entries[len(entries)-1]; last.Tx.ParentHash != "" {
			page.NextCursor = encodeLogCursor(last)
		}
	}
	return page
}

func (s *LogService) resolve(repoPath, collection, docID string) (string, string, error) {
	collection = strings.TrimSpace(collection)
	if collection == "" {
		return "", "", ErrCollectionRequired
	}
	if !domain.IsValidCollectionName(collection) {
		return "", "", ErrInvalidCollection
	}

	docID = strings.TrimSpace(docID)
	if docID == "" {
		return "", "", ErrDocIDRequired
	}

	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return "", "", err
	}
	return absRepoPath, domain.StreamPath(s.layout, collection, docID), nil
}

func atLeast(n int) func([]chain.Entry) bool {
	return func(entries []chain.Entry) bool { return len(entries) >= n }
}

func toLogEntries(entries []chain.Entry) []LogEntry {
	out := make([]LogEntry, 0, len(entries))
	for _, entry := range entries {
		out = append(out, LogEntry{
			TxID:       entry.Tx.TxID,
			TxHash:     entry.Hash,
			ParentHash: entry.Tx.ParentHash,
			Timestamp:  entry.Tx.Timestamp,
			Op:         entry.Tx.Op,
		})
	}
	return out
}

func findEntryByHash(entries []chain.Entry, txHash string) int {
	for i := range entries {
		if entries[i].Hash == txHash {
			return i
		}
	}
	return -1
}
