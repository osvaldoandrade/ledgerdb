package ledgerdbsdk

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The document calls of a Client read and write the repository itself, not
// the sidecar. Each builds its use case on the client's store, in the
// format of the repository (Client.format), so a call takes no lock of the
// client; the git adapter serializes the writes. A client made before its
// repository reads that format at its first call, whose errors are New's
// for the format (see Client.bind): each call below may return them.

// PutResult is what a write returns.
type PutResult struct {
	// CommitHash is the commit of the write, which main points to after it.
	CommitHash string
	// TxHash is the hex SHA-256 of the encoded transaction of the write.
	TxHash string
	// TxID is the id of that transaction, a ULID.
	TxID string
}

// Doc is the current version of a document.
type Doc struct {
	// Payload is the document as canonical JSON: members sorted, no
	// insignificant space.
	Payload json.RawMessage
	// TxHash, TxID and Op name the transaction that holds this version, Op
	// by its name: "put" after a put or a revert and "merge" after a patch,
	// whose hash is that of the materialized state, not of the patch (a
	// document rebuilt from its stream shows the stream's head instead).
	TxHash string
	TxID   string
	Op     string
}

// DocMeta is Doc without its payload, which GetInto decodes instead.
type DocMeta struct {
	TxHash string
	TxID   string
	Op     string
}

// LogEntry is one transaction of a document's history.
type LogEntry struct {
	TxID   string
	TxHash string
	// ParentHash is the TxHash of the transaction before; empty for the
	// first one and for every transaction written in amend mode.
	ParentHash string
	// Timestamp is the time of the write, in nanoseconds since the Unix
	// epoch.
	Timestamp int64
	// Op is "put", "patch" or "delete", or "merge" for a snapshot that
	// `ledgerdb maintenance snapshot` wrote and for a patch written in
	// amend mode, which stores the whole document.
	Op string
}

// LogPage is a cursor-paginated slice of a document's log.
type LogPage struct {
	// Entries are newest first.
	Entries []LogEntry
	// NextCursor resumes after the last entry; empty when the history ends
	// with this page.
	NextCursor string
}

// LogOptions configures cursor-based pagination of the document log.
type LogOptions struct {
	// Limit caps the entries of a page; 100 when not positive.
	Limit int
	// Cursor is the NextCursor of the previous page; empty for the newest
	// entries.
	Cursor string
}

// RevertOptions names the transaction Revert rewinds to: by id or by hash,
// exactly one of them.
type RevertOptions struct {
	TxID   string
	TxHash string
}

// Get reads the current version of a document from the repository (the
// key-value path), not from the sidecar.
//
// Errors: "collection is required", "invalid collection name" or "doc id is
// required" for a bad argument, before the repository is read (the argument
// errors of every document call); ErrNotFound, itself, when the document or
// its collection never existed; "document deleted" for a deleted document,
// which no sentinel matches; the git adapter's.
//
// Time: O(s) | Space: O(s) when the document's state entry answers, where s
// is its size; otherwise the document is rebuilt from its stream (see
// docapp.GetService.Get).
func (c *Client) Get(ctx context.Context, collection, docID string) (Doc, error) {
	f, err := c.format(ctx)
	if err != nil {
		return Doc{}, err
	}
	result, err := c.repo().GetService(f.layout).Get(ctx, collection, docID)
	if err != nil {
		return Doc{}, mapDocErr(err)
	}
	return Doc{Payload: result.Payload, TxHash: result.TxHash, TxID: result.TxID, Op: result.Op.String()}, nil
}

// GetInto reads a document as Get does and decodes its payload into target
// with encoding/json; an empty payload leaves target untouched.
//
// Errors: Get's, with target untouched; the decoding error as it is.
//
// Time: O(s) | Space: O(s), as Get, plus the decoding, where s is the size
// of the document.
func (c *Client) GetInto(ctx context.Context, collection, docID string, target any) (DocMeta, error) {
	doc, err := c.Get(ctx, collection, docID)
	if err != nil {
		return DocMeta{}, err
	}
	if len(doc.Payload) > 0 {
		if err := json.Unmarshal(doc.Payload, target); err != nil {
			return DocMeta{}, err
		}
	}
	return DocMeta{TxHash: doc.TxHash, TxID: doc.TxID, Op: doc.Op}, nil
}

// Put writes payload, JSON bytes, as the whole new version of a document,
// stored as canonical JSON; a deleted document is written again.
//
// Errors: Get's argument errors; "payload is required" for an empty
// payload; ErrInvalidJSON, wrapped, for one that is not JSON;
// ErrSchemaViolation, wrapped, when the collection enforces its schema and
// the document breaks it; ErrHeadChanged when other writers kept winning,
// or when the document holds a put stamped in the same nanosecond (a clock
// that did not move between two puts): nothing was written, and the call
// can be made again; those of withAutoSync. A call that fails with one of
// the errors before ErrHeadChanged writes nothing.
//
// One error comes with a result that is not zero, for every write of a
// document (Put, Patch, Delete, Revert): "write committed, durability
// unknown: ...", wrapped behind the step that failed. The write is
// committed, the result names its commit and its transaction, and the call
// must not be made again; only the flush that makes the commit survive a
// power loss failed. No sentinel of the SDK matches it: a caller tells it
// by the result.
//
// Time: O(p·log p) | Space: O(p), where p is the size of the payload (its
// canonical form sorts the members of every object), plus the commit (see
// docapp.PutService.Put) and, with AutoSync, the sync.
func (c *Client) Put(ctx context.Context, collection, docID string, payload []byte) (PutResult, error) {
	return c.withAutoSync(ctx, func(f repoFormat) (chain.PutResult, error) {
		return c.repo().PutService(f.layout, f.historyMode).Put(ctx, collection, docID, payload)
	})
}

// PutJSON encodes value with encoding/json and writes it as Put does.
//
// Errors: the encoding error as it is; Put's.
//
// Time: O(p·log p) | Space: O(p), as Put, where p is the size of the
// encoded value.
func (c *Client) PutJSON(ctx context.Context, collection, docID string, value any) (PutResult, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return PutResult{}, err
	}
	return c.Put(ctx, collection, docID, payload)
}

// Patch applies ops, a JSON Patch (RFC 6902), to the current version of a
// document and writes the result.
//
// Errors: Get's argument errors; "payload is required" for empty ops; then
// ErrNotFound for a document that never existed and "document deleted" for
// a deleted one, before ops are parsed; ErrInvalidJSON or ErrInvalidPatch,
// wrapped, for ops that are not JSON, not a patch, or do not apply; Put's
// other errors.
//
// Time: O((s + p)·log(s + p)) | Space: O(s + p), where s is the size of the
// document and p that of ops (the canonical form of the result sorts the
// members of every object), plus the rebuild of the document when its state
// entry cannot answer (see docapp.PatchService.Patch), the commit and, with
// AutoSync, the sync.
func (c *Client) Patch(ctx context.Context, collection, docID string, ops []byte) (PutResult, error) {
	return c.withAutoSync(ctx, func(f repoFormat) (chain.PutResult, error) {
		return c.repo().PatchService(f.layout, f.historyMode).Patch(ctx, collection, docID, ops)
	})
}

// PatchJSON encodes ops with encoding/json and applies them as Patch does.
//
// Errors: the encoding error as it is; Patch's.
//
// Time: O((s + p)·log(s + p)) | Space: O(s + p), as Patch, where s is the
// size of the document and p that of the encoded ops.
func (c *Client) PatchJSON(ctx context.Context, collection, docID string, ops any) (PutResult, error) {
	payload, err := json.Marshal(ops)
	if err != nil {
		return PutResult{}, err
	}
	return c.Patch(ctx, collection, docID, payload)
}

// Delete writes a tombstone: the document reads as deleted, and its history
// stays.
//
// Errors: Get's argument errors; ErrNotFound for a document that never
// existed; "document deleted" for one already deleted; Put's other errors.
//
// Time: O(h) | Space: O(h), where h is the size of the head transaction of
// the document, read to tell whether it is deleted already, plus the commit
// and, with AutoSync, the sync.
func (c *Client) Delete(ctx context.Context, collection, docID string) (PutResult, error) {
	return c.withAutoSync(ctx, func(f repoFormat) (chain.PutResult, error) {
		return c.repo().DeleteService(f.layout, f.historyMode).Delete(ctx, collection, docID)
	})
}

// Revert writes a new transaction that puts the document back as it was at
// the transaction opts names, or deletes it when that transaction is a
// delete; a deleted document can be reverted.
//
// Errors: Get's argument errors; "tx id or tx hash is required" and "tx id
// and tx hash cannot be used together", checked before the document is
// read; ErrNotFound for a document that never existed; "transaction not
// found" for a transaction that is not in its history; Put's other errors.
//
// Time: O(b + k·d) | Space: O(b + d), where b is the size of the history
// read to find the transaction, k the number of transactions replayed to
// rebuild the document as it was and d its size, plus the write, a Put of
// that document or a Delete, and, with AutoSync, the sync.
func (c *Client) Revert(ctx context.Context, collection, docID string, opts RevertOptions) (PutResult, error) {
	return c.withAutoSync(ctx, func(f repoFormat) (chain.PutResult, error) {
		return c.repo().RevertService(f.layout, f.historyMode).Revert(ctx, collection, docID, docapp.RevertOptions(opts))
	})
}

// Log returns the whole history of a document, newest first; a deleted
// document keeps its history.
//
// Errors: Get's argument errors; ErrNotFound when the document never
// existed; the git adapter's.
//
// Time: O(b) | Space: O(b), where b is the size of the transactions read.
func (c *Client) Log(ctx context.Context, collection, docID string) ([]LogEntry, error) {
	f, err := c.format(ctx)
	if err != nil {
		return nil, err
	}
	entries, err := c.repo().LogService(f.layout).Log(ctx, collection, docID)
	if err != nil {
		return nil, mapDocErr(err)
	}
	return toLogEntries(entries), nil
}

// LogPaginated returns a cursor-paginated slice of a document's log.
//
// The cursor is opaque (base64(JSON)). Pass an empty cursor to start at the
// head; on each page, feed the returned NextCursor back in until it is empty.
//
// Errors: Log's; ErrInvalidCursor, itself, for a cursor that does not
// decode or names a transaction off the history.
//
// Time: O(b) | Space: O(b), where b is the size of the transactions the page
// reads (see docapp.LogService.LogPaginated).
func (c *Client) LogPaginated(ctx context.Context, collection, docID string, opts LogOptions) (LogPage, error) {
	f, err := c.format(ctx)
	if err != nil {
		return LogPage{}, err
	}
	page, err := c.repo().LogService(f.layout).LogPaginated(ctx, collection, docID, docapp.LogOptions(opts))
	if err != nil {
		return LogPage{}, mapDocErr(err)
	}
	return LogPage{Entries: toLogEntries(page.Entries), NextCursor: page.NextCursor}, nil
}

// toLogEntries returns entries in the form of the SDK, each operation by
// name, for Log and LogPaginated.
//
// Time: O(n) | Space: O(n), where n is len(entries).
func toLogEntries(entries []docapp.LogEntry) []LogEntry {
	out := make([]LogEntry, len(entries))
	for i, e := range entries {
		out[i] = LogEntry{TxID: e.TxID, TxHash: e.TxHash, ParentHash: e.ParentHash, Timestamp: e.Timestamp, Op: e.Op.String()}
	}
	return out
}

// Fetch fetches origin's main and fast-forwards local main to it when that
// discards nothing; local commits that origin lacks stay for Sync to
// integrate. A repository without origin is left as it is.
//
// Errors: the git adapter's (see gitrepo.Store.Fetch).
//
// Time: O(t + d) | Space: O(t + d), where t is the size of what the fetch
// transfers and d the commits the fast-forward check walks.
func (c *Client) Fetch(ctx context.Context) error {
	if _, err := c.format(ctx); err != nil {
		return err
	}
	return c.store.Fetch(ctx)
}

// Push pushes local main to origin as a fast-forward; a repository without
// origin is left as it is.
//
// Errors: "remote ahead; sync required" when origin's main moved: run Sync
// to integrate it first. The error matches ErrSyncConflict, as the conflict
// of a Sync does, and keeps its text (pushConflict). The git
// adapter's others (see gitrepo.Store.PushMain).
//
// Time: O(t) | Space: O(t), where t is the size of the objects origin lacks.
func (c *Client) Push(ctx context.Context) error {
	f, err := c.format(ctx)
	if err != nil {
		return err
	}
	err = c.repo().RemoteService(f.historyMode).Push(ctx)
	if errors.Is(err, domain.ErrSyncConflict) {
		return pushConflict{err}
	}
	return err
}

// pushConflict is the error of a push origin refused because it is ahead:
// the error of the use case, which keeps its text ("remote ahead; sync
// required", which a caller may match) and what it matched, and matches the
// ErrSyncConflict of the SDK too, as the conflict of a Sync does.
//
// Invariants: err is not nil and matches domain.ErrSyncConflict.
// Concurrency: an immutable value; safe to share.
type pushConflict struct{ err error }

// Error returns the text of the refusal, unchanged.
func (e pushConflict) Error() string { return e.err.Error() }

// Unwrap exposes the sentinel of the SDK and the refusal itself to
// errors.Is and errors.As.
func (e pushConflict) Unwrap() []error { return []error{ErrSyncConflict, e.err} }

// withAutoSync runs write, one write of the client, which it gives the
// format of the repository, as the CLI runs every write: with AutoSync, by
// the one rule of the writes that publish themselves
// (remoteapp.Service.WriteThenSync): a fetch before it, which only
// fast-forwards, so no local commit is discarded, and a sync after it,
// which pushes the write and replays it on top of anything origin received
// meanwhile.
//
// Guarantees: a write whose sync fails stays committed locally, and its
// result is returned with the error of the sync, so the caller knows what
// was committed and must not write it again; on a sync conflict it is kept
// under the ref the *SyncConflictError names. A write that failed, or did
// not run because the fetch failed, returns the zero result; but a write
// that is committed while its last flush failed returns its result with
// that error, with AutoSync and without, and is not synced.
// Errors: those of format, before anything runs; the fetch's, before write
// runs; write's; the sync's, mapped by mapSyncErr; each one mapped by
// mapDocErr, as every document call's.
// Concurrency: as safe as write.
//
// Time: O(w) | Space: O(w), where w is the cost of write, plus, with
// AutoSync, a fetch and a sync (see remoteapp.Service.WriteThenSync).
func (c *Client) withAutoSync(ctx context.Context, write func(repoFormat) (chain.PutResult, error)) (PutResult, error) {
	f, err := c.format(ctx)
	if err != nil {
		return PutResult{}, err
	}
	if !c.cfg.AutoSync {
		// The result is zero beside every error but that of a write that is
		// committed (docapp's writer.commit): it goes out as it came.
		result, err := write(f)
		return PutResult(result), mapDocErr(err)
	}
	result, err := c.repo().RemoteService(f.historyMode).WriteThenSync(ctx, func() (chain.PutResult, error) { return write(f) }, nil)
	if err == nil {
		return PutResult(result), nil
	}
	// Only the error of the sync is a sync error to map: it is the one that
	// comes with the result of a committed write.
	var unpublished *remoteapp.UnpublishedError
	if errors.As(err, &unpublished) {
		err = mapSyncErr(err)
	}
	return PutResult(result), mapDocErr(err)
}

// mapDocErr replaces the two errors of the document use cases the SDK has
// sentinels for: ErrNotFound and ErrInvalidCursor, themselves, not wrapped.
// Any other error, "document deleted" among them, passes as it is, and nil
// stays nil.
//
// Concurrency: pure; safe from any goroutine.
// Why two tests rather than a table: a loop over a table is cheap enough
// for the compiler to inline into every caller, Get included, whose frame
// it grows; this form stays a call, made only on an error.
//
// Time: O(k) | Space: O(1), where k is the depth of the chain of wrapped
// errors.
func mapDocErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, domain.ErrDocNotFound) {
		return ErrNotFound
	}
	if errors.Is(err, docapp.ErrInvalidCursor) {
		return ErrInvalidCursor
	}
	return err
}
