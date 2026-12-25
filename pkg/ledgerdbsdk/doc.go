package ledgerdbsdk

import (
	"context"
	"encoding/json"
	"errors"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

type PutResult struct {
	CommitHash string
	TxHash     string
	TxID       string
}

type Doc struct {
	Payload json.RawMessage
	TxHash  string
	TxID    string
	Op      string
}

type DocMeta struct {
	TxHash string
	TxID   string
	Op     string
}

type LogEntry struct {
	TxID       string
	TxHash     string
	ParentHash string
	Timestamp  int64
	Op         string
}

// LogPage is a cursor-paginated slice of a document's log.
type LogPage struct {
	Entries    []LogEntry
	NextCursor string
}

// LogOptions configures cursor-based pagination of the document log.
type LogOptions struct {
	Limit  int
	Cursor string
}

type RevertOptions struct {
	TxID   string
	TxHash string
}

// Get reads a document directly from the ledger (key-value path).
func (c *Client) Get(ctx context.Context, collection, docID string) (Doc, error) {
	service := docapp.NewGetService(c.store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{}, c.layout)
	result, err := service.Get(ctx, c.cfg.RepoPath, collection, docID)
	if err != nil {
		return Doc{}, mapDocErr(err)
	}
	return Doc{
		Payload: result.Payload,
		TxHash:  result.TxHash,
		TxID:    result.TxID,
		Op:      result.Op.String(),
	}, nil
}

// GetInto reads a document and unmarshals into the provided target.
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

// Put writes a full snapshot payload (JSON bytes).
func (c *Client) Put(ctx context.Context, collection, docID string, payload []byte) (PutResult, error) {
	idGen := ident.NewULIDGenerator()
	service := docapp.NewPutService(
		c.store,
		canonicaljson.Canonicalizer{},
		txv3.Encoder{},
		hash.SHA256{},
		platform.RealClock{},
		idGen,
		c.layout,
		c.historyMode,
	).WithSchemaValidator(schema.NewDocumentValidator(c.store, process.schemas))
	result, err := c.withAutoSync(ctx, func() (docapp.PutResult, error) {
		return service.Put(ctx, c.cfg.RepoPath, collection, docID, payload)
	})
	if err != nil {
		return PutResult{}, mapDocErr(err)
	}
	return PutResult{CommitHash: result.CommitHash, TxHash: result.TxHash, TxID: result.TxID}, nil
}

// PutJSON marshals a Go value and writes it as a document snapshot.
func (c *Client) PutJSON(ctx context.Context, collection, docID string, value any) (PutResult, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return PutResult{}, err
	}
	return c.Put(ctx, collection, docID, payload)
}

// Patch applies JSON Patch operations (RFC 6902).
func (c *Client) Patch(ctx context.Context, collection, docID string, ops []byte) (PutResult, error) {
	idGen := ident.NewULIDGenerator()
	service := docapp.NewPatchService(
		c.store,
		c.store,
		canonicaljson.Canonicalizer{},
		txv3.Encoder{},
		txv3.Decoder{},
		jsonpatch.Patcher{},
		hash.SHA256{},
		platform.RealClock{},
		idGen,
		c.layout,
		c.historyMode,
	).WithSchemaValidator(schema.NewDocumentValidator(c.store, process.schemas))
	result, err := c.withAutoSync(ctx, func() (docapp.PutResult, error) {
		return service.Patch(ctx, c.cfg.RepoPath, collection, docID, ops)
	})
	if err != nil {
		return PutResult{}, mapDocErr(err)
	}
	return PutResult{CommitHash: result.CommitHash, TxHash: result.TxHash, TxID: result.TxID}, nil
}

// PatchJSON marshals patch operations and applies them.
func (c *Client) PatchJSON(ctx context.Context, collection, docID string, ops any) (PutResult, error) {
	payload, err := json.Marshal(ops)
	if err != nil {
		return PutResult{}, err
	}
	return c.Patch(ctx, collection, docID, payload)
}

// Delete marks a document as deleted (tombstone).
func (c *Client) Delete(ctx context.Context, collection, docID string) (PutResult, error) {
	idGen := ident.NewULIDGenerator()
	service := docapp.NewDeleteService(
		c.store,
		c.store,
		txv3.Encoder{},
		txv3.Decoder{},
		hash.SHA256{},
		platform.RealClock{},
		idGen,
		c.layout,
		c.historyMode,
	)
	result, err := c.withAutoSync(ctx, func() (docapp.PutResult, error) {
		return service.Delete(ctx, c.cfg.RepoPath, collection, docID)
	})
	if err != nil {
		return PutResult{}, mapDocErr(err)
	}
	return PutResult{CommitHash: result.CommitHash, TxHash: result.TxHash, TxID: result.TxID}, nil
}

// Revert rewinds a document to a previous transaction.
func (c *Client) Revert(ctx context.Context, collection, docID string, opts RevertOptions) (PutResult, error) {
	idGen := ident.NewULIDGenerator()
	service := docapp.NewRevertService(
		c.store,
		c.store,
		canonicaljson.Canonicalizer{},
		txv3.Encoder{},
		txv3.Decoder{},
		jsonpatch.Patcher{},
		hash.SHA256{},
		platform.RealClock{},
		idGen,
		c.layout,
		c.historyMode,
	).WithSchemaValidator(schema.NewDocumentValidator(c.store, process.schemas))
	result, err := c.withAutoSync(ctx, func() (docapp.PutResult, error) {
		return service.Revert(ctx, c.cfg.RepoPath, collection, docID, docapp.RevertOptions{
			TxID:   opts.TxID,
			TxHash: opts.TxHash,
		})
	})
	if err != nil {
		return PutResult{}, mapDocErr(err)
	}
	return PutResult{CommitHash: result.CommitHash, TxHash: result.TxHash, TxID: result.TxID}, nil
}

// Log returns the transaction history for a document.
func (c *Client) Log(ctx context.Context, collection, docID string) ([]LogEntry, error) {
	service := docapp.NewLogService(c.store, txv3.Decoder{}, hash.SHA256{}, c.layout)
	entries, err := service.Log(ctx, c.cfg.RepoPath, collection, docID)
	if err != nil {
		return nil, mapDocErr(err)
	}
	out := make([]LogEntry, 0, len(entries))
	for _, entry := range entries {
		out = append(out, toSDKLogEntry(entry))
	}
	return out, nil
}

// LogPaginated returns a cursor-paginated slice of a document's log.
//
// The cursor is opaque (base64(JSON)). Pass an empty cursor to start at the
// head; on each page, feed the returned NextCursor back in until it is empty.
func (c *Client) LogPaginated(ctx context.Context, collection, docID string, opts LogOptions) (LogPage, error) {
	service := docapp.NewLogService(c.store, txv3.Decoder{}, hash.SHA256{}, c.layout)
	page, err := service.LogPaginated(ctx, c.cfg.RepoPath, collection, docID, docapp.LogOptions{
		Limit:  opts.Limit,
		Cursor: opts.Cursor,
	})
	if err != nil {
		return LogPage{}, mapDocErr(err)
	}
	out := LogPage{
		Entries:    make([]LogEntry, 0, len(page.Entries)),
		NextCursor: page.NextCursor,
	}
	for _, entry := range page.Entries {
		out.Entries = append(out.Entries, toSDKLogEntry(entry))
	}
	return out, nil
}

func toSDKLogEntry(entry docapp.LogEntry) LogEntry {
	return LogEntry{
		TxID:       entry.TxID,
		TxHash:     entry.TxHash,
		ParentHash: entry.ParentHash,
		Timestamp:  entry.Timestamp,
		Op:         entry.Op.String(),
	}
}

// Fetch pulls remote updates into the local repo.
func (c *Client) Fetch(ctx context.Context) error {
	return c.store.Fetch(ctx, c.cfg.RepoPath)
}

// Push sends local commits to the remote.
func (c *Client) Push(ctx context.Context) error {
	return c.store.Push(ctx, c.cfg.RepoPath)
}

// withAutoSync mirrors the CLI: a fetch before the write (it only
// fast-forwards, local commits are never discarded), then a sync that
// replays the write on top of anything pushed meanwhile and publishes it.
// On a sync conflict the write stays committed locally and is preserved
// under the ref named by *SyncConflictError.
func (c *Client) withAutoSync(ctx context.Context, fn func() (docapp.PutResult, error)) (docapp.PutResult, error) {
	if c.cfg.AutoSync {
		if err := c.store.Fetch(ctx, c.cfg.RepoPath); err != nil {
			return docapp.PutResult{}, err
		}
	}
	result, err := fn()
	if err != nil {
		return docapp.PutResult{}, err
	}
	if c.cfg.AutoSync {
		// The write was based on a fresh fetch, so a plain push usually
		// suffices; Sync falls back to fetch+replay when origin moved.
		if _, err := c.store.Sync(ctx, c.cfg.RepoPath, domain.SyncOptions{PushFirst: true}); err != nil {
			return docapp.PutResult{}, mapSyncErr(err)
		}
	}
	return result, nil
}

func mapDocErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, docapp.ErrDocNotFound) {
		return ErrNotFound
	}
	if errors.Is(err, docapp.ErrInvalidCursor) {
		return ErrInvalidCursor
	}
	return err
}
