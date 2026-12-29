package integrity

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// testStreamPath is the one stream the tests of this file verify: the
// stream of document "doc" of "users", which every transaction of this file
// names, in the flat layout (domain.StreamPath gives it, and
// TestHoldsOnlyTheStreamOfTheDocument checks the literal). A verify reports
// a stream filed under any other name as a stream_mismatch.
const testStreamPath = "documents/users/DOC_e5abfc0c05036361ef9c4c077d58c52d961c8ffdc4d4224b81b0a97299044459"

// The fakes below are plain ports, a lister and a store that can neither
// select the streams changed since a commit nor keep refs; eachStream adapts
// them into the Store of VerifyService, so a verify over them reads stream
// by stream. They record nothing and no call changes them: VerifyService's
// workers may call the codecs at once. Like the git adapter's, the stores
// stand for ports bound to the repository of the service, so no call names
// one; the services of this file are bound to "repo", which they never read.

// fakeLister is a chain.StreamLister with scripted streams; it never fails.
type fakeLister struct {
	streams []string
}

// ListDocStreams returns the scripted streams.
func (f fakeLister) ListDocStreams(ctx context.Context) ([]string, error) {
	return f.streams, nil
}

// fakeStore is a chain.StreamReader that answers the same head and tx files
// for every stream and never fails: the tests of this file pin what a verify
// reports about the chains it reads, not how it passes on a store's errors.
type fakeStore struct {
	head string
	txs  []chain.TxBlob
}

// LoadStreamHead returns the scripted head.
func (f fakeStore) LoadStreamHead(ctx context.Context, streamPath string) (string, error) {
	return f.head, nil
}

// LoadStreamTxs returns the scripted tx files.
func (f fakeStore) LoadStreamTxs(ctx context.Context, streamPath string) ([]chain.TxBlob, error) {
	return f.txs, nil
}

// headTxReader is the optional capability of a plain store that eachStream
// reads state/ entries with: LoadHeadTx returns the transaction the HEAD of
// streamPath names, or domain.ErrDocNotFound when there is none.
type headTxReader interface {
	LoadHeadTx(ctx context.Context, streamPath string) (chain.TxBlob, error)
}

// eachStream adapts a plain lister and store into the Store of
// VerifyService: it reads the listed streams one at a time, and refuses what
// such ports cannot serve, a scan since a commit and the verified refs, with
// ErrIncrementalUnsupported. It is the fallback VerifyService had for plain
// stores until every store it is given had to implement Store, moved here
// with the tests that pin what a verify does over plain ports.
//
// Concurrency: it adds no state, so it is as safe as its ports;
// VerifyService calls a store from the goroutine of Verify only.
type eachStream struct {
	lister chain.StreamLister
	store  chain.StreamReader
}

// ScanStreams calls fn with every stream the lister names, in its order:
// HEAD, then the transactions when HEAD names one, then, with
// opts.IncludeState and a store that can read it (headTxReader), the state/
// entry at the state path of the stream (statePathOf).
//
// Guarantees: a failed read is recorded in the StreamData, never returned;
// a missing state entry leaves State nil. The result is zero: a plain store
// names no commit.
// Errors: ErrIncrementalUnsupported for a scan since a commit, before any
// port is called, since a plain store cannot compare two commits (the
// service refused such a verify itself while it had the fallback); the
// lister's error as it is; fn's error as it is; ctx.Err() when ctx ends,
// noticed between two streams.
// Concurrency: the ports are called from the calling goroutine only.
//
// Time: O(S + Σb) | Space: O(S + B), where S is the number of streams, b the
// size of the transactions of one stream and B the largest b.
func (e eachStream) ScanStreams(ctx context.Context, opts ScanOptions, fn func(StreamData) error) (ScanResult, error) {
	if opts.Since != "" {
		return ScanResult{}, ErrIncrementalUnsupported
	}
	streams, err := e.lister.ListDocStreams(ctx)
	if err != nil {
		return ScanResult{}, err
	}
	stateReader, _ := e.store.(headTxReader)
	for _, streamPath := range streams {
		if err := ctx.Err(); err != nil {
			return ScanResult{}, err
		}
		data := StreamData{Path: streamPath}
		data.HeadHash, data.HeadErr = e.store.LoadStreamHead(ctx, streamPath)
		if data.HeadErr == nil && data.HeadHash != "" {
			data.Txs, data.TxsErr = e.store.LoadStreamTxs(ctx, streamPath)
		}
		if opts.IncludeState && stateReader != nil {
			blob, err := stateReader.LoadHeadTx(ctx, statePathOf(streamPath))
			switch {
			case err == nil:
				data.State = &blob
			case !errors.Is(err, domain.ErrDocNotFound):
				data.StateErr = err
			}
		}
		if err := fn(data); err != nil {
			return ScanResult{}, err
		}
	}
	return ScanResult{}, nil
}

// ReadLedgerRef fails with ErrIncrementalUnsupported: a plain store keeps no
// verified ref, so an incremental verify over it fails before it scans.
func (eachStream) ReadLedgerRef(context.Context, string) (string, error) {
	return "", ErrIncrementalUnsupported
}

// UpdateLedgerRef fails with ErrIncrementalUnsupported, as ReadLedgerRef.
func (eachStream) UpdateLedgerRef(context.Context, string, string, string) (bool, error) {
	return false, ErrIncrementalUnsupported
}

// statePathOf maps the stream documents/<rest> to its state entry
// state/<rest>, reading backslashes as slashes.
//
// Time: O(n) | Space: O(n), where n is the length of streamPath.
func statePathOf(streamPath string) string {
	rest := strings.TrimPrefix(strings.ReplaceAll(streamPath, "\\", "/"), domain.DocumentsRoot+"/")
	return domain.StateRoot + "/" + rest
}

// mapDecoder is a chain.Decoder that looks the bytes of a tx file up in a
// table.
type mapDecoder struct {
	txs map[string]domain.Transaction
}

// Decode returns the transaction the table holds for data, and an error
// for bytes it does not know.
func (d mapDecoder) Decode(data []byte) (domain.Transaction, error) {
	tx, ok := d.txs[string(data)]
	if !ok {
		return domain.Transaction{}, errors.New("missing tx")
	}
	return tx, nil
}

// mapHasher is a chain.Hasher that looks the hash of a tx file up in a
// table, so a test chooses the hashes the parent links name.
type mapHasher struct {
	hashes map[string]string
}

// SumHex returns the hash the table holds for data, "" for bytes it does
// not know.
func (h mapHasher) SumHex(data []byte) string {
	return h.hashes[string(data)]
}

// fakePatcher is a chain.Patcher that fails with err when it is set and
// otherwise turns any document into {"ok":true}.
type fakePatcher struct {
	err error
}

// Apply returns the scripted error, or {"ok":true} whatever its input.
func (f fakePatcher) Apply(ctx context.Context, docBytes, patch []byte) ([]byte, error) {
	if f.err != nil {
		return nil, f.err
	}
	return []byte(`{"ok":true}`), nil
}

// TestVerifyReportsMissingHead checks that a stream without a HEAD is
// reported as head_missing, an issue and not an error of the call.
func TestVerifyReportsMissingHead(t *testing.T) {
	service := NewVerifyService(
		"repo",
		eachStream{
			lister: fakeLister{streams: []string{testStreamPath}},
			store:  fakeStore{head: ""},
		},
		chain.Codecs{
			Decoder: mapDecoder{},
			Hasher:  mapHasher{},
		},
	)

	result, err := service.Verify(context.Background(), VerifyOptions{})
	if err != nil {
		t.Fatalf("Verify returned error: %v", err)
	}
	if len(result.Issues) != 1 {
		t.Fatalf("expected 1 issue, got %d", len(result.Issues))
	}
	if result.Issues[0].Code != chain.IssueHeadMissing {
		t.Fatalf("expected %s, got %s", chain.IssueHeadMissing, result.Issues[0].Code)
	}
}

// TestVerifyAcceptsValidChain checks that a put followed by a patch that
// names it as parent, with HEAD on the patch, is one valid stream without
// issue.
func TestVerifyAcceptsValidChain(t *testing.T) {
	tx1 := domain.Transaction{
		TxID:       "t1",
		Timestamp:  1,
		Collection: "users",
		DocID:      "doc",
		Op:         domain.TxOpPut,
		Snapshot:   []byte(`{"a":1}`),
	}
	tx2 := domain.Transaction{
		TxID:       "t2",
		Timestamp:  2,
		Collection: "users",
		DocID:      "doc",
		Op:         domain.TxOpPatch,
		Patch:      []byte(`[{"op":"replace","path":"/a","value":2}]`),
		ParentHash: "h1",
	}

	service := NewVerifyService(
		"repo",
		eachStream{
			lister: fakeLister{streams: []string{testStreamPath}},
			store: fakeStore{
				head: "h2",
				txs: []chain.TxBlob{
					{Bytes: []byte("tx1")},
					{Bytes: []byte("tx2")},
				},
			},
		},
		chain.Codecs{
			Decoder: mapDecoder{txs: map[string]domain.Transaction{
				"tx1": tx1,
				"tx2": tx2,
			}},
			Hasher: mapHasher{hashes: map[string]string{
				"tx1": "h1",
				"tx2": "h2",
			}},
		},
	)

	result, err := service.Verify(context.Background(), VerifyOptions{})
	if err != nil {
		t.Fatalf("Verify returned error: %v", err)
	}
	if result.Valid != 1 || len(result.Issues) != 0 {
		t.Fatalf("expected no issues, got %+v", result)
	}
}

// TestVerifyDetectsOrphanTxs checks that a tx file the chain from HEAD does
// not reach makes the stream invalid with an orphan_tx issue: data that no
// read can see must not go unnoticed.
func TestVerifyDetectsOrphanTxs(t *testing.T) {
	tx1 := domain.Transaction{
		TxID:       "t1",
		Timestamp:  1,
		Collection: "users",
		DocID:      "doc",
		Op:         domain.TxOpPut,
		Snapshot:   []byte(`{"a":1}`),
	}
	tx2 := domain.Transaction{
		TxID:       "t2",
		Timestamp:  2,
		Collection: "users",
		DocID:      "doc",
		Op:         domain.TxOpPatch,
		Patch:      []byte(`[{"op":"replace","path":"/a","value":2}]`),
		ParentHash: "h1",
	}
	tx3 := domain.Transaction{
		TxID:       "t3",
		Timestamp:  3,
		Collection: "users",
		DocID:      "doc",
		Op:         domain.TxOpPut,
		Snapshot:   []byte(`{"a":3}`),
	}

	service := NewVerifyService(
		"repo",
		eachStream{
			lister: fakeLister{streams: []string{testStreamPath}},
			store: fakeStore{
				head: "h2",
				txs: []chain.TxBlob{
					{Bytes: []byte("tx1")},
					{Bytes: []byte("tx2")},
					{Bytes: []byte("tx3")},
				},
			},
		},
		chain.Codecs{
			Decoder: mapDecoder{txs: map[string]domain.Transaction{
				"tx1": tx1,
				"tx2": tx2,
				"tx3": tx3,
			}},
			Hasher: mapHasher{hashes: map[string]string{
				"tx1": "h1",
				"tx2": "h2",
				"tx3": "h3",
			}},
		},
	)

	result, err := service.Verify(context.Background(), VerifyOptions{})
	if err != nil {
		t.Fatalf("Verify returned error: %v", err)
	}
	if result.Valid != 0 || len(result.Issues) != 1 {
		t.Fatalf("expected 1 issue, got %+v", result)
	}
	if result.Issues[0].Code != chain.IssueOrphanTx {
		t.Fatalf("expected %s, got %s", chain.IssueOrphanTx, result.Issues[0].Code)
	}
}

// TestVerifyDeepReportsPatchFailure checks that a deep verify reports a
// patch the patcher cannot apply as rehydrate_failed.
func TestVerifyDeepReportsPatchFailure(t *testing.T) {
	tx1 := domain.Transaction{
		TxID:       "t1",
		Timestamp:  1,
		Collection: "users",
		DocID:      "doc",
		Op:         domain.TxOpPut,
		Snapshot:   []byte(`{"a":1}`),
	}
	tx2 := domain.Transaction{
		TxID:       "t2",
		Timestamp:  2,
		Collection: "users",
		DocID:      "doc",
		Op:         domain.TxOpPatch,
		Patch:      []byte(`[{"op":"replace","path":"/a","value":2}]`),
		ParentHash: "h1",
	}

	patchErr := errors.New("patch failed")
	service := NewVerifyService(
		"repo",
		eachStream{
			lister: fakeLister{streams: []string{testStreamPath}},
			store: fakeStore{
				head: "h2",
				txs: []chain.TxBlob{
					{Bytes: []byte("tx1")},
					{Bytes: []byte("tx2")},
				},
			},
		},
		chain.Codecs{
			Decoder: mapDecoder{txs: map[string]domain.Transaction{
				"tx1": tx1,
				"tx2": tx2,
			}},
			Hasher: mapHasher{hashes: map[string]string{
				"tx1": "h1",
				"tx2": "h2",
			}},
			Patcher: fakePatcher{err: patchErr},
		},
	)

	result, err := service.Verify(context.Background(), VerifyOptions{Deep: true})
	if err != nil {
		t.Fatalf("Verify returned error: %v", err)
	}
	if result.Valid != 0 || len(result.Issues) != 1 {
		t.Fatalf("expected 1 issue, got %+v", result)
	}
	if result.Issues[0].Code != chain.IssueRehydrate {
		t.Fatalf("expected %s, got %s", chain.IssueRehydrate, result.Issues[0].Code)
	}
}
