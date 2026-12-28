package integrity

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// testStreamPath is the one stream the tests of this file verify.
const testStreamPath = "documents/users/DOC_deadbeef"

// The fakes below are the plain ports of VerifyService, without the
// optional scanner and ref capabilities, so a verify over them reads stream
// by stream. They record nothing and no call changes them: VerifyService's
// workers may call the codecs at once. Like the git adapter's, the stores
// stand for ports bound to the repository of the service, so no call names
// one; the services of this file are bound to "repo", which they never read.

// fakeLister is a StreamLister with scripted streams; it never fails.
type fakeLister struct {
	streams []string
}

// ListDocStreams returns the scripted streams.
func (f fakeLister) ListDocStreams(ctx context.Context) ([]string, error) {
	return f.streams, nil
}

// fakeStore is a ReadStore that answers the same head and tx files for
// every stream and never fails: the tests of this file pin what a verify
// reports about the chains it reads, not how it passes on a store's errors.
type fakeStore struct {
	head string
	txs  []doc.TxBlob
}

// LoadStreamHead returns the scripted head.
func (f fakeStore) LoadStreamHead(ctx context.Context, streamPath string) (string, error) {
	return f.head, nil
}

// LoadStreamTxs returns the scripted tx files.
func (f fakeStore) LoadStreamTxs(ctx context.Context, streamPath string) ([]doc.TxBlob, error) {
	return f.txs, nil
}

// mapDecoder is a Decoder that looks the bytes of a tx file up in a table.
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

// mapHasher is a Hasher that looks the hash of a tx file up in a table, so
// a test chooses the hashes the parent links name.
type mapHasher struct {
	hashes map[string]string
}

// SumHex returns the hash the table holds for data, "" for bytes it does
// not know.
func (h mapHasher) SumHex(data []byte) string {
	return h.hashes[string(data)]
}

// fakePatcher is a Patcher that fails with err when it is set and otherwise
// turns any document into {"ok":true}.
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
		fakeLister{streams: []string{testStreamPath}},
		fakeStore{head: ""},
		mapDecoder{},
		mapHasher{},
		nil,
	)

	result, err := service.Verify(context.Background(), VerifyOptions{})
	if err != nil {
		t.Fatalf("Verify returned error: %v", err)
	}
	if len(result.Issues) != 1 {
		t.Fatalf("expected 1 issue, got %d", len(result.Issues))
	}
	if result.Issues[0].Code != IssueHeadMissing {
		t.Fatalf("expected %s, got %s", IssueHeadMissing, result.Issues[0].Code)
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
		fakeLister{streams: []string{testStreamPath}},
		fakeStore{
			head: "h2",
			txs: []doc.TxBlob{
				{Bytes: []byte("tx1")},
				{Bytes: []byte("tx2")},
			},
		},
		mapDecoder{txs: map[string]domain.Transaction{
			"tx1": tx1,
			"tx2": tx2,
		}},
		mapHasher{hashes: map[string]string{
			"tx1": "h1",
			"tx2": "h2",
		}},
		nil,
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
		fakeLister{streams: []string{testStreamPath}},
		fakeStore{
			head: "h2",
			txs: []doc.TxBlob{
				{Bytes: []byte("tx1")},
				{Bytes: []byte("tx2")},
				{Bytes: []byte("tx3")},
			},
		},
		mapDecoder{txs: map[string]domain.Transaction{
			"tx1": tx1,
			"tx2": tx2,
			"tx3": tx3,
		}},
		mapHasher{hashes: map[string]string{
			"tx1": "h1",
			"tx2": "h2",
			"tx3": "h3",
		}},
		nil,
	)

	result, err := service.Verify(context.Background(), VerifyOptions{})
	if err != nil {
		t.Fatalf("Verify returned error: %v", err)
	}
	if result.Valid != 0 || len(result.Issues) != 1 {
		t.Fatalf("expected 1 issue, got %+v", result)
	}
	if result.Issues[0].Code != IssueOrphanTx {
		t.Fatalf("expected %s, got %s", IssueOrphanTx, result.Issues[0].Code)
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
		fakeLister{streams: []string{testStreamPath}},
		fakeStore{
			head: "h2",
			txs: []doc.TxBlob{
				{Bytes: []byte("tx1")},
				{Bytes: []byte("tx2")},
			},
		},
		mapDecoder{txs: map[string]domain.Transaction{
			"tx1": tx1,
			"tx2": tx2,
		}},
		mapHasher{hashes: map[string]string{
			"tx1": "h1",
			"tx2": "h2",
		}},
		fakePatcher{err: patchErr},
	)

	result, err := service.Verify(context.Background(), VerifyOptions{Deep: true})
	if err != nil {
		t.Fatalf("Verify returned error: %v", err)
	}
	if result.Valid != 0 || len(result.Issues) != 1 {
		t.Fatalf("expected 1 issue, got %+v", result)
	}
	if result.Issues[0].Code != IssueRehydrate {
		t.Fatalf("expected %s, got %s", IssueRehydrate, result.Issues[0].Code)
	}
}
