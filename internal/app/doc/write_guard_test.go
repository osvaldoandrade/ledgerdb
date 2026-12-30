package doc

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// Tests of the guard every write carries: the stream head it read, which
// the store checks before it commits (chain.TxWrite.ExpectedStreamHead), in
// both history modes. It is what keeps two writers of one document from
// losing an update, even in amend mode where transactions name no parent.

// guardStore is an in-memory store holding at most one head tx per stream
// path; it records the last chain.TxWrite so tests can inspect what services
// send. headCall counts the LoadStreamHead calls. PutTx stores nothing: a
// test seeds heads with setHead. Its walk visits nothing, so a read of a
// stream goes through LoadStreamHead and LoadStreamTxs.
//
// Concurrency: no lock; one goroutine per store.
type guardStore struct {
	heads    map[string][]byte
	headCall int
	written  chain.TxWrite
}

// newGuardStore returns a store without any stream.
func newGuardStore() *guardStore {
	return &guardStore{heads: make(map[string][]byte)}
}

// setHead encodes tx as the only tx of streamPath, a stream or a state
// entry, and returns its content hash; it fails the test t when tx does not
// encode.
//
// Time: O(b) | Space: O(b), where b is the size of tx.
func (g *guardStore) setHead(t *testing.T, streamPath string, tx domain.Transaction) string {
	t.Helper()
	encoded, err := txv3.Encoder{}.Encode(tx)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	g.heads[streamPath] = encoded
	return hash.SHA256{}.SumHex(encoded)
}

// LoadStreamHead counts the call and returns the hash of the head tx, or ""
// for a stream without one.
//
// Time: O(b) | Space: O(1), where b is the size of the head tx.
func (g *guardStore) LoadStreamHead(_ context.Context, streamPath string) (string, error) {
	g.headCall++
	data, ok := g.heads[streamPath]
	if !ok {
		return "", nil
	}
	return hash.SHA256{}.SumHex(data), nil
}

// LoadHeadTx returns the head tx of streamPath, or domain.ErrDocNotFound.
func (g *guardStore) LoadHeadTx(_ context.Context, streamPath string) (chain.TxBlob, error) {
	data, ok := g.heads[streamPath]
	if !ok {
		return chain.TxBlob{}, domain.ErrDocNotFound
	}
	return chain.TxBlob{Path: streamPath + "/tx/head", Bytes: data}, nil
}

// LoadStreamTxs returns the head tx of streamPath as the whole stream, or
// domain.ErrDocNotFound.
func (g *guardStore) LoadStreamTxs(_ context.Context, streamPath string) ([]chain.TxBlob, error) {
	data, ok := g.heads[streamPath]
	if !ok {
		return nil, domain.ErrDocNotFound
	}
	return []chain.TxBlob{{Path: streamPath + "/tx/head", Bytes: data}}, nil
}

// WalkStreamTxs visits nothing and returns nil, whatever the stream, so the
// services fall back to LoadStreamHead and LoadStreamTxs.
func (g *guardStore) WalkStreamTxs(context.Context, string, chain.WalkOptions, func(chain.TxBlob) (bool, error)) error {
	return nil
}

// PutTx keeps write in written and reports its tx hash and id, without
// storing anything.
func (g *guardStore) PutTx(_ context.Context, write chain.TxWrite) (chain.PutResult, error) {
	g.written = write
	return chain.PutResult{TxHash: write.TxHash, TxID: write.Tx.TxID}, nil
}

// The clock and the id generator of the guard tests, which the write
// characterization tests use too: the transaction bytes and hashes they pin
// carry this timestamp and this tx id. Values without state of their own,
// shared on purpose; nothing writes these variables.
var (
	// guardClock is a chain.Clock stopped at 1700000000 s.
	guardClock = fakes.Clock{At: time.Unix(1700000000, 0)}
	// guardIDs is a chain.IDGenerator that always returns "01HGUARD".
	guardIDs = fakes.IDs{ID: "01HGUARD"}
)

// guardRepo is the repository path the services of the guard tests are
// bound to. It is absolute, as a driver gives it, and never touched:
// guardStore is a store of no repository, and a service only checks that
// its bound path is not blank.
const guardRepo = "/tmp/ledgerdb-guard-repo"

// guardPut returns a PutService over store with the production codecs,
// guardClock and guardIDs, in the sharded layout and the given history mode.
func guardPut(store *guardStore, mode domain.HistoryMode) *PutService {
	return NewPutService(guardRepo, Ports{Write: store},
		chain.Codecs{Canonicalizer: canonicaljson.Canonicalizer{}, Encoder: txv3.Encoder{}, Hasher: hash.SHA256{}, Clock: guardClock, IDs: guardIDs},
		domain.StreamLayoutSharded, mode, Options{})
}

// guardDelete returns a DeleteService built like guardPut's service.
func guardDelete(store *guardStore, mode domain.HistoryMode) *DeleteService {
	return NewDeleteService(guardRepo, Ports{Read: store, Write: store},
		chain.Codecs{Encoder: txv3.Encoder{}, Decoder: txv3.Decoder{}, Hasher: hash.SHA256{}, Clock: guardClock, IDs: guardIDs},
		domain.StreamLayoutSharded, mode)
}

// guardPatch returns a PatchService built like guardPut's service, with the
// production patcher.
func guardPatch(store *guardStore, mode domain.HistoryMode) *PatchService {
	return NewPatchService(guardRepo, Ports{Read: store, Write: store},
		chain.Codecs{Canonicalizer: canonicaljson.Canonicalizer{}, Encoder: txv3.Encoder{}, Decoder: txv3.Decoder{}, Patcher: jsonpatch.Patcher{}, Hasher: hash.SHA256{}, Clock: guardClock, IDs: guardIDs},
		domain.StreamLayoutSharded, mode, Options{})
}

// seedDoc makes payload the current document users/u1 of store: one PUT
// that is both the stream head and the state entry, as a put writes it. It
// returns the head's hash and fails the test t when the PUT does not encode.
func seedDoc(t *testing.T, store *guardStore, payload string) string {
	t.Helper()
	tx := domain.Transaction{
		TxID: "01HSEED", Timestamp: 1, Collection: "users", DocID: "u1",
		Op: domain.TxOpPut, Snapshot: []byte(payload),
	}
	head := store.setHead(t, domain.StreamPath(domain.StreamLayoutSharded, "users", "u1"), tx)
	store.setHead(t, domain.StatePath(domain.StreamLayoutSharded, "users", "u1"), tx)
	return head
}

// TestPutSetsExpectedStreamHead checks, in both history modes, that a put
// of a new document expects no stream (chain.ExpectNoStream) and a put of an
// existing one expects the head it read, read once; and that only append
// mode makes that head the parent.
func TestPutSetsExpectedStreamHead(t *testing.T) {
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, domain.HistoryModeAmend} {
		t.Run(string(mode), func(t *testing.T) {
			store := newGuardStore()
			if _, err := guardPut(store, mode).Put(context.Background(), "users", "u1", []byte(`{"a":1}`)); err != nil {
				t.Fatalf("Put new doc: %v", err)
			}
			if store.written.ExpectedStreamHead != chain.ExpectNoStream {
				t.Fatalf("new doc: ExpectedStreamHead = %q, want ExpectNoStream", store.written.ExpectedStreamHead)
			}

			head := seedDoc(t, store, `{"a":1}`)
			store.headCall = 0
			if _, err := guardPut(store, mode).Put(context.Background(), "users", "u1", []byte(`{"a":2}`)); err != nil {
				t.Fatalf("Put existing doc: %v", err)
			}
			if store.headCall != 1 {
				t.Fatalf("expected the stream head to be read once, got %d", store.headCall)
			}
			if store.written.ExpectedStreamHead != head {
				t.Fatalf("ExpectedStreamHead = %q, want %q", store.written.ExpectedStreamHead, head)
			}
			wantParent := head
			if mode == domain.HistoryModeAmend {
				wantParent = ""
			}
			if store.written.Tx.ParentHash != wantParent {
				t.Fatalf("ParentHash = %q, want %q", store.written.Tx.ParentHash, wantParent)
			}
		})
	}
}

// TestPutAndDeleteReuseStreamBytesForState checks the state entry is sent as
// the exact stream tx bytes (one git blob), ParentHash included.
func TestPutAndDeleteReuseStreamBytesForState(t *testing.T) {
	store := newGuardStore()
	seedDoc(t, store, `{"a":1}`)
	if _, err := guardPut(store, domain.HistoryModeAppend).Put(context.Background(), "users", "u1", []byte(`{"a":2}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	assertStateIsStream(t, store.written)

	seedDoc(t, store, `{"a":1}`)
	if _, err := guardDelete(store, domain.HistoryModeAppend).Delete(context.Background(), "users", "u1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	assertStateIsStream(t, store.written)
}

// assertStateIsStream fails the test t unless write's state entry is its
// stream tx itself: the same bytes and hash, the same parent, and a state
// path. It requires a tx with a parent, so that the parent check means
// something.
func assertStateIsStream(t *testing.T, write chain.TxWrite) {
	t.Helper()
	if write.Tx.ParentHash == "" {
		t.Fatal("test expects a tx with a parent")
	}
	if !bytes.Equal(write.StateTxBytes, write.TxBytes) || write.StateTxHash != write.TxHash {
		t.Fatal("state entry is not the stream tx bytes")
	}
	if write.StateTx.ParentHash != write.Tx.ParentHash || write.StatePath == "" {
		t.Fatalf("unexpected state tx: %+v", write.StateTx)
	}
}

// TestDeleteSetsExpectedStreamHead checks, in both history modes, that a
// delete expects the head it read.
func TestDeleteSetsExpectedStreamHead(t *testing.T) {
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, domain.HistoryModeAmend} {
		t.Run(string(mode), func(t *testing.T) {
			store := newGuardStore()
			head := seedDoc(t, store, `{"a":1}`)
			if _, err := guardDelete(store, mode).Delete(context.Background(), "users", "u1"); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if store.written.ExpectedStreamHead != head {
				t.Fatalf("ExpectedStreamHead = %q, want %q", store.written.ExpectedStreamHead, head)
			}
		})
	}
}

// TestPatchSetsExpectedStreamHead checks, in both history modes, that a
// patch expects the head its base document was read at, and that the state
// entry gets the patched document as a MERGE snapshot.
func TestPatchSetsExpectedStreamHead(t *testing.T) {
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, domain.HistoryModeAmend} {
		t.Run(string(mode), func(t *testing.T) {
			store := newGuardStore()
			head := seedDoc(t, store, `{"a":1}`)
			if _, err := guardPatch(store, mode).Patch(context.Background(), "users", "u1",
				[]byte(`[{"op":"replace","path":"/a","value":2}]`)); err != nil {
				t.Fatalf("Patch: %v", err)
			}
			if store.written.ExpectedStreamHead != head {
				t.Fatalf("ExpectedStreamHead = %q, want %q", store.written.ExpectedStreamHead, head)
			}
			// The state keeps a materialized snapshot of the patched document.
			state, err := txv3.Decoder{}.Decode(store.written.StateTxBytes)
			if err != nil || state.Op != domain.TxOpMerge || string(state.Snapshot) != `{"a":2}` {
				t.Fatalf("state tx = %+v, %v", state, err)
			}
		})
	}
}
