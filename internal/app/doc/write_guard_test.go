package doc

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// guardStore is an in-memory store holding at most one head tx per stream
// path; it records the last TxWrite so tests can inspect what services send.
type guardStore struct {
	heads    map[string][]byte
	headCall int
	written  TxWrite
}

func newGuardStore() *guardStore {
	return &guardStore{heads: make(map[string][]byte)}
}

func (g *guardStore) setHead(t *testing.T, streamPath string, tx domain.Transaction) string {
	t.Helper()
	encoded, err := txv3.Encoder{}.Encode(tx)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	g.heads[streamPath] = encoded
	return hash.SHA256{}.SumHex(encoded)
}

func (g *guardStore) LoadStreamHead(_ context.Context, _, streamPath string) (string, error) {
	g.headCall++
	data, ok := g.heads[streamPath]
	if !ok {
		return "", nil
	}
	return hash.SHA256{}.SumHex(data), nil
}

func (g *guardStore) LoadHeadTx(_ context.Context, _, streamPath string) (TxBlob, error) {
	data, ok := g.heads[streamPath]
	if !ok {
		return TxBlob{}, ErrDocNotFound
	}
	return TxBlob{Path: streamPath + "/tx/head", Bytes: data}, nil
}

func (g *guardStore) LoadStreamTxs(_ context.Context, _, streamPath string) ([]TxBlob, error) {
	data, ok := g.heads[streamPath]
	if !ok {
		return nil, ErrDocNotFound
	}
	return []TxBlob{{Path: streamPath + "/tx/head", Bytes: data}}, nil
}

func (g *guardStore) PutTx(_ context.Context, write TxWrite) (PutResult, error) {
	g.written = write
	return PutResult{TxHash: write.TxHash, TxID: write.Tx.TxID}, nil
}

type guardClock struct{}

func (guardClock) Now() time.Time { return time.Unix(1700000000, 0) }

type guardIDs struct{}

func (guardIDs) NewID() (string, error) { return "01HGUARD", nil }

const guardRepo = "/tmp/ledgerdb-guard-repo"

func guardPut(store *guardStore, mode domain.HistoryMode) *PutService {
	return NewPutService(store, canonicaljson.Canonicalizer{}, txv3.Encoder{}, hash.SHA256{}, guardClock{}, guardIDs{}, domain.StreamLayoutSharded, mode)
}

func guardDelete(store *guardStore, mode domain.HistoryMode) *DeleteService {
	return NewDeleteService(store, store, txv3.Encoder{}, txv3.Decoder{}, hash.SHA256{}, guardClock{}, guardIDs{}, domain.StreamLayoutSharded, mode)
}

func guardPatch(store *guardStore, mode domain.HistoryMode) *PatchService {
	return NewPatchService(store, store, canonicaljson.Canonicalizer{}, txv3.Encoder{}, txv3.Decoder{}, jsonpatch.Patcher{}, hash.SHA256{}, guardClock{}, guardIDs{}, domain.StreamLayoutSharded, mode)
}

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

func TestPutSetsExpectedStreamHead(t *testing.T) {
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, domain.HistoryModeAmend} {
		t.Run(string(mode), func(t *testing.T) {
			store := newGuardStore()
			if _, err := guardPut(store, mode).Put(context.Background(), guardRepo, "users", "u1", []byte(`{"a":1}`)); err != nil {
				t.Fatalf("Put new doc: %v", err)
			}
			if store.written.ExpectedStreamHead != ExpectNoStream {
				t.Fatalf("new doc: ExpectedStreamHead = %q, want ExpectNoStream", store.written.ExpectedStreamHead)
			}

			head := seedDoc(t, store, `{"a":1}`)
			store.headCall = 0
			if _, err := guardPut(store, mode).Put(context.Background(), guardRepo, "users", "u1", []byte(`{"a":2}`)); err != nil {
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
	if _, err := guardPut(store, domain.HistoryModeAppend).Put(context.Background(), guardRepo, "users", "u1", []byte(`{"a":2}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	assertStateIsStream(t, store.written)

	seedDoc(t, store, `{"a":1}`)
	if _, err := guardDelete(store, domain.HistoryModeAppend).Delete(context.Background(), guardRepo, "users", "u1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	assertStateIsStream(t, store.written)
}

func assertStateIsStream(t *testing.T, write TxWrite) {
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

func TestDeleteSetsExpectedStreamHead(t *testing.T) {
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, domain.HistoryModeAmend} {
		t.Run(string(mode), func(t *testing.T) {
			store := newGuardStore()
			head := seedDoc(t, store, `{"a":1}`)
			if _, err := guardDelete(store, mode).Delete(context.Background(), guardRepo, "users", "u1"); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if store.written.ExpectedStreamHead != head {
				t.Fatalf("ExpectedStreamHead = %q, want %q", store.written.ExpectedStreamHead, head)
			}
		})
	}
}

func TestPatchSetsExpectedStreamHead(t *testing.T) {
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, domain.HistoryModeAmend} {
		t.Run(string(mode), func(t *testing.T) {
			store := newGuardStore()
			head := seedDoc(t, store, `{"a":1}`)
			if _, err := guardPatch(store, mode).Patch(context.Background(), guardRepo, "users", "u1",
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
