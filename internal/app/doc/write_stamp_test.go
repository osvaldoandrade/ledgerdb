package doc

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/memstore"
)

// stoppedServices returns the write use cases and the log of one repository
// in memory, with the production codecs and a clock that stands at stopped
// for every reading.
func stoppedServices(store *memstore.Store, stopped time.Time, mode domain.HistoryMode) (*PutService, *PatchService, *DeleteService, *RevertService, *LogService) {
	codecs := chain.Codecs{Canonicalizer: realCanon, Encoder: realEncoder, Decoder: realDecoder, Patcher: realPatcher, Clock: fakes.Clock{At: stopped}, IDs: newSeqIDs()}
	ports := stores{Read: store, Write: store}
	return NewPutService("repo", PutPorts{Write: ports.Write, Canonicalizer: codecs.Canonicalizer, Encoder: codecs.Encoder, Clock: codecs.Clock, IDs: codecs.IDs}, domain.StreamLayoutSharded, mode, Options{}),
		NewPatchService("repo", PatchPorts{Read: ports.Read, Write: ports.Write, Canonicalizer: codecs.Canonicalizer, Encoder: codecs.Encoder, Decoder: codecs.Decoder, Patcher: codecs.Patcher, Clock: codecs.Clock, IDs: codecs.IDs}, domain.StreamLayoutSharded, mode, Options{}),
		NewDeleteService("repo", DeletePorts{Read: ports.Read, Write: ports.Write, Decoder: codecs.Decoder, Encoder: codecs.Encoder, Clock: codecs.Clock, IDs: codecs.IDs}, domain.StreamLayoutSharded, mode),
		NewRevertService("repo", RevertPorts{Read: ports.Read, Write: ports.Write, Canonicalizer: codecs.Canonicalizer, Encoder: codecs.Encoder, Decoder: codecs.Decoder, Patcher: codecs.Patcher, Clock: codecs.Clock, IDs: codecs.IDs}, domain.StreamLayoutSharded, mode, Options{}),
		NewLogService("repo", LogPorts{Read: ports.Read, Decoder: codecs.Decoder}, domain.StreamLayoutSharded)
}

// TestAWriterThatHoldsTheHeadStampsLaterThanIt writes one document with a
// clock that never moves, each operation twice in a row where the use case
// allows it, in the append mode: a patch, a delete and a revert hold the
// transaction at the head of the stream (or its copy in the state entry),
// and each must stamp its transaction later than it. The file of an
// append-mode transaction is named after its timestamp and its operation,
// so the second of two patches in one nanosecond used to be written over
// the first, which the second names as its parent: the log of the document
// then failed. A put holds only the hash of the head: what it stamps later
// than is the timestamp the store tells with that hash
// (TestAPutStampsLaterThanTheHeadTheStoreNames).
//
// In the amend mode a transaction has no parent and no file of its own, and
// every one keeps the clock's time.
func TestAWriterThatHoldsTheHeadStampsLaterThanIt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stopped := time.Unix(0, 1_900_000_000_000_000_000)
	increment := []byte(`[{"op":"replace","path":"/n","value":2}]`)

	t.Run("append", func(t *testing.T) {
		t.Parallel()
		store := memstore.New()
		put, patch, del, revert, log := stoppedServices(store, stopped, domain.HistoryModeAppend)
		var written []chain.PutResult
		ok := func(what string, result chain.PutResult, err error) chain.PutResult {
			t.Helper()
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			written = append(written, result)
			return result
		}
		first, err := put.Put(ctx, "users", "u1", []byte(`{"n":1}`))
		ok("the put", first, err)
		for i := 0; i < 2; i++ {
			r, err := patch.Patch(ctx, "users", "u1", increment)
			ok(fmt.Sprintf("patch %d", i+1), r, err)
		}
		tombstone, err := del.Delete(ctx, "users", "u1")
		ok("the delete", tombstone, err)
		for i := 0; i < 2; i++ {
			r, err := revert.Revert(ctx, "users", "u1", RevertOptions{TxID: first.TxID})
			ok(fmt.Sprintf("revert %d to the put", i+1), r, err)
		}
		r, err := del.Delete(ctx, "users", "u1")
		ok("a second delete", r, err)
		r, err = revert.Revert(ctx, "users", "u1", RevertOptions{TxHash: first.TxHash})
		ok("a revert of the deleted document to its put", r, err)
		r, err = revert.Revert(ctx, "users", "u1", RevertOptions{TxID: tombstone.TxID})
		ok("a revert to the first delete", r, err)

		entries, err := log.Log(ctx, "users", "u1")
		if err != nil || len(entries) != len(written) {
			t.Fatalf("the log has %d entries (%v), want the %d writes", len(entries), err, len(written))
		}
		for i, entry := range entries { // newest first
			n := len(written) - 1 - i
			if entry.TxID != written[n].TxID || entry.TxHash != written[n].TxHash || entry.Timestamp != stopped.UnixNano()+int64(n) {
				t.Fatalf("log entry %d = %+v; want write %d, %+v, stamped %d ns after the clock's time", i, entry, n, written[n], n)
			}
		}
	})

	t.Run("amend", func(t *testing.T) {
		t.Parallel()
		store := memstore.New()
		put, patch, del, revert, _ := stoppedServices(store, stopped, domain.HistoryModeAmend)
		stamped := func(what string, result chain.PutResult, err error) {
			t.Helper()
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			blob, err := store.LoadHeadTx(ctx, domain.StreamPath(domain.StreamLayoutSharded, "users", "u1"))
			if err != nil {
				t.Fatalf("%s: the head of the stream: %v", what, err)
			}
			if tx, err := realDecoder.Decode(blob.Bytes); err != nil || tx.TxID != result.TxID || tx.Timestamp != stopped.UnixNano() {
				t.Fatalf("%s wrote %+v (%v); want the transaction %s, stamped with the clock's time", what, tx, err, result.TxID)
			}
		}
		r, err := put.Put(ctx, "users", "u1", []byte(`{"n":1}`))
		stamped("the put", r, err)
		for i := 0; i < 2; i++ {
			r, err = patch.Patch(ctx, "users", "u1", increment)
			stamped(fmt.Sprintf("patch %d", i+1), r, err)
		}
		reverted, err := revert.Revert(ctx, "users", "u1", RevertOptions{TxID: r.TxID})
		stamped("a revert to the head", reverted, err)
		r, err = del.Delete(ctx, "users", "u1")
		stamped("the delete", r, err)
	})
}

// TestAPutStampsLaterThanTheHeadTheStoreNames writes one document with a
// clock that never moves, put after put: a put reads no transaction, only
// the hash of the head, and the store tells the head's timestamp with it
// (the name of an append-mode transaction file begins with it), so each put
// is stamped one nanosecond later than the head, as a patch, a delete and a
// revert are. A put stamped as the head was used to ask the store for the
// file of the head: the git store refused it (domain.ErrHeadChanged), and
// the caller ran it again until its clock had moved.
//
// In the amend mode a put keeps the clock's time; and so does a put on a
// head whose file name tells no timestamp, for which the store answers 0.
func TestAPutStampsLaterThanTheHeadTheStoreNames(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stopped := time.Unix(0, 1_900_000_000_000_000_000)
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "u1")
	head := func(t *testing.T, store *memstore.Store) domain.Transaction {
		t.Helper()
		blob, err := store.LoadHeadTx(ctx, stream)
		if err != nil {
			t.Fatalf("the head of the stream: %v", err)
		}
		tx, err := realDecoder.Decode(blob.Bytes)
		if err != nil {
			t.Fatalf("decode the head: %v", err)
		}
		return tx
	}

	t.Run("append", func(t *testing.T) {
		t.Parallel()
		store := memstore.New()
		put, _, del, _, log := stoppedServices(store, stopped, domain.HistoryModeAppend)
		var written []chain.PutResult
		for i := 0; i < 3; i++ {
			r, err := put.Put(ctx, "users", "u1", []byte(fmt.Sprintf(`{"n":%d}`, i)))
			if err != nil {
				t.Fatalf("put %d: %v", i+1, err)
			}
			written = append(written, r)
		}
		r, err := del.Delete(ctx, "users", "u1")
		if err != nil {
			t.Fatalf("the delete: %v", err)
		}
		written = append(written, r)
		if r, err = put.Put(ctx, "users", "u1", []byte(`{"n":9}`)); err != nil {
			t.Fatalf("a put after the delete: %v", err)
		}
		written = append(written, r)

		entries, err := log.Log(ctx, "users", "u1")
		if err != nil || len(entries) != len(written) {
			t.Fatalf("the log has %d entries (%v), want the %d writes", len(entries), err, len(written))
		}
		for i, entry := range entries { // newest first
			n := len(written) - 1 - i
			if entry.TxID != written[n].TxID || entry.TxHash != written[n].TxHash || entry.Timestamp != stopped.UnixNano()+int64(n) {
				t.Fatalf("log entry %d = %+v; want write %d, %+v, stamped %d ns after the clock's time", i, entry, n, written[n], n)
			}
		}
	})

	t.Run("amend", func(t *testing.T) {
		t.Parallel()
		store := memstore.New()
		put, _, _, _, _ := stoppedServices(store, stopped, domain.HistoryModeAmend)
		for i := 0; i < 2; i++ {
			if _, err := put.Put(ctx, "users", "u1", []byte(`{"n":1}`)); err != nil {
				t.Fatalf("put %d: %v", i+1, err)
			}
			if tx := head(t, store); tx.Timestamp != stopped.UnixNano() {
				t.Fatalf("put %d is stamped %d, want the clock's time, %d", i+1, tx.Timestamp, stopped.UnixNano())
			}
		}
	})

	t.Run("a head whose file name tells no timestamp", func(t *testing.T) {
		t.Parallel()
		store := memstore.New()
		ahead, err := realEncoder.Encode(domain.Transaction{TxID: "01AHEAD", Timestamp: stopped.UnixNano() + 5, Collection: "users", DocID: "u1", Op: domain.TxOpPut, Snapshot: []byte(`{"n":0}`)})
		if err != nil {
			t.Fatal(err)
		}
		store.Put(stream, domain.TxCompactFile, ahead)
		put, _, _, _, _ := stoppedServices(store, stopped, domain.HistoryModeAppend)
		if _, err := put.Put(ctx, "users", "u1", []byte(`{"n":1}`)); err != nil {
			t.Fatalf("the put: %v", err)
		}
		if tx := head(t, store); tx.Timestamp != stopped.UnixNano() || tx.ParentHash != domain.TxHash(ahead) {
			t.Fatalf("the put is %+v; want it stamped with the clock's time, %d, on top of the head", tx, stopped.UnixNano())
		}
	})
}

// committedStore is a store whose write is committed and then fails: PutTx
// answers with the result of the write beside err.
type committedStore struct {
	*memstore.Store
	err error
}

// PutTx stores the write, as the store in memory does, and returns its
// result beside the error of the store.
func (s committedStore) PutTx(ctx context.Context, write chain.TxWrite) (chain.PutResult, error) {
	result, _ := s.Store.PutTx(ctx, write)
	return result, s.err
}

// TestAWriteCommittedWithUnknownDurabilityKeepsItsResult checks what every
// write use case hands back when the store answers that the write is
// committed while its last flush failed (domain.ErrDurabilityUnknown, with
// the result of the write beside it): the result, with that error as it
// is, so that a driver can say what was committed and that it must not be
// written again. The use cases used to answer with the zero result, as for
// a write that did not happen. Any other error of the store still comes
// with the zero result, whatever the store returned beside it.
func TestAWriteCommittedWithUnknownDurabilityKeepsItsResult(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	flushFailed := errors.New("device flush failed")
	unknown := fmt.Errorf("update main ref: %w: flush refs/heads: %w", domain.ErrDurabilityUnknown, flushFailed)
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, domain.HistoryModeAmend} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			store := memstore.New()
			clock, ids := newTickClock(), newSeqIDs()
			codecs := chain.Codecs{Canonicalizer: realCanon, Encoder: realEncoder, Decoder: realDecoder, Patcher: realPatcher, Clock: clock, IDs: ids}
			services := func(err error) (*PutService, *PatchService, *DeleteService, *RevertService) {
				ports := stores{Read: store, Write: committedStore{store, err}}
				return NewPutService("repo", PutPorts{Write: ports.Write, Canonicalizer: codecs.Canonicalizer, Encoder: codecs.Encoder, Clock: codecs.Clock, IDs: codecs.IDs}, domain.StreamLayoutSharded, mode, Options{}),
					NewPatchService("repo", PatchPorts{Read: ports.Read, Write: ports.Write, Canonicalizer: codecs.Canonicalizer, Encoder: codecs.Encoder, Decoder: codecs.Decoder, Patcher: codecs.Patcher, Clock: codecs.Clock, IDs: codecs.IDs}, domain.StreamLayoutSharded, mode, Options{}),
					NewDeleteService("repo", DeletePorts{Read: ports.Read, Write: ports.Write, Decoder: codecs.Decoder, Encoder: codecs.Encoder, Clock: codecs.Clock, IDs: codecs.IDs}, domain.StreamLayoutSharded, mode),
					NewRevertService("repo", RevertPorts{Read: ports.Read, Write: ports.Write, Canonicalizer: codecs.Canonicalizer, Encoder: codecs.Encoder, Decoder: codecs.Decoder, Patcher: codecs.Patcher, Clock: codecs.Clock, IDs: codecs.IDs}, domain.StreamLayoutSharded, mode, Options{})
			}
			put, patch, del, revert := services(unknown)
			committed := func(what string, result chain.PutResult, err error) chain.PutResult {
				t.Helper()
				if err != unknown {
					t.Fatalf("%s: %v; want the error of the store, as it is", what, err)
				}
				if result.CommitHash != "c" || result.TxHash == "" || result.TxID == "" {
					t.Fatalf("%s = %+v beside the error; want the commit, the hash and the id of the write", what, result)
				}
				blob, err := store.LoadHeadTx(ctx, domain.StreamPath(domain.StreamLayoutSharded, "users", "u1"))
				if err != nil || domain.TxHash(blob.Bytes) != result.TxHash {
					t.Fatalf("%s: the head of the stream (%v) is not the transaction %s the result names", what, err, result.TxHash)
				}
				return result
			}
			first, err := put.Put(ctx, "users", "u1", []byte(`{"n":1}`))
			committed("Put", first, err)
			r, err := patch.Patch(ctx, "users", "u1", []byte(`[{"op":"replace","path":"/n","value":2}]`))
			committed("Patch", r, err)
			r, err = revert.Revert(ctx, "users", "u1", RevertOptions{TxID: r.TxID})
			committed("Revert", r, err)
			r, err = del.Delete(ctx, "users", "u1")
			committed("Delete", r, err)

			// A write that failed for another reason: nothing comes back.
			put, _, _, _ = services(domain.ErrHeadChanged)
			if r, err := put.Put(ctx, "users", "u2", []byte(`{"n":1}`)); err != domain.ErrHeadChanged || r != (chain.PutResult{}) {
				t.Fatalf("a put the store refused = %+v, %v; want the zero result and the error of the store", r, err)
			}
		})
	}
}
