package doc

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/memstore"
)

// Tests that the walk and the full read of the document use cases agree:
// a store that cannot walk is read in full by every use case (the one rule
// of chain.Follow.Linked); and where they do not: a revert by a tx id that
// a second transaction carries, pinned as found.

// walklessStore is a memstore.Store whose walk answers err, which wraps or is
// chain.ErrWalkUnsupported, before it visits anything: a store that cannot
// walk and says so, where plainStore's walk says nothing and visits nothing.
type walklessStore struct {
	*memstore.Store
	err error
}

// WalkStreamTxs answers the store's error and visits nothing.
func (w walklessStore) WalkStreamTxs(context.Context, string, chain.WalkOptions, func(chain.TxBlob) (bool, error)) error {
	return w.err
}

// seedMixedStream writes a PUT, two patches, a MERGE snapshot and two
// patches to the stream of users/doc in a new store, without state entry,
// and returns the store, the writer and the six hashes, oldest first. It
// fails the test t when a transaction does not encode.
func seedMixedStream(t *testing.T) (*memstore.Store, *memstore.Writer, []string) {
	t.Helper()
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	hashes := make([]string, 0, 6)
	add := func(_, hash string) { hashes = append(hashes, hash) }
	add(w.Put(`{"n":0}`))
	add(w.Patch(`[{"op":"replace","path":"/n","value":1}]`))
	add(w.Patch(`[{"op":"replace","path":"/n","value":2}]`))
	add(w.Snapshot(`{"n":2,"snap":true}`))
	add(w.Patch(`[{"op":"replace","path":"/n","value":3}]`))
	add(w.Patch(`[{"op":"replace","path":"/n","value":4}]`))
	return store, w, hashes
}

// TestStoreThatCannotWalkIsReadInFull checks the one rule of a walk
// (chain.Follow.Linked) on both of its paths: chain.Load, behind a get, a
// whole log and the base of a patch, and the walks of the document use
// cases themselves, a log page and a revert by hash. Over a store whose
// walk answers chain.ErrWalkUnsupported, bare or wrapped, each of them
// reads the whole stream and answers what it answers over a store that
// walks, and over one whose walk visits nothing. Before the rule was one,
// the pages and the revert returned chain.ErrWalkUnsupported there.
func TestStoreThatCannotWalkIsReadInFull(t *testing.T) {
	ctx := context.Background()
	readers := map[string]func(*memstore.Store) ReadStore{
		"a walk that visits nothing": func(m *memstore.Store) ReadStore { return plainStore{m} },
		"a store that cannot walk":   func(m *memstore.Store) ReadStore { return walklessStore{m, chain.ErrWalkUnsupported} },
		"a store that cannot walk, wrapped": func(m *memstore.Store) ReadStore {
			return walklessStore{m, fmt.Errorf("git store: %w", chain.ErrWalkUnsupported)}
		},
	}

	// What a store that walks answers.
	walking, w, hashes := seedMixedStream(t)
	wantGet, err := newGet(walking).Get(ctx, "users", "doc")
	if err != nil {
		t.Fatalf("Get over a walk: %v", err)
	}
	wantLog, err := newLog(walking).Log(ctx, "users", "doc")
	if err != nil || len(wantLog) != 6 {
		t.Fatalf("Log over a walk = %d entries, %v", len(wantLog), err)
	}
	wantFirst, err := newLog(walking).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 2})
	if err != nil || wantFirst.NextCursor == "" {
		t.Fatalf("first page over a walk = %+v, %v", wantFirst, err)
	}
	wantSecond, err := newLog(walking).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 2, Cursor: wantFirst.NextCursor})
	if err != nil || len(wantSecond.Entries) != 2 {
		t.Fatalf("second page over a walk = %+v, %v", wantSecond, err)
	}

	for name, reader := range readers {
		store, _, _ := seedMixedStream(t)
		read := reader(store)
		if got, err := newGet(read).Get(ctx, "users", "doc"); err != nil || !reflect.DeepEqual(got, wantGet) {
			t.Errorf("%s: Get = %+v, %v; want %+v", name, got, err, wantGet)
		}
		if got, err := newLog(read).Log(ctx, "users", "doc"); err != nil || !reflect.DeepEqual(got, wantLog) {
			t.Errorf("%s: Log = %+v, %v; want %+v", name, got, err, wantLog)
		}
		if got, err := newLog(read).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 2}); err != nil || !reflect.DeepEqual(got, wantFirst) {
			t.Errorf("%s: first page = %+v, %v; want %+v", name, got, err, wantFirst)
		}
		if got, err := newLog(read).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 2, Cursor: wantFirst.NextCursor}); err != nil || !reflect.DeepEqual(got, wantSecond) {
			t.Errorf("%s: second page = %+v, %v; want %+v", name, got, err, wantSecond)
		}
		if store.WalkVisits != 0 || store.FullLoads == 0 {
			t.Errorf("%s: the reads visited %d blob(s) by walking and loaded the stream %d time(s); want no walk and full loads", name, store.WalkVisits, store.FullLoads)
		}

		// A revert to the second patch, by hash, restores the document as of
		// it; the patch of a document without state entry rebuilds its base.
		if _, err := newRevert(read, store).Revert(ctx, "users", "doc", RevertOptions{TxHash: hashes[2]}); err != nil {
			t.Errorf("%s: Revert by hash: %v", name, err)
		} else if tx := revertedSnapshot(t, store, w.Stream); tx.Op != domain.TxOpPut || string(tx.Snapshot) != `{"n":2}` {
			t.Errorf("%s: reverted to %s (%s), want a PUT of {\"n\":2}", name, tx.Snapshot, tx.Op)
		}
		patched, _, _ := seedMixedStream(t)
		patch := NewPatchService("repo", Ports{Read: reader(patched), Write: patched},
			chain.Codecs{Canonicalizer: realCanon, Encoder: realEncoder, Decoder: realDecoder, Patcher: realPatcher, Hasher: realHasher, Clock: newTickClock(), IDs: newSeqIDs()},
			domain.StreamLayoutSharded, domain.HistoryModeAppend, Options{})
		if _, err := patch.Patch(ctx, "users", "doc", []byte(`[{"op":"add","path":"/x","value":true}]`)); err != nil {
			t.Errorf("%s: Patch: %v", name, err)
		} else if state, err := realDecoder.Decode(patched.Streams[domain.StatePath(domain.StreamLayoutSharded, "users", "doc")].Files[domain.TxCompactFile]); err != nil || string(state.Snapshot) != `{"n":4,"snap":true,"x":true}` {
			t.Errorf("%s: patched state = %s, %v", name, state.Snapshot, err)
		}
	}
}

// TestWalkThatFailsIsNotReadInFull checks the other half of the rule on the
// walks of the use cases themselves: an error of the walk that is not
// chain.ErrWalkUnsupported ends a log page and a revert by hash as it is,
// and the stream is not read in full.
func TestWalkThatFailsIsNotReadInFull(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("pack file unreadable")
	store, _, hashes := seedMixedStream(t)
	broken := walklessStore{store, boom}
	if _, err := newLog(broken).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 2}); err != boom {
		t.Errorf("page over a failing walk = %v, want the walk's error", err)
	}
	if _, err := newRevert(broken, store).Revert(ctx, "users", "doc", RevertOptions{TxHash: hashes[2]}); err != boom {
		t.Errorf("revert by hash over a failing walk = %v, want the walk's error", err)
	}
	if store.FullLoads != 0 || len(store.Streams[domain.StreamPath(domain.StreamLayoutSharded, "users", "doc")].Files) != 6 {
		t.Fatalf("a failing walk was followed by %d full load(s), or by a write", store.FullLoads)
	}
}

// TestCharRevertByTxIDTakesTheFirstMatchOfTheWalk pins, as found, what a
// revert named by tx id restores, over a store that walks and over one
// whose walk visits nothing (the full read). The walk goes from the head
// down to the transaction a replay of its first match starts from and takes
// that match, reading nothing below it. So the two paths differ when a
// second transaction carries the id where the walk does not go: below the
// snapshot the replay starts from, or off the head chain (a file a merge
// left beside it). The walk restores its match; the full read answers
// ErrTxReferenceAmbiguous and writes nothing. A tx id that only a
// transaction off the head chain carries is found by the full read on both
// paths, after a walk to the root that met no match.
//
// It stays as found: seeing a second transaction with the id takes every
// transaction of the stream, which a revert does not read (the counts of
// blobs walked and of full loads are pinned here, and for a long stream in
// TestUseCasesReadOnlyWhatTheyNeed). A change that makes the walk answer
// ErrTxReferenceAmbiguous in the first two cases corrects this test.
func TestCharRevertByTxIDTakesTheFirstMatchOfTheWalk(t *testing.T) {
	ctx := context.Background()
	const second = "01TX0000000000000000000002"

	// belowSnapshot: PUT (1), PATCH (2), MERGE snapshot (3), PATCH (2 again).
	belowSnapshot := func(t *testing.T) (*memstore.Store, *memstore.Writer) {
		store := memstore.New()
		w := memstore.NewWriter(t, store, "doc")
		w.Put(`{"n":0}`)
		w.Patch(`[{"op":"replace","path":"/n","value":1}]`)
		w.Snapshot(`{"n":1,"snap":true}`)
		w.Seq = 1 // the next tx reuses the id of the first patch
		w.Patch(`[{"op":"replace","path":"/n","value":2}]`)
		return store, w
	}
	// offChain: PUT (1), PATCH (2) on the head chain, and beside it a file
	// with another PUT that carries id, as a merge leaves one.
	offChain := func(id int) func(t *testing.T) (*memstore.Store, *memstore.Writer) {
		return func(t *testing.T) (*memstore.Store, *memstore.Writer) {
			store := memstore.New()
			w := memstore.NewWriter(t, store, "doc")
			w.Put(`{"n":0}`)
			w.Patch(`[{"op":"replace","path":"/n","value":1}]`)
			other := memstore.NewWriter(t, memstore.New(), "doc")
			other.TS, other.Seq = 1_600_000_000_000_000_000, id-1
			name, _ := other.Put(`{"orphan":true}`)
			store.Streams[w.Stream].Files[name] = other.Store.Streams[other.Stream].Files[name]
			return store, w
		}
	}

	type outcome struct {
		err   error
		doc   string
		walk  int // blobs the walk handed over
		loads int // full loads of the stream
	}
	ambiguous := outcome{err: ErrTxReferenceAmbiguous, loads: 1}
	for _, tc := range []struct {
		name string
		seed func(t *testing.T) (*memstore.Store, *memstore.Writer)
		id   string
		lazy outcome // over a store that walks
		full outcome // over a store whose walk visits nothing
	}{
		{"the id repeats below the snapshot", belowSnapshot, second,
			outcome{doc: `{"n":2,"snap":true}`, walk: 2}, ambiguous},
		{"the id repeats off the head chain", offChain(2), second,
			outcome{doc: `{"n":1}`, walk: 2}, ambiguous},
		{"only a transaction off the head chain carries the id", offChain(9), "01TX0000000000000000000009",
			outcome{doc: `{"orphan":true}`, walk: 2, loads: 1}, outcome{doc: `{"orphan":true}`, loads: 1}},
		{"one transaction of the head chain carries the id", offChain(9), second,
			outcome{doc: `{"n":1}`, walk: 2}, outcome{doc: `{"n":1}`, loads: 1}},
	} {
		for _, lazy := range []bool{true, false} {
			store, w := tc.seed(t)
			var reader ReadStore = store
			want := tc.lazy
			if !lazy {
				reader, want = plainStore{store}, tc.full
			}
			files := len(store.Streams[w.Stream].Files)
			_, err := newRevert(reader, store).Revert(ctx, "users", "doc", RevertOptions{TxID: tc.id})
			if err != want.err {
				t.Errorf("%s (lazy=%v): Revert = %v, want %v", tc.name, lazy, err, want.err)
				continue
			}
			if store.WalkVisits != want.walk || store.FullLoads != want.loads {
				t.Errorf("%s (lazy=%v): the revert walked %d blob(s) and loaded the stream %d time(s), want %d and %d", tc.name, lazy, store.WalkVisits, store.FullLoads, want.walk, want.loads)
			}
			if want.err != nil {
				if got := len(store.Streams[w.Stream].Files); got != files {
					t.Errorf("%s (lazy=%v): a refused revert wrote: %d files, want %d", tc.name, lazy, got, files)
				}
				continue
			}
			if tx := revertedSnapshot(t, store, w.Stream); tx.Op != domain.TxOpPut || string(tx.Snapshot) != want.doc {
				t.Errorf("%s (lazy=%v): reverted to %s, want %s", tc.name, lazy, tx.Snapshot, want.doc)
			}
		}
	}
}
