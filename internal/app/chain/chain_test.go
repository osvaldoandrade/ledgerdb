// Package chain_test tests package chain through its exported API alone, the
// way the doc, maintenance, integrity and truncate use cases call it: chains
// linked by Index and Follow, loaded by Load (lazily, and through its
// fallback to a full read) and replayed by Rehydrate and Replay; the source
// NewStreamSource builds over a store (stream_test.go); and the issues those
// use cases report (issue_test.go). The streams are real TxV3 transactions
// linked by SHA-256 (testStream), or fake blobs whose links a test chooses
// (mapCodec), to build what real hashes cannot, such as a cycle. The tests
// live outside the package so that they can only do what a caller can.
package chain_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// The values every test of the package shares. dec is the production TxV3
// decoder that the chains of testStream are read with, shared by the tests
// and BenchmarkRehydrate so that both decode as a release does (the hash is
// domain.TxHash, as in a release). errBoom is the failure a fake returns
// where a test only checks that it comes back unchanged (errors.Is, ==, its
// text "boom"). They are stateless and nothing writes them after
// initialisation.
var (
	dec     = txv3.Decoder{}
	errBoom = errors.New("boom")
)

// indexOf adds every blob of s, in write order, to a new index with opts; it
// fails the test t at the first Add that fails.
//
// Time: O(n·b) | Space: O(n·b), where n is the number of blobs of s and b
// their size.
func indexOf(t *testing.T, s *testStream, opts chain.IndexOptions) *chain.Index {
	t.Helper()
	index := chain.NewIndex(dec, opts)
	for _, b := range s.blobs {
		if _, err := index.Add(b.path, b.data); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	return index
}

// TestIndexChainLinksNewestFirst checks that Index.Chain links a put and two
// patches from the head down to the root, newest first, and keeps the path
// of each entry's file.
func TestIndexChainLinksNewestFirst(t *testing.T) {
	s := newTestStream(t)
	b1 := s.put(`{"a":1}`)
	b2 := s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	b3 := s.patch(`[{"op":"replace","path":"/a","value":3}]`)

	got, err := indexOf(t, s, chain.IndexOptions{Validate: true}).Chain(s.head)
	if err != nil {
		t.Fatalf("Chain: %v", err)
	}
	want := []string{b3.hash, b2.hash, b1.hash}
	if !equalStrings(hashes(got), want) {
		t.Fatalf("chain = %v, want %v", hashes(got), want)
	}
	if got[0].Path != b3.path {
		t.Fatalf("entry path = %q, want %q", got[0].Path, b3.path)
	}
}

// TestIndexRejectsDuplicateContent checks that a second file with the
// content of an indexed one is ErrDuplicateHash, a structural error that
// names the hash: two files cannot be one link of a chain.
func TestIndexRejectsDuplicateContent(t *testing.T) {
	s := newTestStream(t)
	b := s.put(`{"a":1}`)
	index := chain.NewIndex(dec, chain.IndexOptions{})
	if _, err := index.Add(b.path, b.data); err != nil {
		t.Fatalf("Add: %v", err)
	}
	_, err := index.Add("documents/users/DOC_x/tx/copy.txpb", b.data)
	if !errors.Is(err, chain.ErrDuplicateHash) || !chain.IsStructural(err) {
		t.Fatalf("expected ErrDuplicateHash, got %v", err)
	}
	if !strings.Contains(err.Error(), "duplicate tx hash "+b.hash) {
		t.Fatalf("unexpected message: %v", err)
	}
}

// TestIndexChainMissingParent checks that a chain whose parent was never
// indexed fails with ErrMissingTx naming the parent's hash.
func TestIndexChainMissingParent(t *testing.T) {
	s := newTestStream(t)
	s.put(`{"a":1}`)
	s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	index := chain.NewIndex(dec, chain.IndexOptions{})
	if _, err := index.Add(s.blobs[1].path, s.blobs[1].data); err != nil {
		t.Fatalf("Add: %v", err)
	}
	_, err := index.Chain(s.head)
	if !errors.Is(err, chain.ErrMissingTx) || !strings.Contains(err.Error(), "missing tx "+s.blobs[0].hash) {
		t.Fatalf("expected missing tx, got %v", err)
	}
}

// TestIndexChainDetectsCycle checks that two transactions naming each other
// as parent fail with ErrCycle instead of looping forever. Only forged data
// can link that way, so the links come from mapCodec.
func TestIndexChainDetectsCycle(t *testing.T) {
	codec := mapCodec{
		txs: map[string]domain.Transaction{
			"a": {TxID: "a", Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: "hb"},
			"b": {TxID: "b", Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: "ha"},
		},
		hashes: map[string]string{"a": "ha", "b": "hb"},
	}
	index := chain.NewIndex(codec, chain.IndexOptions{})
	for _, raw := range []string{"a", "b"} {
		if _, err := index.Add(raw, []byte(raw)); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	if _, err := index.Chain(codec.real("ha")); !errors.Is(err, chain.ErrCycle) {
		t.Fatalf("expected ErrCycle, got %v", err)
	}
}

// TestIndexDecodeAndValidateErrors checks that a blob that does not decode
// is ErrDecode naming its file, and that with Validate a transaction that
// decodes but fails domain validation (no timestamp) is ErrInvalidTx,
// wrapping the validation error.
func TestIndexDecodeAndValidateErrors(t *testing.T) {
	index := chain.NewIndex(dec, chain.IndexOptions{Validate: true})
	_, err := index.Add("tx/garbage.txpb", []byte{0xff, 0xff, 0xff})
	if !errors.Is(err, chain.ErrDecode) || !strings.Contains(err.Error(), "tx/garbage.txpb") {
		t.Fatalf("expected ErrDecode naming the file, got %v", err)
	}

	// A tx without timestamp decodes but is invalid.
	data, err := txv3.Encoder{}.Encode(domain.Transaction{TxID: "x", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpPut, Snapshot: []byte(`{}`)})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	invalid := chain.NewIndex(mapCodec{
		txs: map[string]domain.Transaction{string(data): {TxID: "x", Op: domain.TxOpPut, Snapshot: []byte(`{}`)}},
	}, chain.IndexOptions{Validate: true})
	_, err = invalid.Add("tx/1_put.txpb", data)
	if !errors.Is(err, chain.ErrInvalidTx) || !errors.Is(err, domain.ErrTimestampRequired) {
		t.Fatalf("expected ErrInvalidTx wrapping the validation error, got %v", err)
	}
}

// TestRehydrateStartsAtNewestSnapshot checks that Rehydrate applies only the
// patches after the newest snapshot (2 of 22) while Replay applies them all,
// and that both reach the same document.
func TestRehydrateStartsAtNewestSnapshot(t *testing.T) {
	s := newTestStream(t)
	s.put(`{"n":0}`)
	for i := 0; i < 20; i++ {
		s.patch(`[{"op":"replace","path":"/n","value":1}]`)
	}
	s.snapshot(`{"n":"snap"}`)
	s.patch(`[{"op":"add","path":"/after","value":true}]`)
	s.patch(`[{"op":"add","path":"/again","value":true}]`)

	full, err := indexOf(t, s, chain.IndexOptions{}).Chain(s.head)
	if err != nil {
		t.Fatalf("Chain: %v", err)
	}
	patcher := &countingPatcher{inner: jsonpatch.Patcher{}}
	state, err := chain.Rehydrate(context.Background(), full, patcher)
	if err != nil {
		t.Fatalf("Rehydrate: %v", err)
	}
	if patcher.calls != 2 {
		t.Fatalf("expected 2 patch applications after the snapshot, got %d", patcher.calls)
	}
	if string(state.Doc) != `{"n":"snap","after":true,"again":true}` {
		t.Fatalf("unexpected doc %s", state.Doc)
	}
	if state.Head.Hash != s.head || state.Deleted {
		t.Fatalf("unexpected head %+v", state)
	}

	replayPatcher := &countingPatcher{inner: jsonpatch.Patcher{}}
	replayed, err := chain.Replay(context.Background(), full, replayPatcher)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if replayPatcher.calls != 22 {
		t.Fatalf("Replay must apply every patch, got %d", replayPatcher.calls)
	}
	if string(replayed.Doc) != string(state.Doc) {
		t.Fatalf("Replay and Rehydrate disagree: %s vs %s", replayed.Doc, state.Doc)
	}
}

// TestRehydrateTombstones checks the tombstone rules of Rehydrate: a deleted
// head is Deleted with no document, a put after a delete reads again, and a
// patch on a tombstone is ErrPatchAfterDelete.
func TestRehydrateTombstones(t *testing.T) {
	ctx := context.Background()

	deleted := newTestStream(t)
	deleted.put(`{"a":1}`)
	deleted.del()
	st, err := chain.Rehydrate(ctx, mustChain(t, deleted), appendPatcher{})
	if err != nil || !st.Deleted || st.Doc != nil {
		t.Fatalf("deleted head: state=%+v err=%v", st, err)
	}

	// A document re-created after a delete is readable again.
	recreated := newTestStream(t)
	recreated.put(`{"a":1}`)
	recreated.del()
	recreated.put(`{"a":2}`)
	st, err = chain.Rehydrate(ctx, mustChain(t, recreated), appendPatcher{})
	if err != nil || st.Deleted || string(st.Doc) != `{"a":2}` {
		t.Fatalf("recreated: state=%+v err=%v", st, err)
	}

	corrupt := newTestStream(t)
	corrupt.put(`{"a":1}`)
	corrupt.del()
	corrupt.patch(`x`)
	if _, err := chain.Rehydrate(ctx, mustChain(t, corrupt), appendPatcher{}); !errors.Is(err, chain.ErrPatchAfterDelete) {
		t.Fatalf("expected ErrPatchAfterDelete, got %v", err)
	}
}

// TestRehydrateErrors checks which error errors.Is matches for each chain
// Rehydrate cannot turn into a document: a patch or a merge patch without a
// base, no patcher, a merge without payload, an unknown operation, a failing
// patcher, an empty chain.
func TestRehydrateErrors(t *testing.T) {
	ctx := context.Background()
	entry := func(hash string, tx domain.Transaction) chain.Entry { return chain.Entry{Hash: hash, Tx: tx} }
	patch := domain.Transaction{Op: domain.TxOpPatch, Patch: []byte("p")}
	mergePatch := domain.Transaction{Op: domain.TxOpMerge, Patch: []byte("p")}
	put := domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte("d")}

	cases := []struct {
		name    string
		chain   []chain.Entry
		patcher chain.Patcher
		want    error
	}{
		{"patch without base", []chain.Entry{entry("h1", patch)}, appendPatcher{}, chain.ErrPatchWithoutBase},
		{"merge patch without base", []chain.Entry{entry("h1", mergePatch)}, appendPatcher{}, chain.ErrMergeWithoutBase},
		{"patcher required", []chain.Entry{entry("h2", patch), entry("h1", put)}, nil, chain.ErrPatcherRequired},
		{"empty merge", []chain.Entry{entry("h2", domain.Transaction{Op: domain.TxOpMerge}), entry("h1", put)}, appendPatcher{}, domain.ErrMissingPayload},
		{"unknown op", []chain.Entry{entry("h2", domain.Transaction{Op: domain.TxOpUnknown}), entry("h1", put)}, appendPatcher{}, domain.ErrInvalidOp},
		{"patch failure", []chain.Entry{entry("h2", patch), entry("h1", put)}, fakes.Patcher{Err: errBoom}, errBoom},
		{"empty chain", nil, appendPatcher{}, chain.ErrNoTxs},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := chain.Rehydrate(ctx, tc.chain, tc.patcher); !errors.Is(err, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, err)
			}
		})
	}
}

// TestReplayDetectsFailureHiddenBySnapshot checks that a patch that cannot
// apply but lies under a snapshot is ignored by Rehydrate and reported by
// Replay: reads stay available, and a deep verify still finds the damage.
func TestReplayDetectsFailureHiddenBySnapshot(t *testing.T) {
	s := newTestStream(t)
	s.put(`{"a":1}`)
	s.patch(`[{"op":"remove","path":"/missing"}]`) // cannot apply
	s.snapshot(`{"a":2}`)

	full := mustChain(t, s)
	if _, err := chain.Rehydrate(context.Background(), full, jsonpatch.Patcher{}); err != nil {
		t.Fatalf("Rehydrate must not evaluate history hidden by the snapshot: %v", err)
	}
	if _, err := chain.Replay(context.Background(), full, jsonpatch.Patcher{}); err == nil {
		t.Fatal("Replay must report the broken patch")
	}
}

// mustChain returns the whole chain of s from its head, linked by a full
// index; it fails the test t when the chain does not link.
//
// Time: O(n·b) | Space: O(n·b), where n is the number of blobs of s and b
// their size.
func mustChain(t *testing.T, s *testStream) []chain.Entry {
	t.Helper()
	full, err := indexOf(t, s, chain.IndexOptions{}).Chain(s.head)
	if err != nil {
		t.Fatalf("Chain: %v", err)
	}
	return full
}

// TestFollowStopsAtNewestSnapshot checks that a lazy Load reads only the
// chain down to the newest snapshot (3 of 54 blobs), and reads neither HEAD
// nor the whole stream.
func TestFollowStopsAtNewestSnapshot(t *testing.T) {
	s := newTestStream(t)
	s.put(`{"a":0}`)
	for i := 0; i < 50; i++ {
		s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	}
	snap := s.snapshot(`{"a":1}`)
	s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	s.patch(`[{"op":"replace","path":"/a","value":3}]`)

	src := sourceFor(s)
	entries, err := chain.Load(context.Background(), src, streamTestPath, dec, chain.LoadOptions{})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(entries) != 3 || entries[2].Hash != snap.hash {
		t.Fatalf("expected 3 entries ending at the snapshot, got %v", hashes(entries))
	}
	if src.visits != 3 || src.allCalls != 0 || src.headCalls != 0 {
		t.Fatalf("lazy load read too much: visits=%d all=%d head=%d", src.visits, src.allCalls, src.headCalls)
	}
}

// TestFollowLinksOutOfOrderNames checks that a walk that delivers a parent
// before its child (names out of order, as clock skew between writers can
// make them) still links the chain lazily, without a full load.
func TestFollowLinksOutOfOrderNames(t *testing.T) {
	s := newTestStream(t)
	b1 := s.put(`{"a":0}`)
	b2 := s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	b3 := s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	b4 := s.patch(`[{"op":"replace","path":"/a","value":3}]`)

	// b2 sorts before b3 (writer clock skew): head first, then b2, b3, b1.
	src := &memSource{walk: []testBlob{b4, b2, b3, b1}, all: s.blobs, head: s.head}
	entries, err := chain.Load(context.Background(), src, streamTestPath, dec, chain.LoadOptions{})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !equalStrings(hashes(entries), []string{b4.hash, b3.hash, b2.hash, b1.hash}) {
		t.Fatalf("unexpected chain %v", hashes(entries))
	}
	if src.allCalls != 0 {
		t.Fatal("a local reordering must not force a full load")
	}
}

// TestFollowSkipsOrphans checks that blobs the walk delivers off the chain
// (a transaction of another stream, junk that would not decode) are passed
// over without an error and without a full load.
func TestFollowSkipsOrphans(t *testing.T) {
	s := newTestStream(t)
	b1 := s.put(`{"a":0}`)
	b2 := s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	orphan := newTestStream(t)
	o1 := orphan.put(`{"other":true}`)

	src := &memSource{walk: []testBlob{b2, o1, {path: "tx/junk.txpb", data: []byte("junk")}, b1}, all: s.blobs, head: s.head}
	entries, err := chain.Load(context.Background(), src, streamTestPath, dec, chain.LoadOptions{})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !equalStrings(hashes(entries), []string{b2.hash, b1.hash}) || src.allCalls != 0 {
		t.Fatalf("unexpected chain %v (all=%d)", hashes(entries), src.allCalls)
	}
}

// TestLoadFallsBackWhenParentIsNeverVisited checks that a walk that never
// delivers a parent ends unresolved, and that Load then reads HEAD and the
// whole stream once and returns the full chain.
func TestLoadFallsBackWhenParentIsNeverVisited(t *testing.T) {
	s := newTestStream(t)
	b1 := s.put(`{"a":0}`)
	b2 := s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	b3 := s.patch(`[{"op":"replace","path":"/a","value":2}]`)

	// The walker never delivers b2 (it sorts newer than the head): the lazy
	// walk cannot prove the chain and Load must read everything.
	src := &memSource{walk: []testBlob{b3, b1}, all: s.blobs, head: s.head}
	entries, err := chain.Load(context.Background(), src, streamTestPath, dec, chain.LoadOptions{})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !equalStrings(hashes(entries), []string{b3.hash, b2.hash, b1.hash}) {
		t.Fatalf("unexpected chain %v", hashes(entries))
	}
	if src.allCalls != 1 || src.headCalls != 1 {
		t.Fatalf("expected a full load, all=%d head=%d", src.allCalls, src.headCalls)
	}
}

// TestLoadWithExpectedHead checks that LoadOptions.Head loads the chain of
// that head, not of the newer one the walk starts at: a writer reads the
// chain of the head it is about to replace.
func TestLoadWithExpectedHead(t *testing.T) {
	s := newTestStream(t)
	b1 := s.put(`{"a":0}`)
	b2 := s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	expected := s.head
	b3 := s.patch(`[{"op":"replace","path":"/a","value":2}]`) // written after the caller read the head

	src := &memSource{walk: []testBlob{b3, b2, b1}, all: s.blobs, head: s.head}
	entries, err := chain.Load(context.Background(), src, streamTestPath, dec, chain.LoadOptions{Head: expected})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !equalStrings(hashes(entries), []string{b2.hash, b1.hash}) || src.allCalls != 0 {
		t.Fatalf("expected the chain of the requested head, got %v (all=%d)", hashes(entries), src.allCalls)
	}
}

// TestLoadUnsupportedWalkReadsEverything checks that a source that cannot
// walk is read in full, once.
func TestLoadUnsupportedWalkReadsEverything(t *testing.T) {
	s := newTestStream(t)
	s.put(`{"a":0}`)
	s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	src := sourceFor(s)
	src.noWalk = true

	entries, err := chain.Load(context.Background(), src, streamTestPath, dec, chain.LoadOptions{})
	if err != nil || len(entries) != 2 || src.allCalls != 1 {
		t.Fatalf("entries=%v err=%v all=%d", hashes(entries), err, src.allCalls)
	}
}

// TestLoadErrors checks the errors of Load: no HEAD is ErrStreamNotFound, a
// HEAD without files is ErrNoTxs, a walk error comes back as it is, and a
// linked blob that does not decode is ErrDecode.
func TestLoadErrors(t *testing.T) {
	ctx := context.Background()
	if _, err := chain.Load(ctx, &memSource{noWalk: true}, streamTestPath, dec, chain.LoadOptions{}); !errors.Is(err, chain.ErrStreamNotFound) {
		t.Fatalf("expected ErrStreamNotFound, got %v", err)
	}
	if _, err := chain.Load(ctx, &memSource{noWalk: true, head: "abc"}, streamTestPath, dec, chain.LoadOptions{}); !errors.Is(err, chain.ErrNoTxs) {
		t.Fatalf("expected ErrNoTxs, got %v", err)
	}
	if _, err := chain.Load(ctx, &memSource{walkErr: errBoom}, streamTestPath, dec, chain.LoadOptions{}); !errors.Is(err, errBoom) {
		t.Fatalf("walk errors must propagate, got %v", err)
	}

	// A linked blob that cannot be decoded is an error on both paths.
	s := newTestStream(t)
	s.put(`{"a":0}`)
	garbage := testBlob{path: "tx/9_put.txpb", data: []byte{0xff, 0xff}}
	garbage.hash = domain.TxHash(garbage.data)
	src := &memSource{walk: []testBlob{garbage}}
	if _, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{}); !errors.Is(err, chain.ErrDecode) {
		t.Fatalf("expected ErrDecode, got %v", err)
	}
}

// TestLoadUntilLimitsTheChain checks that LoadOptions.Until ends the chain at
// its fourth entry on both paths, and that the lazy one stops reading there
// (4 visits).
func TestLoadUntilLimitsTheChain(t *testing.T) {
	s := newTestStream(t)
	s.put(`{"a":0}`)
	for i := 0; i < 10; i++ {
		s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	}
	limit := func(entries []chain.Entry) bool { return len(entries) >= 4 }

	lazy := sourceFor(s)
	got, err := chain.Load(context.Background(), lazy, streamTestPath, dec, chain.LoadOptions{Until: limit})
	if err != nil || len(got) != 4 || lazy.visits != 4 {
		t.Fatalf("lazy: entries=%d visits=%d err=%v", len(got), lazy.visits, err)
	}

	full := sourceFor(s)
	full.noWalk = true
	gotFull, err := chain.Load(context.Background(), full, streamTestPath, dec, chain.LoadOptions{Until: limit})
	if err != nil || !equalStrings(hashes(got), hashes(gotFull)) {
		t.Fatalf("full path disagrees: %v vs %v (%v)", hashes(got), hashes(gotFull), err)
	}
}

// TestLoadAgreesWithFullIndexUnderAnyOrder delivers the blobs of random
// streams (with orphans) in random orders and checks the lazy result always
// equals the chain the full index builds, trimmed at the newest base. The
// generator has a fixed seed, so every run draws the same 200 rounds.
func TestLoadAgreesWithFullIndexUnderAnyOrder(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 11))
	for round := 0; round < 200; round++ {
		s := newTestStream(t)
		s.put(`{"a":0}`)
		n := 1 + rng.IntN(15)
		for i := 0; i < n; i++ {
			switch rng.IntN(6) {
			case 0:
				s.snapshot(`{"a":"snap"}`)
			case 1:
				s.put(`{"a":"put"}`)
			default:
				s.patch(`[{"op":"replace","path":"/a","value":1}]`)
			}
		}
		walk := append([]testBlob{}, s.blobs...)
		walk = append(walk, newTestStream(t).put(`{"orphan":true}`))
		rng.Shuffle(len(walk), func(i, j int) { walk[i], walk[j] = walk[j], walk[i] })
		if rng.IntN(3) == 0 {
			// A walker that misses a file (e.g. it sorts newer than the start)
			// must only cost a fallback, never a different answer.
			drop := rng.IntN(len(walk))
			walk = append(walk[:drop], walk[drop+1:]...)
		}

		src := &memSource{walk: walk, all: s.blobs, head: s.head}
		got, err := chain.Load(context.Background(), src, streamTestPath, dec, chain.LoadOptions{Head: s.head})
		if err != nil {
			t.Fatalf("round %d: Load: %v", round, err)
		}
		want := chain.Trim(mustChain(t, s), chain.StopAtSelfContained)
		if !equalStrings(hashes(got), hashes(want)) {
			t.Fatalf("round %d: lazy %v != full %v", round, hashes(got), hashes(want))
		}
	}
}

// TestIsSelfContained checks which transactions end a replay
// (IsSelfContained: a PUT or a MERGE with a snapshot, a DELETE) and which
// carry a whole document (IsSnapshot).
func TestIsSelfContained(t *testing.T) {
	cases := []struct {
		tx   domain.Transaction
		want bool
		snap bool
	}{
		{domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte("{}")}, true, true},
		{domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte("{}")}, true, true},
		{domain.Transaction{Op: domain.TxOpMerge, Patch: []byte("[]")}, false, false},
		{domain.Transaction{Op: domain.TxOpPatch, Patch: []byte("[]")}, false, false},
		{domain.Transaction{Op: domain.TxOpDelete}, true, false},
	}
	for _, tc := range cases {
		if got := chain.IsSelfContained(tc.tx); got != tc.want {
			t.Fatalf("IsSelfContained(%v) = %v", tc.tx.Op, got)
		}
		if got := chain.IsSnapshot(tc.tx); got != tc.snap {
			t.Fatalf("IsSnapshot(%v) = %v", tc.tx.Op, got)
		}
	}
}
