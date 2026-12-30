package doc

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/memstore"
)

// Tests of the lazy reads: a get, a patch, a revert and a log page over a
// store that walks read only the transactions they need, fall back to the
// whole stream when the walk cannot link the chain, and answer as the full
// read does (plainStore, whose walk visits nothing). The memstore.Store counts
// what each one reads.

// newGet returns a GetService over store with the production codecs, in the
// sharded layout.
func newGet(store ReadStore) *GetService {
	return NewGetService("repo", Ports{Read: store}, chain.Codecs{Decoder: realDecoder, Hasher: realHasher, Patcher: realPatcher}, domain.StreamLayoutSharded)
}

// seedLongStream writes a PUT, `before` patches, a MERGE snapshot and `after`
// patches. There is no state entry, so reads must rebuild from the stream.
// It fails the test t when a transaction does not encode.
//
// Time: O(n) | Space: O(n), where n is before+after, the number of
// transactions written.
func seedLongStream(t *testing.T, store *memstore.Store, docID string, before, after int) *memstore.Writer {
	t.Helper()
	w := memstore.NewWriter(t, store, docID)
	w.Put(`{"n":0}`)
	for i := 1; i <= before; i++ {
		w.Patch(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))
	}
	w.Snapshot(fmt.Sprintf(`{"n":%d,"snap":true}`, before))
	for i := 1; i <= after; i++ {
		w.Patch(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, before+i))
	}
	return w
}

// TestGetLazyReadsOnlyUpToNewestSnapshot checks that a get without a state
// entry reads only the stream down to its newest snapshot (6 of 47 blobs,
// through the walk, no full load), and that the full read (plainStore,
// whose walk visits nothing) returns the same document, hash and id. This
// is what lets `maintenance snapshot` bound the cost of a read.
func TestGetLazyReadsOnlyUpToNewestSnapshot(t *testing.T) {
	store := memstore.New()
	seedLongStream(t, store, "doc", 40, 5)

	result, err := newGet(store).Get(context.Background(), "users", "doc")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(result.Payload) != `{"n":45,"snap":true}` {
		t.Fatalf("unexpected payload %s", result.Payload)
	}
	if store.WalkVisits != 6 || store.FullLoads != 0 {
		t.Fatalf("expected 6 blobs read lazily and no full load, got visits=%d full=%d", store.WalkVisits, store.FullLoads)
	}
	if result.Op != domain.TxOpPatch || result.TxHash == "" || result.TxID == "" {
		t.Fatalf("unexpected head metadata %+v", result)
	}

	// The full path (plainStore: its walk visits nothing) returns the same
	// answer.
	full, err := newGet(plainStore{store}).Get(context.Background(), "users", "doc")
	if err != nil {
		t.Fatalf("Get (full): %v", err)
	}
	if string(full.Payload) != string(result.Payload) || full.TxHash != result.TxHash || full.TxID != result.TxID {
		t.Fatalf("lazy and full reads disagree: %+v vs %+v", result, full)
	}
}

// TestGetFallsBackWhenWalkCannotLinkTheChain checks that a walk that never
// delivers a parent (hidden here, as a file whose name sorts out of place
// would be) is not an error: the get reads the whole stream once and
// returns the right document.
func TestGetFallsBackWhenWalkCannotLinkTheChain(t *testing.T) {
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	w.Put(`{"n":0}`)
	parent, _ := w.Patch(`[{"op":"replace","path":"/n","value":1}]`)
	w.Patch(`[{"op":"replace","path":"/n","value":2}]`)
	store.Hide = map[string]bool{parent: true}

	result, err := newGet(store).Get(context.Background(), "users", "doc")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(result.Payload) != `{"n":2}` || store.FullLoads != 1 {
		t.Fatalf("expected a correct answer from the full load, got %s (full=%d)", result.Payload, store.FullLoads)
	}
}

// TestGetReadsDocumentRecreatedAfterDelete checks that a document put again
// after a delete reads as the new document, lazily and fully: a tombstone
// ends the history a replay needs, it does not hide what came after it.
func TestGetReadsDocumentRecreatedAfterDelete(t *testing.T) {
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	w.Put(`{"v":1}`)
	w.Del()
	w.Put(`{"v":2}`)

	for name, reader := range map[string]ReadStore{"lazy": store, "full": plainStore{store}} {
		result, err := newGet(reader).Get(context.Background(), "users", "doc")
		if err != nil {
			t.Fatalf("%s: a document put again after a delete must be readable: %v", name, err)
		}
		if string(result.Payload) != `{"v":2}` {
			t.Fatalf("%s: unexpected payload %s", name, result.Payload)
		}
	}
}

// TestGetDeletedAndCorruptChains checks the errors of a replay: a tombstone
// at the head, and a patch on top of one, are ErrDocDeleted; a chain that
// starts with a patch is ErrPatchUnsupported; a document without a stream is
// domain.ErrDocNotFound on both read paths.
func TestGetDeletedAndCorruptChains(t *testing.T) {
	deleted := memstore.New()
	w := memstore.NewWriter(t, deleted, "doc")
	w.Put(`{"v":1}`)
	w.Del()
	if _, err := newGet(deleted).Get(context.Background(), "users", "doc"); !errors.Is(err, ErrDocDeleted) {
		t.Fatalf("expected ErrDocDeleted, got %v", err)
	}

	// A patch on a tombstone keeps the historical answer (deleted).
	patched := memstore.New()
	w = memstore.NewWriter(t, patched, "doc")
	w.Put(`{"v":1}`)
	w.Del()
	w.Patch(`[{"op":"add","path":"/v","value":2}]`)
	if _, err := newGet(patched).Get(context.Background(), "users", "doc"); !errors.Is(err, ErrDocDeleted) {
		t.Fatalf("expected ErrDocDeleted, got %v", err)
	}

	// A chain that starts with a patch cannot be replayed.
	baseless := memstore.New()
	w = memstore.NewWriter(t, baseless, "doc")
	w.Patch(`[{"op":"add","path":"/v","value":2}]`)
	if _, err := newGet(baseless).Get(context.Background(), "users", "doc"); !errors.Is(err, ErrPatchUnsupported) {
		t.Fatalf("expected ErrPatchUnsupported, got %v", err)
	}

	if _, err := newGet(memstore.New()).Get(context.Background(), "users", "missing"); !errors.Is(err, domain.ErrDocNotFound) {
		t.Fatalf("expected ErrDocNotFound, got %v", err)
	}
	if _, err := newGet(plainStore{memstore.New()}).Get(context.Background(), "users", "missing"); !errors.Is(err, domain.ErrDocNotFound) {
		t.Fatalf("full path: expected ErrDocNotFound, got %v", err)
	}
}

// newPatch returns a PatchService that reads and writes store, with the
// production codecs, newTickClock and newSeqIDs, in the sharded layout and
// append mode.
func newPatch(store *memstore.Store) *PatchService {
	return NewPatchService("repo", Ports{Read: store, Write: store},
		chain.Codecs{Canonicalizer: realCanon, Encoder: realEncoder, Decoder: realDecoder, Patcher: realPatcher, Hasher: realHasher, Clock: newTickClock(), IDs: newSeqIDs()},
		domain.StreamLayoutSharded, domain.HistoryModeAppend, Options{})
}

// TestPatchCurrentDocIsBoundedBySnapshot checks that a patch of a document
// without a state entry rebuilds its base (PatchService.currentDoc) from the
// stream down to the newest snapshot only (4 of 35 blobs, through the walk),
// stores the patched document as the state entry, and chains the new
// transaction to the head it read.
func TestPatchCurrentDocIsBoundedBySnapshot(t *testing.T) {
	store := memstore.New()
	w := seedLongStream(t, store, "doc", 30, 3)
	head, err := store.LoadStreamHead(context.Background(), w.Stream)
	if err != nil {
		t.Fatalf("head: %v", err)
	}

	if _, err := newPatch(store).Patch(context.Background(), "users", "doc", []byte(`[{"op":"add","path":"/x","value":true}]`)); err != nil {
		t.Fatalf("Patch: %v", err)
	}
	if store.WalkVisits != 4 || store.FullLoads != 0 {
		t.Fatalf("expected 4 blobs read lazily, got visits=%d full=%d", store.WalkVisits, store.FullLoads)
	}

	state := store.Streams[domain.StatePath(domain.StreamLayoutSharded, "users", "doc")]
	stateTx, err := realDecoder.Decode(state.Files[domain.TxCompactFile])
	if err != nil {
		t.Fatalf("decode state: %v", err)
	}
	if string(stateTx.Snapshot) != `{"n":33,"snap":true,"x":true}` {
		t.Fatalf("unexpected state snapshot %s", stateTx.Snapshot)
	}
	newHead, err := realDecoder.Decode(store.Streams[w.Stream].Files[store.Streams[w.Stream].Head])
	if err != nil || newHead.ParentHash != head {
		t.Fatalf("new tx must chain to the previous head: %+v (%v)", newHead, err)
	}
}

// newRevert returns a RevertService that reads through store and writes
// through write, with the production codecs, newTickClock and newSeqIDs, in
// the sharded layout and append mode. Two stores, so a test can read through a
// plainStore and still write to the memstore.Store under it.
func newRevert(store ReadStore, write WriteStore) *RevertService {
	return NewRevertService("repo", Ports{Read: store, Write: write},
		chain.Codecs{Canonicalizer: realCanon, Encoder: realEncoder, Decoder: realDecoder, Patcher: realPatcher, Hasher: realHasher, Clock: newTickClock(), IDs: newSeqIDs()},
		domain.StreamLayoutSharded, domain.HistoryModeAppend, Options{})
}

// revertedSnapshot decodes the head transaction of stream, the one a revert
// has just written; it fails the test t when that does not decode.
func revertedSnapshot(t *testing.T, store *memstore.Store, stream string) domain.Transaction {
	t.Helper()
	s := store.Streams[stream]
	tx, err := realDecoder.Decode(s.Files[s.Head])
	if err != nil {
		t.Fatalf("decode head: %v", err)
	}
	return tx
}

// TestRevertLazyReadsFromHeadToTargetBase checks that a revert to a patch
// reads only from the head down to the snapshot under its target (6 blobs,
// through the walk) and writes a PUT of the document as of the target.
func TestRevertLazyReadsFromHeadToTargetBase(t *testing.T) {
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	w.Put(`{"n":0}`)
	for i := 1; i <= 20; i++ {
		w.Patch(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))
	}
	w.Snapshot(`{"n":20,"snap":true}`)
	_, target := w.Patch(`[{"op":"replace","path":"/n","value":21}]`)
	for i := 22; i <= 25; i++ {
		w.Patch(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))
	}

	if _, err := newRevert(store, store).Revert(context.Background(), "users", "doc", RevertOptions{TxHash: target}); err != nil {
		t.Fatalf("Revert: %v", err)
	}
	// head..target (5 txs) plus the snapshot below the target.
	if store.WalkVisits != 6 || store.FullLoads != 0 {
		t.Fatalf("expected 6 lazy reads, got visits=%d full=%d", store.WalkVisits, store.FullLoads)
	}
	if tx := revertedSnapshot(t, store, w.Stream); tx.Op != domain.TxOpPut || string(tx.Snapshot) != `{"n":21,"snap":true}` {
		t.Fatalf("unexpected revert tx %+v", tx)
	}
}

// TestRevertByTxIDMatchesFullPath checks that a revert named by tx id
// restores the same document over a store that walks and over plainStore,
// whose walk visits nothing.
func TestRevertByTxIDMatchesFullPath(t *testing.T) {
	for _, mode := range []string{"lazy", "full"} {
		store := memstore.New()
		w := memstore.NewWriter(t, store, "doc")
		w.Put(`{"n":0}`)
		w.Patch(`[{"op":"replace","path":"/n","value":1}]`)
		w.Patch(`[{"op":"replace","path":"/n","value":2}]`)

		var reader ReadStore = store
		if mode == "full" {
			reader = plainStore{store}
		}
		if _, err := newRevert(reader, store).Revert(context.Background(), "users", "doc", RevertOptions{TxID: "01TX0000000000000000000002"}); err != nil {
			t.Fatalf("%s: Revert: %v", mode, err)
		}
		if tx := revertedSnapshot(t, store, w.Stream); string(tx.Snapshot) != `{"n":1}` {
			t.Fatalf("%s: unexpected revert snapshot %s", mode, tx.Snapshot)
		}
	}
}

// TestRevertOrphanTargetUsesFullLoad checks that a target off the head chain
// (an orphan tx file, as a git merge can leave) is found by one read of the
// whole stream, and that an unknown hash is ErrTxNotFound.
func TestRevertOrphanTargetUsesFullLoad(t *testing.T) {
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	w.Put(`{"n":0}`)
	w.Patch(`[{"op":"replace","path":"/n","value":1}]`)

	// An orphan tx file (e.g. left by a git merge) that is not on the head chain.
	other := memstore.NewWriter(t, memstore.New(), "doc")
	other.TS = 1_600_000_000_000_000_000
	name, orphanHash := other.Put(`{"orphan":true}`)
	store.Streams[w.Stream].Files[name] = other.Store.Streams[other.Stream].Files[name]

	if _, err := newRevert(store, store).Revert(context.Background(), "users", "doc", RevertOptions{TxHash: orphanHash}); err != nil {
		t.Fatalf("Revert: %v", err)
	}
	if store.FullLoads != 1 {
		t.Fatalf("expected the full load to resolve an orphan target, got full=%d", store.FullLoads)
	}
	if tx := revertedSnapshot(t, store, w.Stream); string(tx.Snapshot) != `{"orphan":true}` {
		t.Fatalf("unexpected revert snapshot %s", tx.Snapshot)
	}

	if _, err := newRevert(store, store).Revert(context.Background(), "users", "doc", RevertOptions{TxHash: "nope"}); !errors.Is(err, ErrTxNotFound) {
		t.Fatalf("expected ErrTxNotFound, got %v", err)
	}
}

// TestRevertToDeleteTargetDeletes checks that a revert to a tombstone
// deletes the document again instead of putting a document.
func TestRevertToDeleteTargetDeletes(t *testing.T) {
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	w.Put(`{"n":0}`)
	_, deleted := w.Del()
	w.Put(`{"n":1}`)

	if _, err := newRevert(store, store).Revert(context.Background(), "users", "doc", RevertOptions{TxHash: deleted}); err != nil {
		t.Fatalf("Revert: %v", err)
	}
	if tx := revertedSnapshot(t, store, w.Stream); tx.Op != domain.TxOpDelete {
		t.Fatalf("expected a delete tx, got %v", tx.Op)
	}
}

// TestRevertAmbiguousTxIDOnTheWalkedChain checks that a tx id two
// transactions of the walked chain carry is ErrTxReferenceAmbiguous: the
// walk must not settle for the first match.
func TestRevertAmbiguousTxIDOnTheWalkedChain(t *testing.T) {
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	w.Put(`{"n":0}`)
	w.Seq = 0 // the next tx reuses tx id ...0001
	w.Patch(`[{"op":"replace","path":"/n","value":1}]`)

	_, err := newRevert(store, store).Revert(context.Background(), "users", "doc", RevertOptions{TxID: "01TX0000000000000000000001"})
	if !errors.Is(err, ErrTxReferenceAmbiguous) {
		t.Fatalf("expected ErrTxReferenceAmbiguous, got %v", err)
	}
}

// newLog returns a LogService over store with the production codecs, in the
// sharded layout.
func newLog(store ReadStore) *LogService {
	return NewLogService("repo", Ports{Read: store}, chain.Codecs{Decoder: realDecoder, Hasher: realHasher}, domain.StreamLayoutSharded)
}

// TestLogPaginatedReadsOnePagePerCall checks that paging a log of 95
// transactions 10 at a time through a store that walks reads at most a page
// and its anchor per call (11 blobs) and never the whole stream, and that
// the pages together are the whole log.
func TestLogPaginatedReadsOnePagePerCall(t *testing.T) {
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	w.Put(`{"n":0}`)
	for i := 1; i < 95; i++ {
		w.Patch(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))
	}

	all, err := newLog(store).Log(context.Background(), "users", "doc")
	if err != nil || len(all) != 95 {
		t.Fatalf("Log: %d entries, %v", len(all), err)
	}

	var collected []LogEntry
	cursor := ""
	for page := 0; ; page++ {
		store.WalkVisits, store.FullLoads = 0, 0
		got, err := newLog(store).LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 10, Cursor: cursor})
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		// One page reads its own entries plus the anchor of the cursor.
		if store.FullLoads != 0 || store.WalkVisits > 11 {
			t.Fatalf("page %d read too much: visits=%d full=%d", page, store.WalkVisits, store.FullLoads)
		}
		collected = append(collected, got.Entries...)
		if got.NextCursor == "" {
			break
		}
		cursor = got.NextCursor
	}
	if len(collected) != len(all) {
		t.Fatalf("pages returned %d entries, want %d", len(collected), len(all))
	}
	for i := range all {
		if collected[i] != all[i] {
			t.Fatalf("entry %d differs: %+v vs %+v", i, collected[i], all[i])
		}
	}
}

// TestLogPaginatedAcceptsV1Cursor checks that a version 1 cursor, as earlier
// releases emitted it (no file name), resumes at the same entry as the
// version 2 cursor of the same page, and that both pages emit the same next
// cursor.
func TestLogPaginatedAcceptsV1Cursor(t *testing.T) {
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	w.Put(`{"n":0}`)
	for i := 1; i < 8; i++ {
		w.Patch(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))
	}
	first, err := newLog(store).LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 3})
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	last := first.Entries[len(first.Entries)-1]
	v1 := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"v":1,"ts":%d,"h":%q}`, last.Timestamp, last.TxHash)))

	fromV1, err := newLog(store).LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 3, Cursor: v1})
	if err != nil {
		t.Fatalf("v1 page: %v", err)
	}
	fromV2, err := newLog(store).LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 3, Cursor: first.NextCursor})
	if err != nil {
		t.Fatalf("v2 page: %v", err)
	}
	if len(fromV1.Entries) != 3 || fmt.Sprint(fromV1.Entries) != fmt.Sprint(fromV2.Entries) {
		t.Fatalf("v1 and v2 cursors disagree: %+v vs %+v", fromV1.Entries, fromV2.Entries)
	}
	if fromV1.NextCursor != fromV2.NextCursor {
		t.Fatalf("both pages must emit the same v2 cursor")
	}
}

// TestLogPaginatedRejectsCursorForRewrittenHistory checks that a cursor
// whose file now holds another transaction is ErrInvalidCursor: a page
// trusts the file name of its cursor only after the content hash matches,
// and the anchored hash is no longer on the head chain.
func TestLogPaginatedRejectsCursorForRewrittenHistory(t *testing.T) {
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	w.Put(`{"n":0}`)
	w.Patch(`[{"op":"replace","path":"/n","value":1}]`)
	w.Patch(`[{"op":"replace","path":"/n","value":2}]`)
	page, err := newLog(store).LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 1})
	if err != nil || page.NextCursor == "" {
		t.Fatalf("page 1: %+v %v", page, err)
	}

	// Rewrite: the anchored file now holds a different (valid) tx.
	s := store.Streams[w.Stream]
	old, err := realDecoder.Decode(s.Files[s.Head])
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	old.Patch = []byte(`[{"op":"replace","path":"/n","value":99}]`)
	rewritten, err := realEncoder.Encode(old)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	s.Files[s.Head] = rewritten
	_, err = newLog(store).LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 1, Cursor: page.NextCursor})
	if !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("expected ErrInvalidCursor, got %v", err)
	}
}

// TestLogPaginatedReportsMissingDocBeforeBadCursor checks the precedence of
// a malformed cursor: for a document that does not exist the error is
// domain.ErrDocNotFound, and only an existing one gets ErrInvalidCursor.
func TestLogPaginatedReportsMissingDocBeforeBadCursor(t *testing.T) {
	_, err := newLog(memstore.New()).LogPaginated(context.Background(), "users", "missing", LogOptions{Cursor: "!!"})
	if !errors.Is(err, domain.ErrDocNotFound) {
		t.Fatalf("expected ErrDocNotFound, got %v", err)
	}

	store := memstore.New()
	memstore.NewWriter(t, store, "doc").Put(`{"n":0}`)
	_, err = newLog(store).LogPaginated(context.Background(), "users", "doc", LogOptions{Cursor: "!!"})
	if !errors.Is(err, ErrInvalidCursor) || !strings.Contains(err.Error(), "invalid cursor") {
		t.Fatalf("expected ErrInvalidCursor, got %v", err)
	}
}

// TestLogPaginatedHugeLimit checks that a page of limit math.MaxInt resumed
// from a cursor returns the rest of the log and no cursor: a resumed walk
// links one entry more than the limit, which must not overflow.
func TestLogPaginatedHugeLimit(t *testing.T) {
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	w.Put(`{"n":0}`)
	w.Patch(`[{"op":"replace","path":"/n","value":1}]`)
	w.Patch(`[{"op":"replace","path":"/n","value":2}]`)
	first, err := newLog(store).LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 1})
	if err != nil {
		t.Fatalf("page 1: %v", err)
	}
	rest, err := newLog(store).LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: math.MaxInt, Cursor: first.NextCursor})
	if err != nil || len(rest.Entries) != 2 || rest.NextCursor != "" {
		t.Fatalf("expected the two remaining entries, got %+v (%v)", rest, err)
	}
}
