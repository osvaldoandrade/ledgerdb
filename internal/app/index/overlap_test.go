package index

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The tests of this file run syncs that overlap, or follow one that was
// interrupted, on the logged fakes of the characterization tests: the store
// is the in-memory one, whose SetState fails when the committed state is
// not the expected one, the patcher marks every application ("patched(doc,
// patch)"), so a patch applied twice shows in the row, and the canonicalizer
// marks what it saw ("canon(...)").

// overlapRow returns the payload of the committed row of users/docID in the
// fixture's store, "" when there is none.
func overlapRow(f *charFixture, docID string) string {
	return string(f.store.collections["users"][docID].Payload)
}

// overlapCount returns how many entries of the fixture's log start with
// prefix.
func overlapCount(f *charFixture, prefix string) int {
	n := 0
	for _, entry := range f.log.entries {
		if strings.HasPrefix(entry, prefix) {
			n++
		}
	}
	return n
}

// TestOverlappingHistorySyncsApplyEachCommitOnce runs two history syncs
// that both read the sidecar at c0, with one commit to replay, a patch: the
// second sync runs to its end while the first is listing its commits, as a
// manual sync does under a watch. The first then applies the same patch in
// its transaction, finds that the state is no longer c0, rolls back and
// starts again from c1, where nothing is left. The row holds the patch
// once; before the state was a precondition it held it twice (the review's
// probe read {"n":[1,2,2]} for [1,2]).
func TestOverlappingHistorySyncsApplyEachCommitOnce(t *testing.T) {
	f := newCharFixture(t)
	f.store.state = State{LastCommit: "c0"}
	f.store.collections["users"] = map[string]DocRecord{"u1": {DocID: "u1", Payload: []byte(`{"n":[1]}`)}}
	f.commit("c1", charPatch("tx1", 1, "users", "u1", "append 2"))

	var other SyncResult
	overlapped := false
	f.source.list = func(since string) ([]string, error) {
		if since != "c0" {
			return nil, nil
		}
		if !overlapped {
			overlapped = true
			var err error
			if other, err = f.service.Sync(context.Background(), SyncOptions{}); err != nil {
				t.Errorf("the sync that overlaps: %v", err)
			}
		}
		return []string{"c1"}, nil
	}

	result, err := f.service.Sync(context.Background(), SyncOptions{})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	const once = `canon(patched({"n":[1]},append 2))`
	if got := overlapRow(f, "u1"); got != once {
		t.Fatalf("row of u1 = %s, want the patch applied once: %s", got, once)
	}
	if want := (SyncResult{Commits: 1, TxsApplied: 1, DocsUpserted: 1, Collections: 1, LastCommit: "c1", Batches: 1}); other != want {
		t.Errorf("the sync that committed first = %+v, want %+v", other, want)
	}
	// The sync that lost applied nothing: it met the collection, in the
	// transaction it rolled back, and ends at the commit the other recorded.
	if want := (SyncResult{Collections: 1, LastCommit: "c1"}); result != want {
		t.Errorf("the sync that lost = %+v, want %+v", result, want)
	}
	if f.store.state != (State{LastCommit: "c1"}) || f.store.commits != 1 || f.store.rollbacks != 1 {
		t.Errorf("state = %+v, commits = %d, rollbacks = %d; want c1, one commit and one rollback", f.store.state, f.store.commits, f.store.rollbacks)
	}
	if n := overlapCount(f, "store.GetState"); n != 3 {
		t.Errorf("the state was read %d times, want 3: once by each sync and once more by the one that lost", n)
	}
}

// TestHistorySyncAfterInterruptedStateSyncAppliesNothingTwice interrupts a
// state sync of two documents after its first transaction, then runs a
// history sync, as a user does who switches modes after a failure. The
// state sync left the first document at the head; had it left c0 recorded,
// the history sync would list the commits after c0 and apply the patch of
// that document to a row that already holds it. It recorded no commit, only
// the state tree it diffed from, so the history sync replays every commit
// and each row holds its patch once.
func TestHistorySyncAfterInterruptedStateSyncAppliesNothingTwice(t *testing.T) {
	f := newCharFixture(t)
	boom := errors.New("interrupted")
	f.commit("c0", charPut("tx1", 1, "users", "u1", `{"n":[1]}`), charPut("tx2", 2, "users", "u2", `{"n":[7]}`))
	f.commit("c1", charPatch("tx3", 3, "users", "u1", "append 2"), charPatch("tx4", 4, "users", "u2", "append 8"))
	f.source.list = func(since string) ([]string, error) {
		return map[string][]string{"": {"c0", "c1"}, "c0": {"c1"}}[since], nil
	}
	if _, err := f.service.Sync(context.Background(), SyncOptions{BatchCommits: 1}); err != nil {
		t.Fatalf("history sync to c1: %v", err)
	}
	clean := map[string]string{"u1": overlapRow(f, "u1"), "u2": overlapRow(f, "u2")}
	if clean["u1"] != `canon(patched(canon({"n":[1]}),append 2))` {
		t.Fatalf("row of u1 after a clean replay = %s", clean["u1"])
	}

	// The same repository, a sidecar at c0 again, and a state sync that
	// stops after the first of its two transactions.
	f.store.state = State{LastCommit: "c0", LastStateTree: "s0"}
	f.store.collections["users"] = map[string]DocRecord{
		"u1": {DocID: "u1", Payload: []byte(`canon({"n":[1]})`)}, "u2": {DocID: "u2", Payload: []byte(`canon({"n":[7]})`)},
	}
	head := charBlobs(f.decoder, charPut("state1", 3, "users", "u1", `{"n":[1,2]}`))
	f.source.state = func(_ int, _ State, fn StateBatchFunc) (StateTxsResult, error) {
		if err := fn(StateBatch{HeadHash: "c1", StateHash: "s1", Txs: head}); err != nil {
			return StateTxsResult{}, err
		}
		return StateTxsResult{}, boom
	}
	if _, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState}); err != boom {
		t.Fatalf("state sync = %v, want the interruption", err)
	}
	if f.store.state != (State{LastStateTree: "s0"}) {
		t.Fatalf("state after the interruption = %+v, want the state tree diffed from and no commit", f.store.state)
	}

	f.log.entries = nil
	result, err := f.service.Sync(context.Background(), SyncOptions{BatchCommits: 1})
	if err != nil {
		t.Fatalf("history sync after the interruption: %v", err)
	}
	if !slices.Contains(f.log.entries, `source.ListCommitHashes since=""`) {
		t.Errorf("the history sync did not replay from the first commit:\n%s", strings.Join(f.log.entries, "\n"))
	}
	for id, want := range clean {
		if got := overlapRow(f, id); got != want {
			t.Errorf("row of %s = %s, want that of a clean replay: %s", id, got, want)
		}
	}
	if result.Commits != 2 || result.TxsApplied != 4 || f.store.state != (State{LastCommit: "c1"}) {
		t.Errorf("result = %+v, state = %+v; want the two commits replayed and c1 recorded", result, f.store.state)
	}
}

// TestOverlappingStateSyncsApplyOneSnapshot runs two state syncs that both
// read the sidecar at c0: the second runs to its end while the source of
// the first resolves its snapshot. The transaction of the first finds the
// state moved and is rolled back, and its second pass finds the sidecar at
// the head.
func TestOverlappingStateSyncsApplyOneSnapshot(t *testing.T) {
	f := newCharFixture(t)
	f.store.state = State{LastCommit: "c0", LastStateTree: "s0"}
	blobs := charBlobs(f.decoder, charPut("state1", 1, "users", "u1", `{}`))
	overlapped := false
	f.source.state = func(_ int, indexed State, fn StateBatchFunc) (StateTxsResult, error) {
		snapshot := StateTxsResult{HeadHash: "c1", StateHash: "s1"}
		if !overlapped {
			overlapped = true
			if _, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState}); err != nil {
				t.Errorf("the sync that overlaps: %v", err)
			}
		}
		batch := StateBatch{HeadHash: "c1", StateHash: "s1", Last: true}
		if indexed.LastStateTree != "s1" {
			batch.Txs = blobs
		}
		return snapshot, fn(batch)
	}

	result, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if want := (SyncResult{Collections: 1, LastCommit: "c1"}); result != want {
		t.Errorf("the sync that lost = %+v, want %+v", result, want)
	}
	if f.store.state != (State{LastCommit: "c1", LastStateTree: "s1"}) || f.store.commits != 1 || f.store.rollbacks != 1 {
		t.Errorf("state = %+v, commits = %d, rollbacks = %d; want the head, one commit and one rollback", f.store.state, f.store.commits, f.store.rollbacks)
	}
}

// TestStateSyncThatLostAfterCommittingDiffsAgainFromItsBase lets a state
// sync commit the first of its two transactions, then lets another writer
// take the sidecar to a newer head before the second: the row the sync
// wrote is then older than the state recorded. Its second transaction
// fails, and its next pass diffs from the state tree it started from, not
// from the one now recorded, so the document it wrote from the older head
// is written again from the newer one.
func TestStateSyncThatLostAfterCommittingDiffsAgainFromItsBase(t *testing.T) {
	f := newCharFixture(t)
	f.store.state = State{LastCommit: "c0", LastStateTree: "s0"}
	older := charBlobs(f.decoder, charPut("old1", 1, "users", "u1", `"u1 at c1"`), charPut("old2", 2, "users", "u2", `"u2 at c1"`))
	newer := charBlobs(f.decoder, charPut("new1", 3, "users", "u1", `"u1 at c2"`), charPut("new2", 4, "users", "u2", `"u2 at c2"`))
	f.source.state = func(call int, indexed State, fn StateBatchFunc) (StateTxsResult, error) {
		if call == 1 {
			snapshot := StateTxsResult{HeadHash: "c1", StateHash: "s1"}
			if err := fn(StateBatch{HeadHash: "c1", StateHash: "s1", Txs: older[:1]}); err != nil {
				return snapshot, err
			}
			// Another sync finishes at c2, where u1 changed again, between
			// the two transactions.
			f.store.state = State{LastCommit: "c2", LastStateTree: "s2"}
			f.store.collections["users"]["u1"] = DocRecord{DocID: "u1", Payload: []byte(`canon("u1 at c2")`)}
			return snapshot, fn(StateBatch{HeadHash: "c1", StateHash: "s1", Txs: older[1:], Last: true})
		}
		snapshot := StateTxsResult{HeadHash: "c2", StateHash: "s2"}
		batch := StateBatch{HeadHash: "c2", StateHash: "s2", Last: true}
		if indexed.LastStateTree == "s0" {
			batch.Txs = newer // what changed since s0; nothing changed since s2
		}
		return snapshot, fn(batch)
	}

	result, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got := overlapCount(f, `source.StateTxsSince indexed=""/"s0"`); got != 1 {
		t.Errorf("the second pass did not diff from the tree the sync started from:\n%s", strings.Join(f.log.entries, "\n"))
	}
	for id, want := range map[string]string{"u1": `canon("u1 at c2")`, "u2": `canon("u2 at c2")`} {
		if got := overlapRow(f, id); got != want {
			t.Errorf("row of %s = %s, want %s", id, got, want)
		}
	}
	if f.store.state != (State{LastCommit: "c2", LastStateTree: "s2"}) {
		t.Errorf("state = %+v, want the newer head", f.store.state)
	}
	if want := (SyncResult{Commits: 0, TxsApplied: 3, DocsUpserted: 3, Collections: 1, LastCommit: "c2", Batches: 2}); result != want {
		t.Errorf("result = %+v, want %+v", result, want)
	}
}

// TestSyncReadsSpecsAgainAfterALostTransaction checks what a pass that
// follows a lost transaction asks: the transaction that asked the store for
// the duplicates of the collection was rolled back, so the next pass reads
// the specs and asks for a full refresh again, naming the state it then
// read.
func TestSyncReadsSpecsAgainAfterALostTransaction(t *testing.T) {
	f := newCharFixture(t)
	f.build(Options{IndexSpecs: f.specs})
	f.specs.specs["users"] = []domain.IndexSpec{{Name: "by_email", Fields: []string{"email"}, Unique: true}}
	f.store.state = State{LastCommit: "c0"}
	f.commit("c1", charPut("tx1", 1, "users", "u1", `{"email":"a"}`))
	f.commit("c2", charPut("tx2", 2, "users", "u2", `{"email":"a"}`))
	f.source.list = func(since string) ([]string, error) {
		if since == "c0" {
			// Another sync applies c1 while this one lists from c0.
			f.store.state = State{LastCommit: "c1"}
			f.store.collections["users"] = map[string]DocRecord{"u1": {DocID: "u1", Payload: []byte(`{"email":"a"}`)}}
			return []string{"c1", "c2"}, nil
		}
		return []string{"c2"}, nil
	}

	result, err := f.service.Sync(context.Background(), SyncOptions{BatchCommits: 2})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if reads, fulls := overlapCount(f, "specs.ReadCollectionIndexes users"), overlapCount(f, "tx.RefreshUniqueViolations users [by_email(unique)] full"); reads != 2 || fulls != 2 {
		t.Errorf("the specs were read %d times and the duplicates asked for in full %d times, want 2 and 2:\n%s", reads, fulls, strings.Join(f.log.entries, "\n"))
	}
	if want := (SyncResult{Commits: 1, TxsApplied: 1, DocsUpserted: 1, Collections: 1, LastCommit: "c2", Batches: 1}); result != want {
		t.Errorf("result = %+v, want %+v", result, want)
	}
}

// TestSyncGivesUpWhenTheStateKeepsMoving checks the bound of the passes: a
// sidecar whose state another writer moves under every pass ends the sync
// with ErrStateChanged after syncAttempts of them, each rolled back, with
// nothing applied, and the observer hears the reason "other".
func TestSyncGivesUpWhenTheStateKeepsMoving(t *testing.T) {
	for _, mode := range []Mode{ModeHistory, ModeState} {
		t.Run(string(mode), func(t *testing.T) {
			f := newCharFixture(t)
			f.store.state = State{LastCommit: "c0", LastStateTree: "s0"}
			f.commit("c1", charPut("tx1", 1, "users", "u1", `{}`))
			moves := 0
			move := func() {
				moves++
				f.store.state = State{LastCommit: "moved", LastStateTree: strings.Repeat("x", moves)}
			}
			f.source.list = func(string) ([]string, error) {
				move()
				return []string{"c1"}, nil
			}
			f.source.state = func(_ int, _ State, fn StateBatchFunc) (StateTxsResult, error) {
				move()
				snapshot := StateTxsResult{HeadHash: "c1", StateHash: "s1"}
				return snapshot, fn(StateBatch{HeadHash: "c1", StateHash: "s1", Txs: f.source.txs["c1"], Last: true})
			}

			result, err := f.service.Sync(context.Background(), SyncOptions{Mode: mode})
			if !errors.Is(err, ErrStateChanged) {
				t.Fatalf("Sync = %+v, %v; want ErrStateChanged", result, err)
			}
			if moves != syncAttempts || f.store.rollbacks != syncAttempts || f.store.commits != 0 || result.TxsApplied != 0 {
				t.Errorf("passes = %d, rollbacks = %d, commits = %d, result = %+v; want %d passes, all rolled back", moves, f.store.rollbacks, f.store.commits, result, syncAttempts)
			}
			if len(f.store.collections["users"]) != 0 {
				t.Errorf("a sync that gave up left rows: %+v", f.store.collections["users"])
			}
			if !slices.Contains(f.log.entries, `observer.OnSyncError "" "other"`) {
				t.Errorf("the observer did not hear the failure as \"other\":\n%s", strings.Join(f.log.entries, "\n"))
			}
		})
	}
}
