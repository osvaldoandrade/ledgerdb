package index

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// The tests of this file hold the sync to what it must do at its edges, on
// the logged fakes of the characterization tests: a recorded commit that
// was rewritten and not lost, a transaction that fails because it lost a
// race, and one that panics.

// TestHistorySyncRebuildsWhenItsCommitWasReplayed checks what
// SyncOptions.ResetReplayed allows: a history sync whose recorded commit is
// not in the history of main asks the source whether the repository still
// holds it, and rebuilds the sidecar from the first commit when it does (a
// commit the source reads, or refuses for its parents), each transaction of
// main applied once to the emptied sidecar: the patch of the commit that
// was replayed is in the row once, not twice. A commit that is gone still
// fails with the error of the listing, itself, and leaves the sidecar
// alone; so does any failure of the question. Without the option nothing is
// asked.
func TestHistorySyncRebuildsWhenItsCommitWasReplayed(t *testing.T) {
	gone := errors.New("read commit: object not found")
	rewritten := fmt.Errorf("resolve c-local: %w", ErrCommitNotFound)
	cases := []struct {
		name     string
		opts     SyncOptions
		probeErr error
		wantErr  error
		wantRow  string
		calls    []string
	}{
		{
			name:    "the repository holds the commit",
			opts:    SyncOptions{ResetReplayed: true, BatchCommits: 2},
			wantRow: `canon(patched(canon({"n":[1]}),append 2))`,
			calls: []string{"store.GetState", `source.ListCommitHashes since="c-local"`, "source.CommitTxs c-local", "store.Reset",
				`source.ListCommitHashes since=""`, "store.Begin", "source.CommitTxs c0", "source.CommitTxs c-replayed", "tx.Commit"},
		},
		{
			name:     "the commit is a merge, which the source does not replay",
			opts:     SyncOptions{ResetReplayed: true, BatchCommits: 2},
			probeErr: ErrMergeCommitUnsupported,
			wantRow:  `canon(patched(canon({"n":[1]}),append 2))`,
			calls: []string{"store.GetState", `source.ListCommitHashes since="c-local"`, "source.CommitTxs c-local", "store.Reset",
				`source.ListCommitHashes since=""`, "store.Begin", "source.CommitTxs c0", "source.CommitTxs c-replayed", "tx.Commit"},
		},
		{
			name:     "the commit is gone",
			opts:     SyncOptions{ResetReplayed: true, BatchCommits: 2},
			probeErr: gone,
			wantErr:  rewritten,
			wantRow:  `the row of c-local`,
			calls:    []string{"store.GetState", `source.ListCommitHashes since="c-local"`, "source.CommitTxs c-local"},
		},
		{
			name:    "not allowed",
			wantErr: rewritten,
			wantRow: `the row of c-local`,
			calls:   []string{"store.GetState", `source.ListCommitHashes since="c-local"`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newCharFixture(t)
			f.build(Options{})
			f.store.state = State{LastCommit: "c-local"}
			f.store.collections["users"] = map[string]DocRecord{"u1": {DocID: "u1", Payload: []byte(`the row of c-local`)}}
			f.commit("c0", charPut("tx0", 1, "users", "u1", `{"n":[1]}`))
			f.commit("c-local", charPatch("tx1", 2, "users", "u1", "append 2"))
			f.commit("c-replayed", charPatch("tx1", 2, "users", "u1", "append 2"))
			f.source.list = func(since string) ([]string, error) {
				if since != "" {
					return nil, rewritten
				}
				return []string{"c0", "c-replayed"}, nil
			}
			if tc.probeErr != nil {
				f.source.failures = charFailOn("CommitTxs", tc.probeErr)
				f.source.failures.at["CommitTxs"] = 1 // the question about c-local, and no read after it
			}

			result, err := f.service.Sync(context.Background(), tc.opts)
			if err != tc.wantErr {
				t.Fatalf("Sync = %+v, %v; want the error %v itself", result, err, tc.wantErr)
			}
			if got := overlapRow(f, "u1"); got != tc.wantRow {
				t.Errorf("row of u1 = %s, want %s", got, tc.wantRow)
			}
			var calls []string
			for _, entry := range f.log.entries {
				if strings.HasPrefix(entry, "store.") && entry != "store.UniqueViolationCount" || strings.HasPrefix(entry, "source.") || entry == "tx.Commit" || entry == "tx.Rollback" {
					calls = append(calls, entry)
				}
			}
			charEqualLog(t, calls, tc.calls)
			if tc.wantErr != nil {
				return
			}
			if want := (SyncResult{Reset: true, Commits: 2, TxsApplied: 2, DocsUpserted: 2, Collections: 1, LastCommit: "c-replayed", Batches: 1}); result != want {
				t.Errorf("result = %+v, want %+v", result, want)
			}
			if f.store.state != (State{LastCommit: "c-replayed"}) || !f.store.resetCalled {
				t.Errorf("state = %+v, reset = %v; want the head of main after a reset", f.store.state, f.store.resetCalled)
			}
		})
	}

	// A state sync never asks: it diffs state trees, whatever the commits.
	f := newCharFixture(t)
	f.store.state = State{LastCommit: "c-local", LastStateTree: "s-local"}
	f.source.state = func(int, State, StateBatchFunc) (StateTxsResult, error) { return StateTxsResult{}, ErrCommitNotFound }
	if _, err := f.service.Sync(context.Background(), SyncOptions{Mode: ModeState, ResetReplayed: true}); err != ErrCommitNotFound {
		t.Fatalf("state sync = %v, want ErrCommitNotFound itself", err)
	}
	if overlapCount(f, "source.CommitTxs") != 0 || f.store.resetCalled {
		t.Errorf("a state sync asked for the commit or reset the sidecar:\n%s", strings.Join(f.log.entries, "\n"))
	}
}

// TestALostRaceIsARetryNotAMissingDocument runs a history sync that read
// the sidecar at c1 while another one rebuilt it: when its transaction
// applies the patch of c2, the row the patch was written for is gone. That
// is the lost race, not a broken ledger: the transaction checks the state
// before it believes the failure, the sync starts again from the state then
// recorded and applies the patch to the row it belongs to. It used to end
// with ErrMissingDocument, which the CLI and the metrics report as a
// document missing from the ledger.
func TestALostRaceIsARetryNotAMissingDocument(t *testing.T) {
	f := newCharFixture(t)
	f.store.state = State{LastCommit: "c1"}
	f.store.collections["users"] = map[string]DocRecord{"u1": {DocID: "u1", Payload: []byte(`{"n":[1]}`)}}
	f.commit("c1", charPut("tx1", 1, "users", "u1", `{"n":[1]}`))
	f.commit("c2", charPatch("tx2", 2, "users", "u1", "append 2"))
	f.source.list = func(since string) ([]string, error) {
		if since == "c1" && f.store.state.LastCommit == "c1" {
			// Another sync empties the sidecar for a rebuild while this
			// one lists from c1.
			f.store.state = State{}
			f.store.collections = map[string]map[string]DocRecord{}
			return []string{"c2"}, nil
		}
		return map[string][]string{"": {"c1", "c2"}}[since], nil
	}

	result, err := f.service.Sync(context.Background(), SyncOptions{BatchCommits: 2})
	if err != nil {
		t.Fatalf("Sync = %+v, %v; want the retry to succeed", result, err)
	}
	if got, want := overlapRow(f, "u1"), `canon(patched(canon({"n":[1]}),append 2))`; got != want {
		t.Errorf("row of u1 = %s, want %s", got, want)
	}
	if f.store.rollbacks != 1 || f.store.commits != 1 || f.store.state != (State{LastCommit: "c2"}) {
		t.Errorf("rollbacks = %d, commits = %d, state = %+v; want the lost transaction rolled back and one committed at c2", f.store.rollbacks, f.store.commits, f.store.state)
	}

	// With the state as the sync read it, the failure is the document's.
	alone := newCharFixture(t)
	alone.source.list = charCommits("c2")
	alone.commit("c2", charPatch("tx2", 2, "users", "u1", "append 2"))
	if _, err := alone.service.Sync(context.Background(), SyncOptions{}); err != ErrMissingDocument {
		t.Fatalf("Sync of a patch without its document = %v, want ErrMissingDocument itself", err)
	}
}

// panicCanon is a canonicalizer that panics, as a codec with a defect would.
type panicCanon struct{}

// Canonicalize panics with "canonicalizer defect".
func (panicCanon) Canonicalize(context.Context, []byte) ([]byte, error) {
	panic("canonicalizer defect")
}

// TestAPanicInATransactionRollsItBack checks that a transaction of the sync
// does not outlive a panic inside it: the store's transaction is rolled
// back on the way up, once, and nothing of it is committed or reported. It
// used to stay open, holding the write lock of the sidecar and the only
// connection of its Store, for whoever recovered the panic.
func TestAPanicInATransactionRollsItBack(t *testing.T) {
	for _, mode := range []Mode{ModeHistory, ModeState} {
		t.Run(string(mode), func(t *testing.T) {
			f := newCharFixture(t)
			f.service = NewSyncService(Ports{Commits: f.source, Store: f.store},
				chain.Codecs{Canonicalizer: panicCanon{}, Decoder: f.decoder, Patcher: f.patcher, Hasher: testHasher{}, Clock: f.clock}, Options{Observer: f.observer})
			f.source.list = charCommits("c1")
			f.commit("c1", charPut("tx1", 1, "users", "u1", `{}`))
			f.source.state = func(_ int, _ State, fn StateBatchFunc) (StateTxsResult, error) {
				return StateTxsResult{HeadHash: "c1", StateHash: "s1"}, fn(StateBatch{HeadHash: "c1", StateHash: "s1", Txs: f.source.txs["c1"], Last: true})
			}

			func() {
				defer func() {
					if got := recover(); got != "canonicalizer defect" {
						t.Errorf("recovered %v, want the panic of the canonicalizer", got)
					}
				}()
				_, _ = f.service.Sync(context.Background(), SyncOptions{Mode: mode})
				t.Error("Sync returned, want the panic to reach its caller")
			}()
			if f.store.rollbacks != 1 || f.store.commits != 0 || f.store.state != (State{}) {
				t.Errorf("rollbacks = %d, commits = %d, state = %+v; want the transaction rolled back once", f.store.rollbacks, f.store.commits, f.store.state)
			}
			if n := overlapCount(f, "observer.OnTxApplied"); n != 0 {
				t.Errorf("%d transaction(s) of the rolled back unit were announced", n)
			}
		})
	}
}
