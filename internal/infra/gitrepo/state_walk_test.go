package gitrepo

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestStateBatchesGoOnWhereTheLastOneStopped reads the diff of a state in
// batches of one, in both layouts, while every batch callback makes the
// runtime forget the repository, so that the next batch reads through a
// handle opened anew. The walk keeps its place between two batches (the
// directories of its path, decoded) and holds nothing of a handle: every
// changed transaction must come once, in the order one batch delivers them,
// and nothing else.
//
// A batch used to find its place by descending from the root of the state
// again, searching each directory for the entry it had stopped at and
// indexing the base entries of each anew: O(N²/B) entries for a flat
// collection of N documents read in batches of B.
func TestStateBatchesGoOnWhereTheLastOneStopped(t *testing.T) {
	t.Parallel()
	for _, layout := range []domain.StreamLayout{domain.StreamLayoutSharded, domain.StreamLayoutFlat} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()
			repo := newSynthRepo(t, layout)
			state := usersState(120, func(i int) string { return fmt.Sprintf(`{"n":%d}`, i) })
			state["orders"] = map[string]string{"o1": `{"total":1}`, "o2": `{"total":2}`}
			first := repo.commit(state)
			for _, id := range []string{"u00003", "u00004", "u00059", "u00118", "u00119"} {
				state["users"][id] = `{"n":"changed"}`
			}
			state["orders"]["o2"] = `{"total":3}`
			state["orders"]["o3"] = `{"total":4}`
			state["users"]["u00060"] = ""
			repo.commit(state)
			indexed := indexapp.State{LastCommit: first.String(), LastStateTree: repo.stateTree(first).String()}

			_, whole, _ := collectStateBatches(t, repo.path, indexed, indexapp.BatchLimits{})
			if len(whole) != 1 || len(whole[0].paths) != 8 {
				t.Fatalf("the diff in one batch: %+v, want 8 transactions", whole)
			}

			var got []string
			batches := 0
			store := NewStore(repo.path)
			_, err := store.StateTxsSince(context.Background(), indexed, indexapp.BatchLimits{MaxTxs: 1}, func(batch indexapp.StateBatch) error {
				batches++
				for _, tx := range batch.Txs {
					got = append(got, tx.Path)
				}
				if batch.Last != (len(got) == len(whole[0].paths)) {
					return fmt.Errorf("batch %d of %d transactions so far is marked last=%v", batches, len(got), batch.Last)
				}
				testRuntime.ForgetRepo(repo.path)
				return nil
			})
			if err != nil {
				t.Fatalf("StateTxsSince in batches of one: %v", err)
			}
			if batches != len(whole[0].paths) {
				t.Fatalf("%d batches of one for %d transactions", batches, len(whole[0].paths))
			}
			gittest.EqualStrings(t, "transactions in batches of one", got, whole[0].paths)
		})
	}
}

// TestStateTxsSinceATreeWithoutACommit reads the state from what an index
// records when a state sync was interrupted between two batches, or its
// last batch was lost: the state tree it started from and no commit. The
// tree alone is the base of the diff; when it is gone too, there is no
// commit to fall back to and everything is read.
func TestStateTxsSinceATreeWithoutACommit(t *testing.T) {
	t.Parallel()
	repo := newSynthRepo(t, domain.StreamLayoutSharded)
	state := usersState(40, func(i int) string { return fmt.Sprintf(`{"n":%d}`, i) })
	first := repo.commit(state)
	state["users"]["u00007"] = `{"n":"changed"}`
	state["users"]["new"] = `{"n":"new"}`
	repo.commit(state)

	_, _, txs := collectStateBatches(t, repo.path, indexapp.State{LastStateTree: repo.stateTree(first).String()}, indexapp.BatchLimits{})
	if got := strings.Join(docIDs(txs), ","); got != "users/new,users/u00007" {
		t.Fatalf("from a state tree without a commit: %s, want only the two changed documents", got)
	}
	_, _, txs = collectStateBatches(t, repo.path, indexapp.State{LastStateTree: strings.Repeat("ab", 20)}, indexapp.BatchLimits{})
	if len(txs) != 41 {
		t.Fatalf("from a state tree that is gone, without a commit: %d transactions, want all 41", len(txs))
	}
}

// BenchmarkStateTxsSinceFlat reads the whole state of a flat collection of
// 4,000 documents in batches of 64, the read of a first index sync. It
// times what the batches cost besides the transactions themselves: the walk
// to where each one starts. bench/gate.conf runs it (10x).
func BenchmarkStateTxsSinceFlat(b *testing.B) {
	repo := newSynthRepo(b, domain.StreamLayoutFlat)
	repo.commit(usersState(4000, func(i int) string { return fmt.Sprintf(`{"n":%d}`, i) }))
	store := NewStore(repo.path)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var paths []string
		_, err := store.StateTxsSince(ctx, indexapp.State{}, indexapp.BatchLimits{MaxTxs: 64}, func(batch indexapp.StateBatch) error {
			for _, tx := range batch.Txs {
				paths = append(paths, tx.Path)
			}
			return nil
		})
		if err != nil || len(paths) != 4000 || !sort.StringsAreSorted(paths) {
			b.Fatalf("read %d transactions (sorted: %v), %v", len(paths), sort.StringsAreSorted(paths), err)
		}
	}
}
