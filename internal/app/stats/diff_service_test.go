package stats

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// fakeDiffStore is a DiffStore over scripted refs, ranges and commit
// records; it records nothing and never fails (the failures of the store are
// pinned by charDiffStore of the characterization tests). A ref it does not
// know resolves to itself, so a test may name commits directly; that is how
// it differs from charDiffStore, which also logs every call. No call changes
// it, so calls may run at once. Like the git adapter's, it stands for a store
// bound to the repository of the service, so no call names one; the services
// of this file are bound to ".", which they never read.
type fakeDiffStore struct {
	refs        map[string]string
	commitsByTo map[string][]string
	commitTxs   map[string][]TxRecord
}

// ResolveRefHash returns the commit the table holds for ref, or ref itself.
func (f *fakeDiffStore) ResolveRefHash(ctx context.Context, ref string) (string, error) {
	if hash, ok := f.refs[ref]; ok {
		return hash, nil
	}
	return ref, nil
}

// CollectCommitTxs returns the scripted records of commitHash.
func (f *fakeDiffStore) CollectCommitTxs(ctx context.Context, commitHash string) ([]TxRecord, error) {
	return f.commitTxs[commitHash], nil
}

// CommitsInRange returns the scripted commits reachable from to; from is
// ignored.
func (f *fakeDiffStore) CommitsInRange(ctx context.Context, from, to string) ([]string, error) {
	return f.commitsByTo[to], nil
}

// TestDiffDetectsAddedChangedRemoved checks the three kinds over two commits
// and that collections come sorted by name.
func TestDiffDetectsAddedChangedRemoved(t *testing.T) {
	store := &fakeDiffStore{
		refs: map[string]string{
			"main~1": "commitA",
			"main":   "commitB",
		},
		commitsByTo: map[string][]string{
			"commitA": {"c1"},
			"commitB": {"c1", "c2"},
		},
		commitTxs: map[string][]TxRecord{
			"c1": {
				{Collection: "users", DocID: "alice", Op: domain.TxOpPut, TxHash: "h-alice-v1", Timestamp: 10},
				{Collection: "users", DocID: "bob", Op: domain.TxOpPut, TxHash: "h-bob-v1", Timestamp: 11},
			},
			"c2": {
				{Collection: "users", DocID: "alice", Op: domain.TxOpPatch, TxHash: "h-alice-v2", Timestamp: 20},
				{Collection: "users", DocID: "bob", Op: domain.TxOpDelete, TxHash: "h-bob-v2", Timestamp: 21},
				{Collection: "items", DocID: "thing", Op: domain.TxOpPut, TxHash: "h-thing-v1", Timestamp: 22},
			},
		},
	}

	svc := NewDiffService(".", store)
	result, err := svc.Diff(context.Background(), "main~1", "main", DiffOptions{})
	if err != nil {
		t.Fatalf("Diff: %v", err)
	}

	if result.HashA != "commitA" || result.HashB != "commitB" {
		t.Fatalf("unexpected hashes: %+v", result)
	}
	if len(result.Collections) != 2 {
		t.Fatalf("expected 2 collections, got %d", len(result.Collections))
	}
	items := result.Collections[0]
	users := result.Collections[1]
	if items.Collection != "items" || items.AddedTotal != 1 {
		t.Fatalf("expected items added=1: %+v", items)
	}
	if users.Collection != "users" {
		t.Fatalf("expected second to be users: %+v", users)
	}
	if users.ChangedAll != 1 || users.RemovedAll != 1 {
		t.Fatalf("expected users changed=1 removed=1: %+v", users)
	}
	if len(users.Changed) != 1 || users.Changed[0].DocID != "alice" {
		t.Fatalf("expected alice change, got %+v", users.Changed)
	}
	if len(users.Removed) != 1 || users.Removed[0].DocID != "bob" {
		t.Fatalf("expected bob removal, got %+v", users.Removed)
	}
}

// TestDiffCollectionFilter checks that the collection option keeps one
// collection.
func TestDiffCollectionFilter(t *testing.T) {
	store := &fakeDiffStore{
		refs:        map[string]string{"a": "A", "b": "B"},
		commitsByTo: map[string][]string{"A": {"c1"}, "B": {"c1", "c2"}},
		commitTxs: map[string][]TxRecord{
			"c1": {{Collection: "users", DocID: "u", Op: domain.TxOpPut, TxHash: "h1", Timestamp: 1}},
			"c2": {{Collection: "items", DocID: "i", Op: domain.TxOpPut, TxHash: "h2", Timestamp: 2}},
		},
	}
	svc := NewDiffService(".", store)
	result, err := svc.Diff(context.Background(), "a", "b", DiffOptions{Collection: "users"})
	if err != nil {
		t.Fatalf("Diff: %v", err)
	}
	if len(result.Collections) != 1 || result.Collections[0].Collection != "users" {
		t.Fatalf("expected only users, got %+v", result.Collections)
	}
}

// TestDiffLimit checks that the limit caps the entries listed but not the
// total.
func TestDiffLimit(t *testing.T) {
	store := &fakeDiffStore{
		refs:        map[string]string{"a": "A", "b": "B"},
		commitsByTo: map[string][]string{"A": {}, "B": {"c1"}},
		commitTxs: map[string][]TxRecord{
			"c1": {
				{Collection: "users", DocID: "u1", Op: domain.TxOpPut, TxHash: "h1", Timestamp: 1},
				{Collection: "users", DocID: "u2", Op: domain.TxOpPut, TxHash: "h2", Timestamp: 2},
				{Collection: "users", DocID: "u3", Op: domain.TxOpPut, TxHash: "h3", Timestamp: 3},
			},
		},
	}
	svc := NewDiffService(".", store)
	result, err := svc.Diff(context.Background(), "a", "b", DiffOptions{Limit: 2})
	if err != nil {
		t.Fatalf("Diff: %v", err)
	}
	if result.Collections[0].AddedTotal != 3 || len(result.Collections[0].Added) != 2 {
		t.Fatalf("expected total=3 with limit=2: %+v", result.Collections[0])
	}
}

// TestDiffRequiresRef checks that either ref empty is ErrRefRequired.
func TestDiffRequiresRef(t *testing.T) {
	svc := NewDiffService(".", &fakeDiffStore{})
	if _, err := svc.Diff(context.Background(), "", "x", DiffOptions{}); !errors.Is(err, ErrRefRequired) {
		t.Fatalf("expected ErrRefRequired, got %v", err)
	}
	if _, err := svc.Diff(context.Background(), "x", "", DiffOptions{}); !errors.Is(err, ErrRefRequired) {
		t.Fatalf("expected ErrRefRequired, got %v", err)
	}
}

// TestDiffRejectsNegativeLimit checks that a negative limit is
// ErrInvalidLimit.
func TestDiffRejectsNegativeLimit(t *testing.T) {
	svc := NewDiffService(".", &fakeDiffStore{})
	if _, err := svc.Diff(context.Background(), "a", "b", DiffOptions{Limit: -1}); !errors.Is(err, ErrInvalidLimit) {
		t.Fatalf("expected ErrInvalidLimit, got %v", err)
	}
}

// commitReads counts, per commit, the CollectCommitTxs calls a charDiffStore
// logged.
//
// Time: O(n) | Space: O(c), where n is the length of the log and c the
// number of commits read.
func commitReads(log []string) map[string]int {
	reads := make(map[string]int)
	for _, entry := range log {
		if commit, ok := strings.CutPrefix(entry, "CollectCommitTxs "); ok {
			reads[commit]++
		}
	}
	return reads
}

// TestDiffReadsSharedHistoryOnce checks how often a diff reads the records
// of a commit. When every commit of the first ref is reachable from the
// second (the first is an ancestor of the second, or the same commit), each
// commit is read once, however the store orders its listings: the second
// side starts from the fold of the first. When the first ref has a commit
// the second lacks (the refs are given newest first, or diverged), each
// side reads its own history, as it always did. Reading the shared history
// twice doubled the cost of the usual diff, from an older ref to a newer
// one, where nearly every commit is shared.
func TestDiffReadsSharedHistoryOnce(t *testing.T) {
	put := domain.TxOpPut
	txs := map[string][]TxRecord{
		"c1": {charTx("users", "a", put, "h-a1", 1), charTx("users", "b", put, "h-b1", 1)},
		"c2": {charTx("users", "a", put, "h-a2", 2)},
		"c3": {charTx("users", "c", put, "h-c3", 3)},
		"c4": {charTx("users", "b", put, "h-b4", 4)},
		"c5": {charTx("items", "d", put, "h-d5", 5)},
		"x1": {charTx("users", "a", put, "h-ax", 6)},
	}
	for _, tc := range []struct {
		name       string
		a, b       []string // the commits each ref reaches, as the store lists them
		wantReads  map[string]int
		wantChange []string // documents of users reported as changed
	}{
		{"an ancestor: the shared commits once", []string{"c1", "c2", "c3"}, []string{"c5", "c3", "c1", "c4", "c2"},
			map[string]int{"c1": 1, "c2": 1, "c3": 1, "c4": 1, "c5": 1}, []string{"b"}},
		{"the same commit: the second side reads nothing", []string{"c3", "c2", "c1"}, []string{"c1", "c2", "c3"},
			map[string]int{"c1": 1, "c2": 1, "c3": 1}, nil},
		{"newest first: each side reads its history", []string{"c1", "c2", "c3", "c4"}, []string{"c1", "c2"},
			map[string]int{"c1": 2, "c2": 2, "c3": 1, "c4": 1}, []string{"b"}},
		{"diverged: each side reads its history", []string{"c1", "c2", "x1"}, []string{"c1", "c2", "c4"},
			map[string]int{"c1": 2, "c2": 2, "x1": 1, "c4": 1}, []string{"a", "b"}},
	} {
		store := &charDiffStore{
			refs:    map[string]string{"a": "tip-a", "b": "tip-b"},
			history: map[string][]string{"tip-a": tc.a, "tip-b": tc.b},
			txs:     txs,
		}
		result, err := NewDiffService("repo", store).Diff(context.Background(), "a", "b", DiffOptions{Collection: "users"})
		if err != nil {
			t.Fatalf("%s: Diff: %v", tc.name, err)
		}
		if got := commitReads(store.log); !reflect.DeepEqual(got, tc.wantReads) {
			t.Errorf("%s: reads per commit = %v, want %v (calls %q)", tc.name, got, tc.wantReads, store.log)
		}
		var changed []string
		for _, summary := range result.Collections {
			for _, entry := range summary.Changed {
				changed = append(changed, entry.DocID)
			}
		}
		if !reflect.DeepEqual(changed, tc.wantChange) {
			t.Errorf("%s: changed documents = %v, want %v", tc.name, changed, tc.wantChange)
		}
	}
}

// TestDiffEqualsTheFoldOfEachSideAlone checks, over 300 random pairs of
// histories, that a diff reports exactly what folding each side on its own
// gives, whether the second side started from the fold of the first or
// not: histories where one is part of the other, either way round, equal,
// overlapping, disjoint or empty, listed in any order, with documents
// written in several commits, timestamps that tie and tombstones. The
// reference reads every commit of each side, as the diff did before it
// shared the first side's fold.
func TestDiffEqualsTheFoldOfEachSideAlone(t *testing.T) {
	rng := rand.New(rand.NewSource(20261229))
	ops := []domain.TxOp{domain.TxOpPut, domain.TxOpPatch, domain.TxOpDelete}
	for round := range 300 {
		// A pool of commits with random records. A record's hash is made of
		// its document, timestamp and a small number, and its operation of
		// that number, so two records that tie on timestamp and hash are the
		// same transaction, as content hashes make them.
		pool := make([]string, 2+rng.Intn(10))
		txs := make(map[string][]TxRecord)
		for i := range pool {
			pool[i] = fmt.Sprintf("c%02d", i)
			for range rng.Intn(5) {
				collection, doc, ts, salt := fmt.Sprintf("col%d", rng.Intn(2)), fmt.Sprintf("d%d", rng.Intn(5)), int64(1+rng.Intn(4)), rng.Intn(3)
				txs[pool[i]] = append(txs[pool[i]], charTx(collection, doc, ops[salt], fmt.Sprintf("h-%s-%s-%d-%d", collection, doc, ts, salt), ts))
			}
		}
		// subset returns the commits of pool the predicate keeps, shuffled.
		subset := func(keep func(i int) bool) []string {
			var commits []string
			for i, c := range pool {
				if keep(i) {
					commits = append(commits, c)
				}
			}
			rng.Shuffle(len(commits), func(i, j int) { commits[i], commits[j] = commits[j], commits[i] })
			return commits
		}
		cut, random := rng.Intn(len(pool)+1), func(int) bool { return rng.Intn(2) == 0 }
		prefix, all := func(i int) bool { return i < cut }, func(int) bool { return true }
		shapes := [][2]func(int) bool{{prefix, all}, {all, prefix}, {all, all}, {random, random}, {prefix, func(i int) bool { return i >= cut }}}
		shape := shapes[round%len(shapes)]
		store := &charDiffStore{
			refs:    map[string]string{"a": "tip-a", "b": "tip-b"},
			history: map[string][]string{"tip-a": subset(shape[0]), "tip-b": subset(shape[1])},
			txs:     txs,
		}

		fold := func(commits []string) map[docKey]TxRecord {
			state := make(map[docKey]TxRecord)
			for _, c := range commits {
				for _, tx := range txs[c] {
					key := docKey{tx.Collection, tx.DocID}
					if cur, ok := state[key]; !ok || isNewer(tx, cur) {
						state[key] = tx
					}
				}
			}
			return state
		}
		want := summarize(fold(store.history["tip-a"]), fold(store.history["tip-b"]), "", 0)

		got, err := NewDiffService("repo", store).Diff(context.Background(), "a", "b", DiffOptions{})
		if err != nil {
			t.Fatalf("round %d: Diff: %v", round, err)
		}
		if !reflect.DeepEqual(got.Collections, want) {
			t.Fatalf("round %d: histories %v and %v:\n got %+v\nwant %+v", round, store.history["tip-a"], store.history["tip-b"], got.Collections, want)
		}
		for commit, n := range commitReads(store.log) {
			if inA, inB := slices.Contains(store.history["tip-a"], commit), slices.Contains(store.history["tip-b"], commit); n > 2 || (n == 2 && (!inA || !inB)) {
				t.Fatalf("round %d: %s was read %d time(s) (calls %q)", round, commit, n, store.log)
			}
		}
	}
}

// TestDiffLimitListsTheSmallestIds checks which documents a capped list
// holds: of 200 added, 200 changed and 200 removed documents, a diff
// limited to 3 lists the three with the smallest ids of each kind, the same
// on every run and for every limit, where it listed whichever three the
// walk of a map met first.
func TestDiffLimitListsTheSmallestIds(t *testing.T) {
	const docs = 200
	store := &fakeDiffStore{
		refs:        map[string]string{"a": "A", "b": "B"},
		commitsByTo: map[string][]string{"A": {"c1"}, "B": {"c1", "c2"}},
		commitTxs:   map[string][]TxRecord{},
	}
	id := func(kind string, i int) string { return fmt.Sprintf("%s-%03d", kind, i) }
	for i := range docs {
		store.commitTxs["c1"] = append(store.commitTxs["c1"],
			TxRecord{Collection: "users", DocID: id("changed", i), Op: domain.TxOpPut, TxHash: "old", Timestamp: 1},
			TxRecord{Collection: "users", DocID: id("removed", i), Op: domain.TxOpPut, TxHash: "old", Timestamp: 1})
		store.commitTxs["c2"] = append(store.commitTxs["c2"],
			TxRecord{Collection: "users", DocID: id("added", i), Op: domain.TxOpPut, TxHash: "new", Timestamp: 2},
			TxRecord{Collection: "users", DocID: id("changed", i), Op: domain.TxOpPut, TxHash: "new", Timestamp: 2},
			TxRecord{Collection: "users", DocID: id("removed", i), Op: domain.TxOpDelete, TxHash: "gone", Timestamp: 2})
	}
	ids := func(entries []DiffEntry) []string {
		out := make([]string, len(entries))
		for i, entry := range entries {
			out[i] = entry.DocID
		}
		return out
	}
	first := func(kind string, n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = id(kind, i)
		}
		return out
	}
	for _, limit := range []int{1, 3, 50, docs, docs + 1, 0} {
		listed := limit
		if limit == 0 || limit > docs {
			listed = docs
		}
		for run := range 3 {
			result, err := NewDiffService(".", store).Diff(context.Background(), "a", "b", DiffOptions{Limit: limit})
			if err != nil || len(result.Collections) != 1 {
				t.Fatalf("limit %d: %+v, %v", limit, result, err)
			}
			users := result.Collections[0]
			if users.AddedTotal != docs || users.ChangedAll != docs || users.RemovedAll != docs {
				t.Fatalf("limit %d: totals %d, %d, %d; want %d of each kind", limit, users.AddedTotal, users.ChangedAll, users.RemovedAll, docs)
			}
			for kind, got := range map[string][]DiffEntry{"added": users.Added, "changed": users.Changed, "removed": users.Removed} {
				if want := first(kind, listed); !slices.Equal(ids(got), want) {
					t.Fatalf("limit %d, run %d: %s lists %v, want the %d smallest ids %v", limit, run, kind, ids(got), listed, want)
				}
			}
		}
	}
}
