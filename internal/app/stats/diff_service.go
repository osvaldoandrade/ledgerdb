package stats

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// DiffService computes the document differences between two refs for
// `ledgerdb diff`.
//
// Invariants: built by NewDiffService; it holds the repository path it is
// bound to and its port, and nothing else; the port is bound to the same
// repository.
// Concurrency: safe for concurrent use when its port is; it adds no lock.
type DiffService struct {
	repoPath string
	store    DiffStore
}

// NewDiffService returns a DiffService bound to the repository at repoPath,
// over a store bound to the same repository. A blank repoPath is kept as it
// is and refused by Diff.
//
// Requires: store is not nil; it is not checked here, so a nil port panics
// at the first call that needs it.
// Concurrency: safe from any goroutine.
func NewDiffService(repoPath string, store DiffStore) *DiffService {
	return &DiffService{repoPath: repoPath, store: store}
}

// DiffOptions narrows what a Diff call reports.
type DiffOptions struct {
	// Collection, trimmed, keeps that collection alone; empty keeps all.
	Collection string
	// Limit caps the documents listed per kind and per collection; zero
	// lists them all and a negative value is ErrInvalidLimit. The totals
	// count every document whatever the limit.
	Limit int
}

// Diff reports, per collection, the documents added, changed and removed
// from refA to refB in the repository the service is bound to.
//
// Each side is the newest transaction of every document over the commits
// reachable from its ref (see collectState). A document is added when only
// refB has it, alive; changed when both have it with different transactions
// and refB's is alive, also when refA's is a tombstone (a document deleted
// and written again reads as changed); removed when refB has a tombstone
// over a live document, or lacks a document refA has alive. A document that
// is a tombstone on both sides, or only on the one side that has it, is not
// reported. A collection is listed when refB has any document of it, alive
// or not and even with nothing to report, or when a document of it is
// removed.
//
// Guarantees: the checks run before anything is read, the refs first, then
// the limit, then the repository path; the store is then asked in a fixed
// order, ResolveRefHash for refA and for refB, the history of refA, the
// history of refB, so the first step that fails decides the error. A commit
// reachable from both refs is read once when refA's whole history is part of
// refB's (refA is an ancestor of refB, or the same commit: the usual diff,
// from an older ref to a newer one); see collectState.
// Collections are sorted by name and every list by document id.
// What a caller must not rely on: the limit is applied while a map
// is walked, before the lists are sorted, so a capped list holds an
// arbitrary subset of its kind, which may differ from run to run; and when
// refA has a commit refB lacks (refB is the older ref, or the two diverged),
// a commit reachable from both is read once for each side.
// Errors: ErrRefRequired, ErrInvalidLimit, then domain.ErrRepoPathRequired
// for a blank bound path, all before the store is reached; any port's error,
// unchanged; the context's error, checked before the records of each commit
// are read. The result is the zero value with any error.
// Concurrency: as safe as the port; it keeps no state between calls.
//
// Time: O(k + r + d·log d) | Space: O(k + d + t), where k is the number of
// commits reachable from the two refs, r the number of records of the
// commits read (each commit once, or once per side: see above), d the
// number of documents of the two sides and t the most records of one
// commit; plus what the port costs.
func (s *DiffService) Diff(ctx context.Context, refA, refB string, opts DiffOptions) (DiffResult, error) {
	refA, refB = strings.TrimSpace(refA), strings.TrimSpace(refB)
	if refA == "" || refB == "" {
		return DiffResult{}, ErrRefRequired
	}
	if opts.Limit < 0 {
		return DiffResult{}, ErrInvalidLimit
	}
	err := domain.RequireRepoPath(s.repoPath)
	if err != nil {
		return DiffResult{}, err
	}
	res := DiffResult{RefA: refA, RefB: refB, Limit: opts.Limit}
	if res.HashA, err = s.store.ResolveRefHash(ctx, refA); err != nil {
		return DiffResult{}, err
	}
	if res.HashB, err = s.store.ResolveRefHash(ctx, refB); err != nil {
		return DiffResult{}, err
	}
	a, err := s.collectState(ctx, res.HashA, side{})
	if err != nil {
		return DiffResult{}, err
	}
	b, err := s.collectState(ctx, res.HashB, a)
	if err != nil {
		return DiffResult{}, err
	}
	res.Collections = summarize(a.state, b.state, strings.TrimSpace(opts.Collection), opts.Limit)
	return res, nil
}

// docKey names one document, the unit both sides of a diff are folded by.
type docKey struct {
	collection, id string
}

// side is one side of a diff, folded: the newest transaction of each
// document over the commits reachable from its ref (see isNewer), and those
// commits, as the store listed them. The zero side is no side at all: it
// has no commit to share.
type side struct {
	state   map[docKey]TxRecord
	commits []string
}

// collectState folds the history reachable from commit into the newest
// transaction of each document (see isNewer). An empty commit is an empty
// side: its history is not read.
//
// Guarantees: the state is the fold of every commit the store lists for
// commit, whatever base is. When every commit of base is among them, the
// fold starts from a copy of base's state and only the other commits are
// read; otherwise every commit is read. base's state is never changed.
// Errors: CommitsInRange's and CollectCommitTxs's, unchanged; the context's
// error, checked before the records of each commit are read.
// Why base's fold can stand for its commits: the newest transaction of a
// document over a set of commits does not depend on the order they are
// folded in (isNewer orders any two transactions, and two records it does
// not order are one transaction, named by one content hash), so the fold of
// base's commits and of the others is the fold of all of them.
// Why only a base whose every commit is shared: the fold of a part of
// base's commits cannot be taken out of the fold of all of them, and
// keeping the records of each commit to fold them again would hold the
// whole history in memory.
//
// Time: O(k + r + d) | Space: O(k + d + t), with k, d and t as in Diff, for
// this side, where r counts the records of the commits read; the d of the
// time is the copy of base's state.
func (s *DiffService) collectState(ctx context.Context, commit string, base side) (side, error) {
	if commit == "" {
		return side{state: map[docKey]TxRecord{}}, nil
	}
	commits, err := s.store.CommitsInRange(ctx, "", commit)
	if err != nil {
		return side{}, err
	}
	state, folded := map[docKey]TxRecord{}, sharedCommits(base.commits, commits)
	if folded != nil {
		state = maps.Clone(base.state)
	}
	for _, c := range commits {
		if folded[c] {
			continue
		}
		if err := ctx.Err(); err != nil {
			return side{}, err
		}
		txs, err := s.store.CollectCommitTxs(ctx, c)
		if err != nil {
			return side{}, err
		}
		for _, tx := range txs {
			key := docKey{tx.Collection, tx.DocID}
			if cur, ok := state[key]; !ok || isNewer(tx, cur) {
				state[key] = tx
			}
		}
	}
	return side{state: state, commits: commits}, nil
}

// sharedCommits returns the commits of base as a set when commits holds
// every one of them, and nil when it lacks one or base is empty: the
// commits a side that starts from base's fold need not read again.
//
// Time: O(k) | Space: O(k), where k is len(base) + len(commits).
func sharedCommits(base, commits []string) map[string]bool {
	if len(base) == 0 || len(base) > len(commits) {
		return nil
	}
	shared := make(map[string]bool, len(base)) // false until commits names the commit
	for _, c := range base {
		shared[c] = false
	}
	missing := len(shared)
	for _, c := range commits {
		if found, known := shared[c]; known && !found {
			shared[c] = true
			missing--
		}
	}
	if missing != 0 {
		return nil
	}
	return shared
}

// isNewer reports whether tx a supersedes tx b of the same document: the
// greater timestamp wins and, between equal timestamps, the greater tx hash.
// Why a total order: it makes the fold independent of the order in which
// the store walks commits and lists records, so one diff gives one answer.
func isNewer(a, b TxRecord) bool {
	if a.Timestamp != b.Timestamp {
		return a.Timestamp > b.Timestamp
	}
	return a.TxHash > b.TxHash
}

// summarize classifies every document of the two folded sides, as Diff
// describes, into the summaries of the collections filter keeps (all when
// it is empty), each kind capped at limit (none when zero), and returns them
// sorted by collection with every list sorted by document id.
//
// Guarantees: never nil; a list with nothing in it stays nil.
//
// Time: O(d·log d) | Space: O(d), where d is the number of documents of the
// two sides.
func summarize(a, b map[docKey]TxRecord, filter string, limit int) []DiffCollectionSummary {
	byName := make(map[string]*DiffCollectionSummary)
	summary := func(name string) *DiffCollectionSummary {
		if filter != "" && name != filter {
			return nil
		}
		sum := byName[name]
		if sum == nil {
			sum = &DiffCollectionSummary{Collection: name}
			byName[name] = sum
		}
		return sum
	}
	for key, tb := range b {
		sum := summary(key.collection)
		if sum == nil {
			continue
		}
		ta, inA := a[key]
		entry := DiffEntry{Collection: key.collection, DocID: key.id, FromHash: ta.TxHash, ToHash: tb.TxHash}
		switch {
		case !inA && !isTombstone(tb):
			record(&sum.Added, &sum.AddedTotal, entry, limit)
		case !inA || ta.TxHash == tb.TxHash:
			// Never alive on refB's side, or the same transaction on both.
		case !isTombstone(tb):
			record(&sum.Changed, &sum.ChangedAll, entry, limit)
		case !isTombstone(ta):
			record(&sum.Removed, &sum.RemovedAll, entry, limit)
		}
	}
	for key, ta := range a {
		if _, inB := b[key]; inB || isTombstone(ta) {
			continue
		}
		if sum := summary(key.collection); sum != nil {
			record(&sum.Removed, &sum.RemovedAll, DiffEntry{Collection: key.collection, DocID: key.id, FromHash: ta.TxHash}, limit)
		}
	}
	byID := func(x, y DiffEntry) int { return strings.Compare(x.DocID, y.DocID) }
	out := make([]DiffCollectionSummary, 0, len(byName))
	for _, name := range slices.Sorted(maps.Keys(byName)) {
		sum := byName[name]
		slices.SortFunc(sum.Added, byID)
		slices.SortFunc(sum.Changed, byID)
		slices.SortFunc(sum.Removed, byID)
		out = append(out, *sum)
	}
	return out
}

// isTombstone reports whether tx deletes its document.
func isTombstone(tx TxRecord) bool {
	return tx.Op == domain.TxOpDelete
}

// record counts one document of a kind in *total and lists it in *list
// while the list is shorter than limit; a zero limit lists every document.
func record(list *[]DiffEntry, total *int, entry DiffEntry, limit int) {
	*total++
	if limit == 0 || len(*list) < limit {
		*list = append(*list, entry)
	}
}
