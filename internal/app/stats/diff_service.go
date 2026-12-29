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
// history of refB, so the first step that fails decides the error.
// Collections are sorted by name and every list by document id.
// Deliberate compatibility, kept as it is: the limit is applied while a map
// is walked, before the lists are sorted, so a capped list holds an
// arbitrary subset of its kind, which may differ from run to run; and a
// commit reachable from both refs is read once for each side.
// Errors: ErrRefRequired, ErrInvalidLimit, then domain.ErrRepoPathRequired
// for a blank bound path, all before the store is reached; any port's error,
// unchanged; the context's error, checked before the records of each commit
// are read. The result is the zero value with any error.
// Concurrency: as safe as the port; it keeps no state between calls.
//
// Time: O(k + r + d·log d) | Space: O(k + d + t), where k is the number of
// commits reachable from the two refs, counted once per side, r the number
// of records those commits hold, d the number of documents of the two sides
// and t the most records of one commit; plus what the port costs.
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
	stateA, err := s.collectState(ctx, res.HashA)
	if err != nil {
		return DiffResult{}, err
	}
	stateB, err := s.collectState(ctx, res.HashB)
	if err != nil {
		return DiffResult{}, err
	}
	res.Collections = summarize(stateA, stateB, strings.TrimSpace(opts.Collection), opts.Limit)
	return res, nil
}

// docKey names one document, the unit both sides of a diff are folded by.
type docKey struct {
	collection, id string
}

// collectState folds the history reachable from commit into the newest
// transaction of each document (see isNewer). An empty commit is an empty
// side: its history is not read.
//
// Errors: CommitsInRange's and CollectCommitTxs's, unchanged; the context's
// error, checked before the records of each commit are read.
//
// Time: O(k + r) | Space: O(k + d + t), for this side, as in Diff.
func (s *DiffService) collectState(ctx context.Context, commit string) (map[docKey]TxRecord, error) {
	if commit == "" {
		return map[docKey]TxRecord{}, nil
	}
	commits, err := s.store.CommitsInRange(ctx, "", commit)
	if err != nil {
		return nil, err
	}
	state := make(map[docKey]TxRecord)
	for _, c := range commits {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		txs, err := s.store.CollectCommitTxs(ctx, c)
		if err != nil {
			return nil, err
		}
		for _, tx := range txs {
			key := docKey{tx.Collection, tx.DocID}
			if cur, ok := state[key]; !ok || isNewer(tx, cur) {
				state[key] = tx
			}
		}
	}
	return state, nil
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
//
// Time: O(1) amortized | Space: O(1) amortized.
func record(list *[]DiffEntry, total *int, entry DiffEntry, limit int) {
	*total++
	if limit == 0 || len(*list) < limit {
		*list = append(*list, entry)
	}
}
