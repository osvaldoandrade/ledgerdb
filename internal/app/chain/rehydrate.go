package chain

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// IsSnapshot reports whether tx carries the full document: a PUT, even
// without payload, or a MERGE with a snapshot (written for a patch to state/,
// by amend-mode patches and by `maintenance snapshot`).
//
// Concurrency: pure; safe from any goroutine.
func IsSnapshot(tx domain.Transaction) bool {
	return tx.Op == domain.TxOpPut || tx.Op == domain.TxOpMerge && len(tx.Snapshot) > 0
}

// IsSelfContained reports whether tx alone determines the document state (a
// snapshot or a tombstone). Replay never needs anything older than it.
//
// Concurrency: pure; safe from any goroutine.
func IsSelfContained(tx domain.Transaction) bool {
	return IsSnapshot(tx) || tx.Op == domain.TxOpDelete
}

// StopAtSelfContained is the default walk limit: stop at the newest entry that
// replay can start from. Called with the newest-first prefix linked so far,
// it tests only the last, oldest entry, the one just linked.
//
// Concurrency: pure; safe from any goroutine.
func StopAtSelfContained(entries []Entry) bool {
	return len(entries) > 0 && IsSelfContained(entries[len(entries)-1].Tx)
}

// BaseIndex returns the position of the newest self-contained entry of a
// newest-first chain, or the last position (the root) when there is none;
// -1 for an empty chain.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(c) | Space: O(1), where c is len(chain).
func BaseIndex(chain []Entry) int {
	for i := range chain {
		if IsSelfContained(chain[i].Tx) {
			return i
		}
	}
	return len(chain) - 1
}

// State is the document state at the head of a replayed chain.
//
// Invariants: Deleted implies a nil Doc.
// Concurrency: a plain value; Doc may share its array with the payload of a
// transaction, so no one modifies it.
type State struct {
	// Doc is the document; nil when it is deleted or was never written.
	Doc []byte
	// Deleted reports that the head state is a tombstone.
	Deleted bool
	// Head is the newest entry of the chain.
	Head Entry
}

// Rehydrate returns the document state at chain[0], the head of a
// newest-first chain: Replay of the chain cut after its newest
// self-contained entry.
//
// Errors: Replay's, for the entries it replays; history older than the
// newest self-contained entry is not evaluated, so its faults go unseen.
// Concurrency: as Replay.
// Why the cut: a snapshot or a tombstone bounds the read, so a compacted
// stream costs the patches since its last snapshot, not its whole history.
//
// Time: O(k·d) | Space: O(d), where k is the number of entries down to the
// newest self-contained one and d the size of the document, for a linear
// patcher.
func Rehydrate(ctx context.Context, chain []Entry, patcher Patcher) (State, error) {
	return Replay(ctx, chain[:BaseIndex(chain)+1], patcher)
}

// Replay applies every entry of a newest-first chain from the oldest one and
// fails on the first transaction that cannot be applied, even when a later
// snapshot would hide it. Integrity checks use it to prove the whole history.
//
// Requires: chain is newest first, chain[0] being the head. An entry may have
// no Hash; its errors then name no tx.
// Guarantees: the State of the head, its Doc taken as stored (snapshots) or
// as the patcher returned it; the zero State with any error.
// Errors: ErrNoTxs for an empty chain; the context's error, checked before
// each entry; ErrPatcherRequired, ErrPatchAfterDelete, ErrPatchWithoutBase
// and ErrMergeWithoutBase from State.apply; domain.ErrMissingPayload for a
// MERGE that carries nothing and domain.ErrInvalidOp for an unknown
// operation, both named by replayErr; the patcher's error, unwrapped.
// Concurrency: no shared state; safe from any goroutine, given a patcher
// that is.
//
// Time: O(c·d) | Space: O(d), where c is len(chain) and d the size of the
// document, for a linear patcher.
func Replay(ctx context.Context, chain []Entry, patcher Patcher) (State, error) {
	if len(chain) == 0 {
		return State{}, ErrNoTxs
	}
	var state State
	for i := len(chain) - 1; i >= 0; i-- {
		if err := ctx.Err(); err != nil {
			return State{}, err
		}
		entry := chain[i]
		var err error
		switch tx := entry.Tx; tx.Op {
		case domain.TxOpPut:
			state.Doc, state.Deleted = tx.Snapshot, false
		case domain.TxOpDelete:
			state.Doc, state.Deleted = nil, true
		case domain.TxOpPatch:
			err = state.apply(ctx, entry, patcher, ErrPatchWithoutBase)
		case domain.TxOpMerge:
			switch {
			case len(tx.Snapshot) > 0:
				state.Doc, state.Deleted = tx.Snapshot, false
			case len(tx.Patch) > 0:
				err = state.apply(ctx, entry, patcher, ErrMergeWithoutBase)
			default:
				err = replayErr(entry, domain.ErrMissingPayload)
			}
		default:
			err = replayErr(entry, domain.ErrInvalidOp)
		}
		if err != nil {
			return State{}, err
		}
	}
	state.Head = chain[0]
	return state, nil
}

// apply applies the patch of entry to s.Doc, the step a PATCH and a MERGE
// carrying a patch share; withoutBase is the error for a document that does
// not exist yet.
//
// Guarantees: s.Doc is the patched document; on error s is unchanged.
// Errors: ErrPatcherRequired, unwrapped, when patcher is nil, before any
// other check; ErrPatchAfterDelete on a tombstone and withoutBase on a
// missing document, named by replayErr; the patcher's error, unwrapped.
// Concurrency: s belongs to the caller's goroutine.
//
// Time: O(d+p) | Space: O(d+p), where d is the size of the document and p the
// size of the patch, for a linear patcher.
func (s *State) apply(ctx context.Context, entry Entry, patcher Patcher, withoutBase error) error {
	if patcher == nil {
		return ErrPatcherRequired
	}
	if s.Deleted {
		return replayErr(entry, ErrPatchAfterDelete)
	}
	if s.Doc == nil {
		return replayErr(entry, withoutBase)
	}
	doc, err := patcher.Apply(ctx, s.Doc, entry.Tx.Patch)
	if err != nil {
		return err
	}
	s.Doc = doc
	return nil
}

// replayErr names the offending tx when it is known, after the sentinel's
// own text ("patch without base document"): "<err> (tx <hash>)", or err
// itself for an entry without hash.
//
// Concurrency: pure; safe from any goroutine.
func replayErr(entry Entry, err error) error {
	if entry.Hash == "" {
		return err
	}
	return fmt.Errorf("%w (tx %s)", err, entry.Hash)
}
