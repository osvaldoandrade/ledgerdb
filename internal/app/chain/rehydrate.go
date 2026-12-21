package chain

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// IsSnapshot reports whether tx carries the full document: a PUT or a MERGE
// with a snapshot (written by amend-mode patches and `maintenance snapshot`).
func IsSnapshot(tx domain.Transaction) bool {
	switch tx.Op {
	case domain.TxOpPut:
		return true
	case domain.TxOpMerge:
		return len(tx.Snapshot) > 0
	default:
		return false
	}
}

// IsSelfContained reports whether tx alone determines the document state (a
// snapshot or a tombstone). Replay never needs anything older than it.
func IsSelfContained(tx domain.Transaction) bool {
	return IsSnapshot(tx) || tx.Op == domain.TxOpDelete
}

// StopAtSelfContained is the default walk limit: stop at the newest entry that
// replay can start from.
func StopAtSelfContained(entries []Entry) bool {
	return len(entries) > 0 && IsSelfContained(entries[len(entries)-1].Tx)
}

// BaseIndex returns the position of the newest self-contained entry of a
// newest-first chain, or the last position (the root) when there is none.
func BaseIndex(chain []Entry) int {
	for i := range chain {
		if IsSelfContained(chain[i].Tx) {
			return i
		}
	}
	return len(chain) - 1
}

// State is the document state at the head of a replayed chain.
type State struct {
	// Doc is the document; nil when it is deleted or was never written.
	Doc []byte
	// Deleted reports that the head state is a tombstone.
	Deleted bool
	// Head is the newest entry of the chain.
	Head Entry
}

// Rehydrate returns the document state at chain[0], the head of a newest-first
// chain. Replay starts at the newest self-contained entry, so the cost is
// bounded by the distance to the last snapshot and nothing older is evaluated.
func Rehydrate(ctx context.Context, chain []Entry, patcher Patcher) (State, error) {
	if len(chain) == 0 {
		return State{}, ErrNoTxs
	}
	return replay(ctx, chain[:BaseIndex(chain)+1], patcher)
}

// Replay applies every entry of a newest-first chain from the oldest one and
// fails on the first transaction that cannot be applied, even when a later
// snapshot would hide it. Integrity checks use it to prove the whole history.
func Replay(ctx context.Context, chain []Entry, patcher Patcher) (State, error) {
	if len(chain) == 0 {
		return State{}, ErrNoTxs
	}
	return replay(ctx, chain, patcher)
}

func replay(ctx context.Context, chain []Entry, patcher Patcher) (State, error) {
	var state State
	for i := len(chain) - 1; i >= 0; i-- {
		if err := ctx.Err(); err != nil {
			return State{}, err
		}
		entry := chain[i]
		tx := entry.Tx
		switch tx.Op {
		case domain.TxOpPut:
			state.Doc, state.Deleted = tx.Snapshot, false
		case domain.TxOpDelete:
			state.Doc, state.Deleted = nil, true
		case domain.TxOpMerge:
			if len(tx.Snapshot) > 0 {
				state.Doc, state.Deleted = tx.Snapshot, false
				continue
			}
			if len(tx.Patch) == 0 {
				return State{}, replayErr(entry, domain.ErrMissingPayload)
			}
			doc, err := applyPatch(ctx, state, entry, patcher, ErrMergeWithoutBase)
			if err != nil {
				return State{}, err
			}
			state.Doc = doc
		case domain.TxOpPatch:
			doc, err := applyPatch(ctx, state, entry, patcher, ErrPatchWithoutBase)
			if err != nil {
				return State{}, err
			}
			state.Doc = doc
		default:
			return State{}, replayErr(entry, domain.ErrInvalidOp)
		}
	}
	state.Head = chain[0]
	return state, nil
}

func applyPatch(ctx context.Context, state State, entry Entry, patcher Patcher, withoutBase error) ([]byte, error) {
	if patcher == nil {
		return nil, ErrPatcherRequired
	}
	if state.Deleted {
		return nil, replayErr(entry, ErrPatchAfterDelete)
	}
	if state.Doc == nil {
		return nil, replayErr(entry, withoutBase)
	}
	return patcher.Apply(ctx, state.Doc, entry.Tx.Patch)
}

// replayErr keeps the historical messages ("patch without base document")
// while naming the offending tx when it is known.
func replayErr(entry Entry, err error) error {
	if entry.Hash == "" {
		return err
	}
	return fmt.Errorf("%w (tx %s)", err, entry.Hash)
}
