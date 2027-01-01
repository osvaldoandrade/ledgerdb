package remote

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// errStateUnavailable means the final state of a conflicting document
// cannot be read without replaying patches, which the "ours" resolution
// does not do; keepDoc returns it wrapped.
var errStateUnavailable = errors.New("document state cannot be materialized without replaying patches")

// integrate brings origin's main, remote, into local main as their relation
// asks: nothing when they are the same, a fast-forward when local main is
// behind, nothing but a push when it is ahead, and a replay of the local
// commits when the histories diverged (replay). It returns the commit a
// push must send, "" when origin has everything.
//
// Requires: in is the integration of remote; policy is a parsed policy.
// Guarantees: result records local main as the integration read it, then
// what moved it, also when an error is returned: a main that moved while
// the flush that makes the move durable failed (domain.ErrDurabilityUnknown)
// is recorded as moved, and nothing is pushed.
// Errors: those of Relate, MoveMain and replay.
// Concurrency: as Integration.
//
// Time: O(d + r) | Space: O(d + r), where d is the commits the relation
// walks and r the cost of the replay.
func (s *Service) integrate(ctx context.Context, in Integration, remote string, policy domain.ConflictPolicy, result *domain.SyncResult) (push string, err error) {
	local := in.Local()
	if local != "" {
		result.LocalHead = local
	}
	relation, err := in.Relate(ctx)
	if err != nil {
		return "", err
	}
	switch relation {
	case Same:
		return "", nil
	case Ahead:
		return local, nil
	case Behind:
		head, err := in.MoveMain(ctx)
		if err != nil && !errors.Is(err, domain.ErrDurabilityUnknown) {
			return "", err
		}
		result.LocalHead, result.FastForwarded = head, true
		return "", err
	}
	return s.replay(ctx, in, remote, policy, result)
}

// replay rewrites the local commits on top of origin's main unit by unit
// (take), settles the conflicts the replay met under policy (settle) and
// moves local main to the result.
//
// Guarantees: a unit only the local side changed is replayed and one both
// sides changed is a conflict; under ConflictFail main does not move, and
// what the replay built is dropped with the integration, which writes it
// only when main moves (Integration.MoveMain): a sync refused for its
// conflicts leaves the ref of settle and nothing else. result gets the
// number of commits replayed, when there are any, then the conflicts, their
// ref and their resolution, in that order, so a failure leaves in it what
// was done.
// Errors: those of Replay, settle and MoveMain; ErrMainMoved among them,
// which Sync answers with another pass, and domain.ErrDurabilityUnknown,
// wrapped, which comes with result.LocalHead at the main that moved.
// Concurrency: as Integration.
//
// Time: O(r + k) | Space: O(r + k), where r is the cost of rewriting the
// local commits and k that of settling the conflicts.
func (s *Service) replay(ctx context.Context, in Integration, remote string, policy domain.ConflictPolicy, result *domain.SyncResult) (string, error) {
	var met conflicts
	replayed, err := in.Replay(ctx, func(change Change) bool { return s.take(ctx, in, &met, change) })
	if err != nil {
		return "", err
	}
	if replayed > 0 {
		result.Replayed = replayed
	}
	if len(met.units) > 0 {
		if err := s.settle(ctx, in, &met, remote, policy, result); err != nil {
			return "", err
		}
	}
	head, err := in.MoveMain(ctx)
	if err != nil && !errors.Is(err, domain.ErrDurabilityUnknown) {
		return "", err
	}
	result.LocalHead = head
	if err != nil || head == remote {
		return "", err
	}
	return head, nil
}

// conflicts are the units of one replay that both sides changed.
//
// Invariants: list and units are parallel, one entry per unit in the order
// met, and seen holds their keys; seen is nil until the first conflict.
type conflicts struct {
	list  []domain.SyncConflict // as the result reports them
	units []Unit                // the unit of each, at the same index
	seen  map[string]struct{}
}

// take is the conflict rule of a replay: what becomes of one change of a
// local commit, given what the tip holds of its unit. A change the tip
// already holds is skipped; a change to a unit the tip still holds as the
// commit found it is taken, since origin did not touch the unit; anything
// else was changed on both sides, is recorded in met as a conflict, once
// per unit whatever the number of commits that touch it, and is not taken.
//
// Guarantees: a conflicting document is named after the head transaction of
// its stream on the first of three sides that has one: the commit's, its
// parent's, then the tip's; a path outside the document layout by its path
// alone.
// Concurrency: called by Integration.Replay, on the goroutine of the
// integration.
//
// Time: O(1) for a change that is no conflict, O(x) for the first conflict
// of a unit, where x is the size of the head transactions read to name it |
// Space: O(x).
func (s *Service) take(ctx context.Context, in Integration, met *conflicts, change Change) bool {
	switch {
	case change.Applied:
		return false
	case change.Untouched:
		return true
	}
	unit := change.Unit
	if _, ok := met.seen[unit.Key]; ok {
		return false
	}
	if met.seen == nil {
		met.seen = make(map[string]struct{})
	}
	met.seen[unit.Key] = struct{}{}
	conflict := domain.SyncConflict{Stream: unit.Key}
	if !unit.Foreign {
		for _, side := range [...]Side{Commit, Parent, Tip} {
			if tx, ok := s.anyHead(ctx, in, side, unit.Key); ok {
				conflict.Collection, conflict.DocID = tx.Collection, tx.DocID
				break
			}
		}
	}
	met.list = append(met.list, conflict)
	met.units = append(met.units, unit)
	return false
}

// settle applies policy to the conflicts of a replay, once the local tip is
// saved: ConflictFail stops with a *domain.SyncConflictError,
// ConflictTheirs keeps origin's version of the conflicting units (the
// replay did not take their changes), and ConflictOurs writes their local
// final state on top of the tip (keepOurs).
//
// Requires: met holds at least one conflict; remote is origin's main.
// Guarantees: result records the conflicts, then their ref, then the
// resolution, in that order, each replacing what an earlier pass left. The
// ref is saved before main can move, so every local commit stays reachable
// whatever the resolution. It is one ref for a local main that keeps
// growing under a conflict nobody settles (Integration.SaveLocal), not one
// for each sync that is refused.
// Errors: under ConflictFail, the *domain.SyncConflictError (matching
// domain.ErrSyncConflict) that names the conflicts, the ref and both heads,
// and says whether the repository is in the amend mode; those of SaveLocal
// (domain.ErrDurabilityUnknown, wrapped, comes with the ref in result: it
// is made, and only its flush failed) and of keepOurs.
// Concurrency: as Integration.
//
// Time: O(c + k) | Space: O(c + k), where c is the cost of saving the ref
// and k that of keepOurs.
func (s *Service) settle(ctx context.Context, in Integration, met *conflicts, remote string, policy domain.ConflictPolicy, result *domain.SyncResult) error {
	result.Conflicts, result.ConflictsRef, result.Resolution = met.list, "", ""
	ref, err := in.SaveLocal(ctx)
	if err != nil && !errors.Is(err, domain.ErrDurabilityUnknown) {
		return err
	}
	result.ConflictsRef = ref
	if err != nil {
		return err
	}
	if policy == domain.ConflictFail {
		return &domain.SyncConflictError{
			Conflicts:  met.list,
			Ref:        ref,
			LocalHead:  in.Local(),
			RemoteHead: remote,
			AmendMode:  s.mode == domain.HistoryModeAmend,
		}
	}
	result.Resolution = policy
	if policy != domain.ConflictOurs {
		return nil
	}
	return s.keepOurs(ctx, in, met.units)
}

// keepOurs re-applies the local final state of every conflicting unit on
// top of the tip, in the order the conflicts were met: a document as a new
// transaction (keepDoc), a path outside the document layout as local main
// has it (Integration.KeepLocal). The local intermediate transactions are
// not on main but stay reachable from the conflicts ref.
//
// Errors: the context's error; those of keepDoc and KeepLocal.
// Concurrency: as Integration.
//
// Time: O(k·w) | Space: O(w), where k is len(units) and w the cost of one
// resolution.
func (s *Service) keepOurs(ctx context.Context, in Integration, units []Unit) error {
	for _, unit := range units {
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		if unit.Foreign {
			err = in.KeepLocal(ctx, unit)
		} else {
			err = s.keepDoc(ctx, in, unit.Key)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// keepDoc writes the local final state of the conflicting document at key
// as the next transaction of its stream on the tip: a put of the local
// snapshot, or a delete when the local side deleted the document, with the
// schema version the local state was validated against, completed by
// domain.NextTx as every write of a stream is, and stored both as the
// stream head and as the state entry. Nothing is written when the tip
// already holds the same final content.
//
// Requires: local main holds the document, and its final state is
// materialized: the state entry, or a stream head that carries the whole
// document.
// Guarantees: the stream keeps a valid hash chain (the transaction names
// origin's head as its parent in the append mode, none in the amend mode),
// and the transaction is later than both heads (laterThan), so the names of
// the tx files stay in order. Nothing is written after an error but
// WriteTx's own: a side that cannot be read stops the resolution before it.
// Errors: errStateUnavailable when the local state needs patches replayed,
// or a read or decoding error of either side, wrapped with the key; an
// error that names the key when local main has no such document; those of
// the id generator, of the encoder and of WriteTx, as they are.
// Concurrency: as Integration; the clock and the id generator are the
// process's.
// Why one encoding for both entries: readers ignore ParentHash in state/,
// so the state entry reuses the stream's bytes and git stores them once.
// Why a tip whose state needs patches replayed is no error, where the same
// state of local main is: the local state is what the transaction carries,
// the tip's is only compared with it, to save a transaction that would
// change nothing. A tip that cannot be compared is written on like one
// that differs, which costs at most that transaction. A tip that cannot be
// read is another matter: a resolution written over it would stand on a
// document nobody looked at.
//
// Time: O(x) | Space: O(x), where x is the size of the document, plus the
// reads and the write of the integration.
func (s *Service) keepDoc(ctx context.Context, in Integration, key string) error {
	local, err := s.finalState(ctx, in, Local, key)
	if err != nil {
		return fmt.Errorf("keep local version of %s: %w", key, err)
	}
	if !local.present {
		return fmt.Errorf("keep local version of %s: local stream is missing", key)
	}
	stream := domain.DocumentsRoot + "/" + key
	theirs, raw, found, err := s.head(ctx, in, Tip, stream)
	if err != nil {
		return fmt.Errorf("keep local version of %s: %w", key, err)
	}
	switch remote, err := s.finalState(ctx, in, Tip, key); {
	case errors.Is(err, errStateUnavailable):
	case err != nil:
		return fmt.Errorf("keep local version of %s: %w", key, err)
	case local.sameContent(remote):
		return nil
	}

	id, err := s.ids.NewID()
	if err != nil {
		return err
	}
	tx := domain.Transaction{
		Collection:    local.tx.Collection,
		DocID:         local.tx.DocID,
		Op:            domain.TxOpPut,
		Snapshot:      local.snapshot,
		SchemaVersion: local.tx.SchemaVersion,
	}
	if local.deleted {
		tx.Op, tx.Snapshot = domain.TxOpDelete, nil
	}
	parent := ""
	if found {
		parent = domain.TxHash(raw)
	}
	tx = domain.NextTx(tx, id, laterThan(s.clock.Now(), local.tx.Timestamp, theirs.Timestamp), parent, s.mode)
	data, err := s.encoder.Encode(tx)
	if err != nil {
		return err
	}
	return in.WriteTx(ctx, chain.TxWrite{
		StreamPath:   stream,
		TxBytes:      data,
		TxHash:       domain.TxHash(data),
		Tx:           tx,
		HistoryMode:  s.mode,
		StatePath:    domain.StateRoot + "/" + key,
		StateTxBytes: data,
	})
}

// laterThan returns now, or one nanosecond past the latest of previous
// (Unix nanoseconds) when that is not before now, so that a transaction
// stamped with the result sorts after both sides' heads by its file name
// (<unixnano>_<op>.txpb) even when the clocks of the writers disagree.
//
// Time: O(n) | Space: O(1), where n is len(previous).
func laterThan(now time.Time, previous ...int64) time.Time {
	for _, p := range previous {
		if now.UnixNano() <= p {
			now = time.Unix(0, p+1)
		}
	}
	return now
}

// head reads and decodes the transaction HEAD names in dir, the directory of
// a stream or of a state entry, on side, and returns it with the bytes it
// was decoded from, which hash to the value the next transaction of the
// stream names as its parent. ok is false when dir has no head on side.
//
// Errors: those of HeadTx; the decoder's, wrapped with the path of the
// transaction and marked as damage (chain.Damaged).
//
// Time: O(x) | Space: O(x), where x is the size of the transaction, plus
// the read of the integration.
func (s *Service) head(ctx context.Context, in Integration, side Side, dir string) (tx domain.Transaction, raw []byte, ok bool, err error) {
	blob, ok, err := in.HeadTx(ctx, side, dir)
	if err != nil || !ok {
		return domain.Transaction{}, nil, false, err
	}
	tx, err = s.decoder.Decode(blob.Bytes)
	if err != nil {
		return domain.Transaction{}, nil, false, chain.Damaged(chain.ErrDecode, fmt.Errorf("decode %s: %w", blob.Path, err))
	}
	return tx, blob.Bytes, true, nil
}

// anyHead decodes the state head, or else the stream head, of the document
// at key on side, to name a conflict. Any failure counts as no head.
//
// Time: O(x) | Space: O(x), with x as in head, which it calls twice at most.
func (s *Service) anyHead(ctx context.Context, in Integration, side Side, key string) (domain.Transaction, bool) {
	for _, dir := range [...]string{domain.StateRoot + "/" + key, domain.DocumentsRoot + "/" + key} {
		if tx, _, ok, err := s.head(ctx, in, side, dir); err == nil && ok {
			return tx, true
		}
	}
	return domain.Transaction{}, false
}

// docState is the final state of a document on one side.
//
// Invariants: when present is false nothing else is set (the side has no
// such document); a deleted document has no snapshot; tx is the transaction
// the state was read from.
type docState struct {
	present  bool
	deleted  bool
	snapshot []byte
	tx       domain.Transaction
}

// sameContent reports whether d and other hold the same document: both
// present and deleted, or both present and live with the same snapshot
// bytes. Canonical JSON gives equal documents equal bytes.
//
// Time: O(x) | Space: O(1), where x is the size of the snapshots.
func (d docState) sameContent(other docState) bool {
	if !d.present || !other.present || d.deleted != other.deleted {
		return false
	}
	return d.deleted || bytes.Equal(d.snapshot, other.snapshot)
}

// finalState reads the latest state of the document at key on side: the
// state entry (it always holds a materialized snapshot), or else the stream
// head when that transaction is self-contained. The zero state means the
// side has no such document.
//
// Errors: those of head; errStateUnavailable, wrapped (newDocState), when
// the head found needs patches replayed.
//
// Time: O(x) | Space: O(x), with x as in head, which it calls twice at most.
func (s *Service) finalState(ctx context.Context, in Integration, side Side, key string) (docState, error) {
	for _, dir := range [...]string{domain.StateRoot + "/" + key, domain.DocumentsRoot + "/" + key} {
		tx, _, ok, err := s.head(ctx, in, side, dir)
		if err != nil {
			return docState{}, err
		}
		if ok {
			return newDocState(tx)
		}
	}
	return docState{}, nil
}

// newDocState returns the state a head transaction leaves: deleted for a
// delete, its snapshot, shared and not copied, for a put or a merge that
// carries one.
//
// Errors: errStateUnavailable, wrapped with the collection and the id of
// the document, for a patch, and for a put or a merge without snapshot.
func newDocState(tx domain.Transaction) (docState, error) {
	switch tx.Op {
	case domain.TxOpDelete:
		return docState{present: true, deleted: true, tx: tx}, nil
	case domain.TxOpPut, domain.TxOpMerge:
		if len(tx.Snapshot) > 0 {
			return docState{present: true, snapshot: tx.Snapshot, tx: tx}, nil
		}
	}
	return docState{}, fmt.Errorf("%w: %s/%s", errStateUnavailable, tx.Collection, tx.DocID)
}
