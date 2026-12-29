package gitrepo

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
)

// What a resolution writes on the tip of an integration. Which units are
// resolved, and with which transaction, is the use case's to decide
// (internal/app/remote); here are the two commits it can ask for.

// WriteTx implements remoteapp.Integration: write, the next transaction of
// a document as a resolution built it, becomes the head of its stream and
// its state entry on top of the tip, in a commit "ledgerdb tx <tx id>".
//
// Guarantees: the files are the ones PutTx writes for the same write
// (Store.writeTxBlobs, the one place that knows the layout of a stream):
// under write.StreamPath, the tx file in tx/ (<unixnano>_<op>.txpb in
// append mode, current.txpb in amend mode) and HEAD naming it; under
// write.StatePath, tx/current.txpb and HEAD naming that. The tip moves to
// the commit.
// Errors: those of storing the blobs, of the tree editor and of the commit.
// Concurrency: as integration.
//
// Time: O(s·log s + x) | Space: O(s + x), where s is the entries of the
// directories along the paths of the document and x the size of the
// transaction.
func (in *integration) WriteTx(ctx context.Context, write chain.TxWrite) error {
	edits, err := in.store.writeTxBlobs(&in.wrote, write)
	if err != nil {
		return err
	}
	tree, err := in.edit(edits)
	if err != nil {
		return err
	}
	hash, err := in.commitResolution(ctx, tree, write.Tx.TxID)
	if err != nil {
		return err
	}
	in.tip, in.tipTree = hash, tree
	return nil
}

// KeepLocal implements remoteapp.Integration: unit, a path outside the
// document layout, gets the version local main has of it, present or
// removed, in a commit "ledgerdb tx sync keep-local <path>". Nothing is
// written when the tip already has it.
//
// Requires: Replay ran, so the tree of local main is known.
// Errors: those of reading the local version, of the tree editor and of the
// commit.
// Concurrency: as integration.
//
// Time: O(s·log s) | Space: O(s), where s is the entries of the directories
// along the path.
func (in *integration) KeepLocal(ctx context.Context, unit remoteapp.Unit) error {
	paths, n := unitPaths(unit)
	local, err := in.trees.version(in.localTree, paths, n)
	if err != nil {
		return err
	}
	tree, err := in.edit(appendEdits(nil, paths, n, local))
	if err != nil || tree == in.tipTree {
		return err
	}
	hash, err := in.commitResolution(ctx, tree, "sync keep-local "+unit.Key)
	if err != nil {
		return err
	}
	in.tip, in.tipTree = hash, tree
	return nil
}
