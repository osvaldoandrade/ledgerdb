package gitrepo

import (
	"context"
	"fmt"
	"path"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// keepOurs re-applies the local final state of every conflicting unit on top
// of the tip, in the order the conflicts were met: a document as a new
// transaction (keepLocalDoc), a foreign path as the local tree has it
// (keepLocalPath). The local intermediate transactions are not on main but
// stay reachable from the conflicts ref.
//
// Requires: localTree is the tree of the local tip the replay started from.
// Errors: the context's error; those of keepLocalDoc and keepLocalPath.
// Concurrency: as replayer.
//
// Time: O(k·(s + x)) | Space: O(s + x), where k is the number of conflicting
// units, s the entries of the directories along the paths of one of them and
// x the size of a document.
func (rp *replayer) keepOurs(ctx context.Context, localTree plumbing.Hash) error {
	ids := ident.NewULIDGenerator()
	for _, unit := range rp.conflicted {
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		if unit.foreign {
			err = rp.keepLocalPath(ctx, unit, localTree)
		} else {
			err = rp.keepLocalDoc(ctx, unit, localTree, ids)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// keepLocalDoc writes the local final state of a conflicting document as a
// new transaction on top of the remote head of its stream, in a commit
// "ledgerdb tx <new id>": a put of the local snapshot, or a delete when the
// local side deleted the document, chained to the remote head in append
// mode, and stored both as the stream head and as the state entry. Nothing
// is written when the tip already holds the same final content.
//
// Requires: localTree holds the stream, and its final state is
// materialized: the state entry, or a stream head that carries the whole
// document.
// Guarantees: the stream keeps a valid hash chain, and the new transaction
// is later than both heads (nextTxTimestamp), so tx file names stay in
// order.
// Errors: "keep local version of <key>: ..." wrapping errStateUnavailable
// when the local state needs patches replayed, or a read error; "keep local
// version of <key>: local stream is missing"; those of the id generator, the
// TxV3 encoder, the tree writer and the commit.
// Concurrency: as replayer; ids belongs to the resolution.
//
// Time: O(s + x) | Space: O(s + x), where s is the entries of the
// directories along the stream's paths and x the size of the document.
func (rp *replayer) keepLocalDoc(ctx context.Context, unit syncUnit, localTree plumbing.Hash, ids *ident.ULIDGenerator) error {
	local, err := rp.trees.finalDocState(localTree, unit.key)
	if err != nil {
		return fmt.Errorf("keep local version of %s: %w", unit.key, err)
	}
	if !local.present {
		return fmt.Errorf("keep local version of %s: local stream is missing", unit.key)
	}
	remoteHead, remoteFound, err := rp.trees.headTx(rp.tipTree, domain.DocumentsRoot+"/"+unit.key)
	if err != nil {
		return fmt.Errorf("keep local version of %s: %w", unit.key, err)
	}
	if remote, err := rp.trees.finalDocState(rp.tipTree, unit.key); err == nil && local.sameContent(remote) {
		return nil
	}

	txID, err := ids.NewID()
	if err != nil {
		return err
	}
	tx := domain.Transaction{
		TxID:       txID,
		Timestamp:  nextTxTimestamp(local.tx.Timestamp, remoteHead.tx.Timestamp),
		Collection: local.tx.Collection,
		DocID:      local.tx.DocID,
		Op:         domain.TxOpPut,
		Snapshot:   local.snapshot,
	}
	if local.deleted {
		tx.Op, tx.Snapshot = domain.TxOpDelete, nil
	}
	if remoteFound && rp.store.historyMode() != domain.HistoryModeAmend {
		tx.ParentHash = remoteHead.hash
	}
	edits, err := rp.docTxEdits(unit.key, tx)
	if err != nil {
		return err
	}
	tree, err := rp.applyEdits(edits)
	if err != nil {
		return err
	}
	hash, err := rp.commitResolution(ctx, tree, txID)
	if err != nil {
		return err
	}
	rp.tip, rp.tipTree = hash, tree
	return nil
}

// docTxEdits returns the edits that make tx the head of the stream at key
// and its state entry, in the layout PutTx writes: under documents/<key>,
// the tx file in tx/ (<unixnano>_<op>.txpb in append mode, current.txpb in
// amend mode) and HEAD naming it; under state/<key>, the same bytes as
// tx/current.txpb and HEAD naming that.
//
// Errors: those of txv3.Encode and of storing the blobs.
// Why one blob for both: readers ignore ParentHash in state/, so the state
// entry can reuse the stream's tx bytes, and git stores them once.
//
// Time: O(x) | Space: O(x), where x is the size of the encoded transaction.
func (rp *replayer) docTxEdits(key string, tx domain.Transaction) ([]pathEdit, error) {
	data, err := txv3.Encode(tx)
	if err != nil {
		return nil, err
	}
	w := treeWriter{trees: rp.trees, storer: rp.repo.Storer, written: &rp.written}
	txBlob, err := w.storeBlob(data)
	if err != nil {
		return nil, err
	}
	fileName := domain.TxCompactFile
	if rp.store.historyMode() != domain.HistoryModeAmend {
		fileName = fmt.Sprintf("%d_%s%s", tx.Timestamp, tx.Op.String(), domain.TxFileExt)
	}
	streamHead, err := w.storeBlob([]byte(path.Join(domain.TxDirName, fileName) + "\n"))
	if err != nil {
		return nil, err
	}
	stateHead, err := w.storeBlob([]byte(path.Join(domain.TxDirName, domain.TxCompactFile) + "\n"))
	if err != nil {
		return nil, err
	}
	stream := domain.DocumentsRoot + "/" + key
	state := domain.StateRoot + "/" + key
	regular := func(hash plumbing.Hash) *object.TreeEntry {
		return &object.TreeEntry{Mode: filemode.Regular, Hash: hash}
	}
	return []pathEdit{
		{path: stream + "/" + domain.TxDirName + "/" + fileName, entry: regular(txBlob)},
		{path: stream + "/" + domain.StreamHeadFile, entry: regular(streamHead)},
		{path: state + "/" + domain.TxDirName + "/" + domain.TxCompactFile, entry: regular(txBlob)},
		{path: state + "/" + domain.StreamHeadFile, entry: regular(stateHead)},
	}, nil
}

// keepLocalPath gives a conflicting path outside the document layout its
// local version, present or removed, in a commit "ledgerdb tx sync
// keep-local <path>". Nothing is written when the tip already has it.
//
// Errors: those of reading the local version, writing the tree and the
// commit.
// Concurrency: as replayer.
//
// Time: O(s·log s) | Space: O(s), where s is the entries of the directories
// along the path.
func (rp *replayer) keepLocalPath(ctx context.Context, unit syncUnit, localTree plumbing.Hash) error {
	local, err := rp.trees.version(localTree, unit)
	if err != nil {
		return err
	}
	tree, err := rp.applyEdits(editsTo(unit, local))
	if err != nil || tree == rp.tipTree {
		return err
	}
	hash, err := rp.commitResolution(ctx, tree, "sync keep-local "+unit.key)
	if err != nil {
		return err
	}
	rp.tip, rp.tipTree = hash, tree
	return nil
}

// nextTxTimestamp returns the time of a new transaction in Unix nanoseconds:
// now, or one past the latest of previous when that is not before now, so
// that tx file names (<unixnano>_<op>.txpb) sort after both sides' heads
// even when the clocks disagree.
//
// Time: O(n) | Space: O(1), where n is len(previous).
func nextTxTimestamp(previous ...int64) int64 {
	ts := time.Now().UnixNano()
	for _, p := range previous {
		if ts <= p {
			ts = p + 1
		}
	}
	return ts
}
