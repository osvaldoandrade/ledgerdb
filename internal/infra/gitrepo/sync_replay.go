package gitrepo

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
)

// Replay implements remoteapp.Integration: the commits only local main has
// are rewritten on top of the tip, oldest first (replayCommit), take
// deciding for every unit one of them changed whether the change is
// applied. Without such commits (any relation but Diverged) nothing runs.
//
// Guarantees: the result is the number of commits rewritten, which the
// reflog line of MoveMain repeats. After it, the side remoteapp.Local reads
// local main. The rewritten commits and their trees are held, not written:
// they reach the repository when MoveMain runs, and not at all when it
// does not (recorder, which also says when it writes earlier).
// Errors: the context's error; errNonLinearHistory (matching
// domain.ErrSyncConflict) for a local merge commit; those of Relate, of
// reading and writing trees and of writing the commits.
// Concurrency: as integration; take runs on the same goroutine, and may
// call HeadTx.
//
// Time: O(r·(s·log s + u)) | Space: O(s + u + b), where r is the number of
// local-only commits, u the units one of them changes, s the entries of
// the directories along the paths of those units and b the objects held
// for the write (at most maxHeldBytes), with what replayCommit says of
// directories larger than the cache of the reader; plus Relate's, and
// integratedTree's for a commit without parent.
func (in *integration) Replay(ctx context.Context, take func(remoteapp.Change) bool) (int, error) {
	if _, err := in.Relate(ctx); err != nil {
		return 0, err
	}
	if in.rel.kind != relDiverged && in.rel.kind != relUnrelated {
		return 0, nil
	}
	commits, err := localOnlyCommits(ctx, in.repo, in.rel, in.local)
	if err != nil || len(commits) == 0 {
		return 0, err
	}
	in.chain, in.localTree = commits, commits[len(commits)-1].TreeHash
	var previous *object.Commit
	for _, commit := range commits {
		if err := in.replayCommit(ctx, commit, previous, take); err != nil {
			return 0, err
		}
		previous = commit
	}
	in.child, in.parent = plumbing.ZeroHash, plumbing.ZeroHash
	return in.replayed, nil
}

// replayCommit applies one local commit on top of the tip, unit by unit.
// For each unit the commit changed it tells take what the tip holds of it:
// the unit as the commit left it (Applied), or as the commit found it
// (Untouched: origin did not touch it since the histories parted), and
// applies the change when take says so. The commit is rewritten only when
// what was taken changes the tip.
//
// Requires: previous is the commit replayed before this one, nil for the
// first.
// Guarantees: the changes of a commit are listed against its parent. A
// commit without parent (the amend mode: every write is a new root that
// holds the whole tree) is listed against the last tree of origin local
// main was built on, when the repository records one (integratedTree), so
// that a document the local side did not touch since is no change of the
// commit, and nothing it could conflict with or overwrite; a unit it does
// change is still held against nothing (Untouched means the tip has no such
// unit). Without a recorded tree every unit the commit holds is a change.
// Errors: the context's error; those of reading and writing trees and of
// writing the commit.
// Concurrency: as integration.
//
// Time: O(s·log s + u) | Space: O(s + u), where u is the units the commit
// changes and s the entries of the directories along their paths, in the
// commit, its parent and the tip: each directory is decoded once, sorted
// for the listing of the changes and for the tree written, and each unit
// looked up in it in constant time once the directory has its index
// (treeReader.find). That holds while those directories fit the cache of
// the reader together (maxCachedTreeEntries, about 65,000 entries): past
// it the cache is emptied and a directory is decoded again whenever the
// lookups come back to it, O(u·s) at worst, for a commit that changes many
// documents of two directories that large. Plus integratedTree's for a
// commit without parent.
func (in *integration) replayCommit(ctx context.Context, commit, previous *object.Commit, take func(remoteapp.Change) bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	parent, err := in.parentTree(commit, previous)
	if err != nil {
		return err
	}
	from := parent
	if len(commit.ParentHashes) == 0 {
		from, in.builtOn = integratedTree(ctx, in.repo, in.gitDir, in.rel, in.remote, in.before)
	}
	units, err := in.trees.changedUnits(from, commit.TreeHash)
	if err != nil {
		return err
	}
	in.child, in.parent = commit.TreeHash, parent

	var edits []treeEdit
	for _, unit := range units {
		paths, n := unitPaths(unit)
		after, err := in.trees.version(commit.TreeHash, paths, n)
		if err != nil {
			return err
		}
		if from != parent && after == (unitVersion{}) {
			// Listed against the recorded tree only: the commit does not hold
			// the unit, which is no change of a commit without parent.
			continue
		}
		before, err := in.trees.version(parent, paths, n)
		if err != nil {
			return err
		}
		tip, err := in.trees.version(in.tipTree, paths, n)
		if err != nil {
			return err
		}
		if take(remoteapp.Change{Unit: unit, Applied: tip == after, Untouched: tip == before}) {
			edits = appendEdits(edits, paths, n, after)
		}
	}
	if len(edits) == 0 {
		return nil
	}

	tree, err := in.edit(edits)
	if err != nil || tree == in.tipTree {
		return err
	}
	hash, err := in.commitReplayed(ctx, commit, tree)
	if err != nil {
		return err
	}
	in.tip, in.tipTree = hash, tree
	in.replayed++
	return nil
}

// parentTree returns the tree of commit's first parent, or the zero hash for
// a commit without parent (amend mode), which treeReader reads as an empty
// tree. The parent is previous, the commit replayed before, for every
// commit but the first, whose parent is read.
//
// Errors: go-git's, wrapped with the hash of the parent.
//
// Time: O(1) | Space: O(1): one object read at most.
func (in *integration) parentTree(commit, previous *object.Commit) (plumbing.Hash, error) {
	if len(commit.ParentHashes) == 0 {
		return plumbing.ZeroHash, nil
	}
	if previous != nil && previous.Hash == commit.ParentHashes[0] {
		return previous.TreeHash, nil
	}
	parent, err := in.repo.CommitObject(commit.ParentHashes[0])
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("read commit %s: %w", commit.ParentHashes[0], err)
	}
	return parent.TreeHash, nil
}

// appendEdits appends to edits the ones that give the first n of paths the
// entries version holds: set the present ones, remove the absent ones.
//
// Requires: paths and n are unitPaths' for the unit version was read for.
//
// Time: O(1) | Space: O(1) amortized: at most two edits.
func appendEdits(edits []treeEdit, paths [2]string, n int, version unitVersion) []treeEdit {
	for i, p := range paths[:n] {
		edit := treeEdit{Path: p}
		if version[i].present {
			edit.Hash, edit.Mode = version[i].hash, version[i].mode
		}
		edits = append(edits, edit)
	}
	return edits
}

// HeadTx implements remoteapp.Integration: the transaction HEAD names in
// dir on side, undecoded (treeReader.headTx). The sides remoteapp.Commit
// and Parent read the commit Replay is rewriting, and remoteapp.Local reads
// local main once Replay ran; outside those they hold nothing. It does not
// consult ctx: each call reads a few objects of the local repository.
//
// Requires: side is one of the four sides.
// Errors: those of treeReader.headTx.
// Concurrency: as integration.
//
// Time: see treeReader.headTx.
func (in *integration) HeadTx(_ context.Context, side remoteapp.Side, dir string) (chain.TxBlob, bool, error) {
	root := [...]plumbing.Hash{
		remoteapp.Local:  in.localTree,
		remoteapp.Tip:    in.tipTree,
		remoteapp.Commit: in.child,
		remoteapp.Parent: in.parent,
	}[side]
	return in.trees.headTx(root, dir)
}

// edit builds the tree that is the tip's tree with edits applied and
// returns its hash; the tip does not move. It is the tree editor of the
// package with the policy of a replay: base trees from the reader of the
// integration, what it stores held by the recorder until main moves, and a
// file standing where a directory is needed kept, the edit failing
// instead.
//
// Errors: those of treeEditor.apply, worded as a replay reports them.
//
// Time: O(e·c + s·log s) | Space: O(e·c + s), where e is the number of
// edits, c the components of an edit path and s the entries of the
// directories along the edited paths.
func (in *integration) edit(edits []treeEdit) (plumbing.Hash, error) {
	return treeEditor{objects: &in.wrote, trees: in.trees, keepFiles: true}.apply(in.tipTree, edits)
}

// commitReplayed rewrites original on top of the tip with tree and returns
// the new commit. An unsigned rewrite keeps the author, the committer's
// name and email, the message and the encoding; the committer time is now.
//
// The rewrite is a new commit, so the original signature cannot carry over:
// a signed original is signed again (with --sign-key when given, otherwise
// git's default signing key) even when this sync was not asked to sign, so
// that publishing never strips signatures from local work. A signed rewrite
// is made by `git commit-tree -S` and keeps less: the author, whole, and
// the committer's name and email (replayedCommit), with the message
// "ledgerdb tx <id>". That is the original message for a commit of
// LedgerDB's own; a signed commit made outside LedgerDB comes out as
// "ledgerdb tx <its message>" (txIDFromMessage), and no rewrite made by git
// carries the encoding header.
//
// Errors: those of storeCommit, or of signedCommit.
// Concurrency: as integration.
//
// Time: O(m) | Space: O(m), where m is the size of the commit; a signed one
// runs one git process.
func (in *integration) commitReplayed(ctx context.Context, original *object.Commit, tree plumbing.Hash) (plumbing.Hash, error) {
	if in.store.options.SignCommits || original.PGPSignature != "" {
		return in.signedCommit(ctx, tree, txIDFromMessage(original.Message), replayedCommit(original, time.Now()))
	}
	return in.storeCommit(&object.Commit{
		Author: original.Author,
		Committer: object.Signature{
			Name:  original.Committer.Name,
			Email: original.Committer.Email,
			When:  time.Now().UTC(),
		},
		Message:      original.Message,
		TreeHash:     tree,
		ParentHashes: []plumbing.Hash{in.tip},
		Encoding:     original.Encoding,
	})
}

// commitResolution writes a commit of LedgerDB's own with tree on top of the
// tip: "ledgerdb tx <txID>", by ledgerdb <ledgerdb@local> as author and
// committer, now; signed when the store signs its commits.
//
// Errors: those of storeCommit, or of signedCommit.
// Concurrency: as integration.
//
// Time: O(m) | Space: O(m), where m is the size of the commit; a signed one
// runs one git process.
func (in *integration) commitResolution(ctx context.Context, tree plumbing.Hash, txID string) (plumbing.Hash, error) {
	if in.store.options.SignCommits {
		return in.signedCommit(ctx, tree, txID, ledgerCommit(time.Now()))
	}
	sig := object.Signature{Name: "ledgerdb", Email: "ledgerdb@local", When: time.Now().UTC()}
	return in.storeCommit(&object.Commit{
		Author:       sig,
		Committer:    sig,
		Message:      "ledgerdb tx " + txID,
		TreeHash:     tree,
		ParentHashes: []plumbing.Hash{in.tip},
	})
}

// signedCommit writes a signed commit of tree on top of the tip, by who,
// with `git commit-tree -S` (Store.commitTree, with no git setting of its
// own), message "ledgerdb tx <txID>", and records it among the objects
// written.
//
// Guarantees: what the integration holds is written first: git reads the
// tree and the parent from the repository, and writes the commit there. So
// a replay that signs leaves its objects in the repository also when main
// does not move in the end; no ref names them, and gc prunes them.
// Errors: those of recorder.flush; those of commitTree: the git program
// missing, or failing to sign.
// Concurrency: as integration; the git process writes the commit object
// into the repository.
//
// Time: O(b) | Space: O(1), where b is the size of the objects held: their
// write, and one git process.
func (in *integration) signedCommit(ctx context.Context, tree plumbing.Hash, txID string, who commitIdentity) (plumbing.Hash, error) {
	if err := in.wrote.flush(); err != nil {
		return plumbing.ZeroHash, err
	}
	parent := plumbing.NewHashReference(plumbing.ReferenceName(mainRefName), in.tip)
	hash, err := in.store.commitTree(ctx, tree, parent, txID, who, 0)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	in.wrote.written = append(in.wrote.written, hash)
	return hash, nil
}

// storeCommit encodes commit and stores it with the other objects of the
// integration, held until main moves (recorder).
//
// Errors: go-git's, wrapped, for a commit that does not encode; those of
// recorder.SetEncodedObject.
//
// Time: O(m) | Space: O(m), where m is the size of the encoded commit.
func (in *integration) storeCommit(commit *object.Commit) (plumbing.Hash, error) {
	obj := in.wrote.NewEncodedObject()
	if err := commit.Encode(obj); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("encode commit: %w", err)
	}
	return in.wrote.SetEncodedObject(obj)
}

// txIDFromMessage recovers the transaction id of a LedgerDB commit message
// ("ledgerdb tx <id>"), so that a signed replay, which writes "ledgerdb tx
// <id>" again, keeps the message. A message of another form comes back
// whole, trimmed: a signed commit made outside LedgerDB is replayed as
// "ledgerdb tx <its message>".
//
// Time: O(n) | Space: O(1), where n is len(message).
func txIDFromMessage(message string) string {
	message = strings.TrimSpace(message)
	return strings.TrimSpace(strings.TrimPrefix(message, "ledgerdb tx "))
}
