package gitrepo

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// syncUnit is the granularity of conflict detection: one document stream
// (its documents/ and state/ directories together), or one tree path outside
// the document layout.
type syncUnit struct {
	// key is the stream directory relative to the documents/ and state/
	// roots ("users/ab/cd/DOC_<hash>"), or the full path of a foreign entry.
	key string
	// foreign marks a path outside the document layout.
	foreign bool
}

// paths returns the tree paths the unit is made of, in a fixed order that
// unitVersion follows: documents/<key> then state/<key> for a stream, the key
// alone for a foreign path.
//
// Time: O(1) | Space: O(1): at most two short strings.
func (u syncUnit) paths() []string {
	if u.foreign {
		return []string{u.key}
	}
	return []string{domain.DocumentsRoot + "/" + u.key, domain.StateRoot + "/" + u.key}
}

// unitVersion is a unit as one tree holds it: one entry per path of
// syncUnit.paths, in that order. Two versions are the same content when they
// are equal entry by entry (slices.Equal).
type unitVersion []versionEntry

// versionEntry is one path of a unit in one tree: absent, or present with a
// mode and an object hash. It is comparable, so versions compare with ==.
type versionEntry struct {
	present bool
	mode    filemode.FileMode
	hash    plumbing.Hash
}

// replayer rewrites local-only commits on top of the remote tip. Each commit
// keeps its tree edits (tx blobs and stream subtrees are reused by hash, so
// tx bytes and per-document hash chains are unchanged), author and message.
//
// Invariants: tip is the last commit written (the remote tip before the
// first) and tipTree its tree; written lists every object stored, for the
// flush before main moves (syncLooseObjects); conflicts and conflicted are
// parallel, one entry per conflicting unit in the order met, and seen holds
// their keys.
// Concurrency: owned by one integration, which holds the handle repo.
type replayer struct {
	store      *Store                // signing and repository of the writes
	mode       domain.HistoryMode    // the history mode of the commits a resolution writes
	repo       *git.Repository       // the cached handle the integration holds
	trees      *treeReader           // decoded trees, shared by every write of the replay
	tip        plumbing.Hash         // the last commit written
	tipTree    plumbing.Hash         // the tree of tip
	replayed   int                   // local commits rewritten so far
	written    []plumbing.Hash       // every object stored, in order
	conflicts  []domain.SyncConflict // the conflicts, as the result reports them
	conflicted []syncUnit            // the unit of each conflict, at the same index
	seen       map[string]struct{}   // the keys of conflicted
}

// newReplayer returns a replayer of the commits of s whose tip is remote;
// its signed commits are written in the repository of s, and the documents
// a resolution writes follow mode.
//
// Time: O(1) | Space: O(1).
func (s *Store) newReplayer(repo *git.Repository, remote *object.Commit, mode domain.HistoryMode) *replayer {
	return &replayer{
		store:   s,
		mode:    mode,
		repo:    repo,
		trees:   newTreeReader(repo.Storer),
		tip:     remote.Hash,
		tipTree: remote.TreeHash,
		seen:    make(map[string]struct{}),
	}
}

// replay applies one local commit on top of the tip, unit by unit. A unit is
// clean when the tip still has the version the commit started from (the
// remote did not touch it since the histories diverged), and its change is
// applied; a unit the tip already has as the commit left it is a no-op;
// anything else is a conflict and is not applied. The commit is rewritten
// only when it changes the tip.
//
// Guarantees: a conflict is recorded once per unit, whatever the number of
// commits that touch it.
// Errors: the context's error; those of reading and writing trees and of
// writing the commit.
// Concurrency: as replayer.
//
// Time: O(s·log s) | Space: O(s), where s is the entries of the directories
// along the paths the commit changes, in the commit, its parent and the tip.
func (rp *replayer) replay(ctx context.Context, commit *object.Commit) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	parentTree, err := rp.parentTree(commit)
	if err != nil {
		return err
	}
	units, err := rp.trees.changedUnits(parentTree, commit.TreeHash)
	if err != nil {
		return err
	}

	var edits []pathEdit
	for _, unit := range units {
		parent, err := rp.trees.version(parentTree, unit)
		if err != nil {
			return err
		}
		child, err := rp.trees.version(commit.TreeHash, unit)
		if err != nil {
			return err
		}
		base, err := rp.trees.version(rp.tipTree, unit)
		if err != nil {
			return err
		}
		switch {
		case slices.Equal(base, child):
		case slices.Equal(base, parent):
			edits = append(edits, editsTo(unit, child)...)
		default:
			rp.addConflict(unit, commit.TreeHash, parentTree)
		}
	}
	if len(edits) == 0 {
		return nil
	}

	tree, err := rp.applyEdits(edits)
	if err != nil || tree == rp.tipTree {
		return err
	}
	hash, err := rp.commitReplayed(ctx, commit, tree)
	if err != nil {
		return err
	}
	rp.tip, rp.tipTree = hash, tree
	rp.replayed++
	return nil
}

// parentTree returns the tree of commit's first parent, or the zero hash for
// a commit without parent (amend mode), which treeReader reads as an empty
// tree.
//
// Errors: "read commit <hash>: ..." wrapping go-git's error.
//
// Time: O(1) | Space: O(1): one object read.
func (rp *replayer) parentTree(commit *object.Commit) (plumbing.Hash, error) {
	if len(commit.ParentHashes) == 0 {
		return plumbing.ZeroHash, nil
	}
	parent, err := rp.repo.CommitObject(commit.ParentHashes[0])
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("read commit %s: %w", commit.ParentHashes[0], err)
	}
	return parent.TreeHash, nil
}

// editsTo returns the edits that give the unit's paths the entries version
// holds: set the present ones, remove the absent ones.
//
// Requires: version was read for unit, one entry per path.
//
// Time: O(1) | Space: O(1): at most two edits.
func editsTo(unit syncUnit, version unitVersion) []pathEdit {
	paths := unit.paths()
	edits := make([]pathEdit, 0, len(paths))
	for i, p := range paths {
		edit := pathEdit{path: p}
		if version[i].present {
			edit.entry = &object.TreeEntry{Mode: version[i].mode, Hash: version[i].hash}
		}
		edits = append(edits, edit)
	}
	return edits
}

// addConflict records unit as a conflict, once. A document is named after
// the head transaction of its stream in the first of three trees that has
// one: the commit's (child), its parent's, then the tip's; a foreign path is
// named by its path only.
//
// Time: O(s + x) | Space: O(x), where s is the entries of the directories
// along the stream's paths in the three trees and x the size of a head
// transaction.
func (rp *replayer) addConflict(unit syncUnit, child, parent plumbing.Hash) {
	if _, ok := rp.seen[unit.key]; ok {
		return
	}
	rp.seen[unit.key] = struct{}{}
	conflict := domain.SyncConflict{Stream: unit.key}
	if !unit.foreign {
		for _, tree := range [...]plumbing.Hash{child, parent, rp.tipTree} {
			if tx, ok := rp.trees.anyHeadTx(tree, unit.key); ok {
				conflict.Collection, conflict.DocID = tx.Collection, tx.DocID
				break
			}
		}
	}
	rp.conflicts = append(rp.conflicts, conflict)
	rp.conflicted = append(rp.conflicted, unit)
}

// applyEdits writes the tree that is the tip's tree with edits applied
// (treeWriter.apply) and returns its hash; the tip does not move.
//
// Errors: those of treeWriter.apply.
//
// Time: O(e·c + s·log s) | Space: O(e·c + s), with the variables of
// treeWriter.apply.
func (rp *replayer) applyEdits(edits []pathEdit) (plumbing.Hash, error) {
	w := treeWriter{trees: rp.trees, storer: rp.repo.Storer, written: &rp.written}
	return w.apply(rp.tipTree, edits)
}

// commitReplayed rewrites original on top of the tip with tree and returns
// the new commit. The rewrite keeps the author, the committer's name and
// email, the message and the encoding; the committer time is now.
//
// The rewrite is a new commit, so the original signature cannot carry over:
// a signed original is signed again (with --sign-key when given, otherwise
// git's default signing key) even when this sync was not asked to sign, so
// that publishing never strips signatures from local work.
//
// Errors: those of storeCommit, or of signedCommit.
// Concurrency: as replayer.
//
// Time: O(m) | Space: O(m), where m is the size of the commit; a signed one
// runs one git process.
func (rp *replayer) commitReplayed(ctx context.Context, original *object.Commit, tree plumbing.Hash) (plumbing.Hash, error) {
	if rp.store.options.SignCommits || original.PGPSignature != "" {
		return rp.signedCommit(ctx, tree, txIDFromMessage(original.Message), replayedCommit(original, time.Now()))
	}
	return rp.storeCommit(&object.Commit{
		Author: original.Author,
		Committer: object.Signature{
			Name:  original.Committer.Name,
			Email: original.Committer.Email,
			When:  time.Now().UTC(),
		},
		Message:      original.Message,
		TreeHash:     tree,
		ParentHashes: []plumbing.Hash{rp.tip},
		Encoding:     original.Encoding,
	})
}

// commitResolution writes a commit of LedgerDB's own with tree on top of the
// tip: "ledgerdb tx <txID>", by ledgerdb <ledgerdb@local> as author and
// committer, now; signed when the store signs its commits.
//
// Errors: those of storeCommit, or of signedCommit.
// Concurrency: as replayer.
//
// Time: O(m) | Space: O(m), where m is the size of the commit; a signed one
// runs one git process.
func (rp *replayer) commitResolution(ctx context.Context, tree plumbing.Hash, txID string) (plumbing.Hash, error) {
	if rp.store.options.SignCommits {
		return rp.signedCommit(ctx, tree, txID, ledgerCommit(time.Now()))
	}
	sig := object.Signature{Name: "ledgerdb", Email: "ledgerdb@local", When: time.Now().UTC()}
	return rp.storeCommit(&object.Commit{
		Author:       sig,
		Committer:    sig,
		Message:      "ledgerdb tx " + txID,
		TreeHash:     tree,
		ParentHashes: []plumbing.Hash{rp.tip},
	})
}

// signedCommit writes a signed commit of tree on top of the tip, by who,
// with `git commit-tree -S` (Store.commitTree, with no git setting of its
// own), message "ledgerdb tx <txID>", and records it in written.
//
// Errors: those of commitTree: the git program missing, or failing to sign.
// Concurrency: as replayer; the git process writes the commit object into
// the repository.
//
// Time: O(1) | Space: O(1): one git process.
func (rp *replayer) signedCommit(ctx context.Context, tree plumbing.Hash, txID string, who commitIdentity) (plumbing.Hash, error) {
	parent := plumbing.NewHashReference(plumbing.ReferenceName(mainRefName), rp.tip)
	hash, err := rp.store.commitTree(ctx, tree, parent, txID, who, 0)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	rp.written = append(rp.written, hash)
	return hash, nil
}

// storeCommit encodes commit, stores it and records it in written.
//
// Errors: "encode commit: ..." and "write commit: ..." wrapping go-git's
// errors.
//
// Time: O(m) | Space: O(m), where m is the size of the encoded commit.
func (rp *replayer) storeCommit(commit *object.Commit) (plumbing.Hash, error) {
	obj := rp.repo.Storer.NewEncodedObject()
	if err := commit.Encode(obj); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("encode commit: %w", err)
	}
	hash, err := rp.repo.Storer.SetEncodedObject(obj)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write commit: %w", err)
	}
	rp.written = append(rp.written, hash)
	return hash, nil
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
