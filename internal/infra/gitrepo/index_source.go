package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/utils/merkletrie"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// ListCommitHashes returns the hashes of the commits of main of the
// repository of s after sinceHash, oldest first (indexapp.CommitSource): all of them when
// sinceHash is empty, none when main does not exist.
//
// Requires: sinceHash is empty or a full lowercase hexadecimal hash; it is
// compared as text.
// Errors: the context's error, also while it waits for the handle;
// indexapp.ErrCommitNotFound, bare, when sinceHash is not in the history of
// main; those of opening the repository. Other errors name the failed step.
// Concurrency: holds the cached handle for the whole walk.
//
// Time: O(h) | Space: O(h), where h is the number of commits walked: those
// after sinceHash, or the whole history when sinceHash is empty or missing;
// plus the handle (take).
func (s *Store) ListCommitHashes(ctx context.Context, sinceHash string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := s.rt.take(ctx, s.repoPath)
	if err != nil {
		return nil, err
	}
	defer h.release()
	repo := h.repo

	ref, err := referenceShared(repo, plumbing.ReferenceName(mainRefName))
	if err != nil {
		if errors.Is(err, plumbing.ErrReferenceNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("read main ref: %w", err)
	}
	iter, err := repo.Log(&git.LogOptions{From: ref.Hash()})
	if err != nil {
		return nil, fmt.Errorf("read git log: %w", err)
	}
	defer iter.Close()

	var commits []string
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		commit, err := iter.Next()
		if errors.Is(err, io.EOF) {
			if sinceHash != "" {
				return nil, indexapp.ErrCommitNotFound
			}
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read git log: %w", err)
		}
		hash := commit.Hash.String()
		if hash == sinceHash {
			break
		}
		commits = append(commits, hash)
	}
	slices.Reverse(commits)
	return commits, nil
}

// CommitTxs returns the transaction files below documents/ that the commit
// of the repository of s added or changed, all of them for a commit without parent
// (indexapp.CommitSource).
//
// Errors: those of commitTxsForRoot.
// Concurrency: holds the cached handle while it reads.
//
// Time: see commitTxsForRoot.
func (s *Store) CommitTxs(ctx context.Context, commitHash string) ([]chain.TxBlob, error) {
	return s.commitTxsForRoot(ctx, commitHash, domain.DocumentsRoot)
}

// StateTxsSince streams the state transactions that changed between the
// indexed state and the head of main of the repository of s, in batches
// bounded by limits.
//
// The head commit, its state tree and the base state tree are resolved once
// and pinned by hash; every batch then re-acquires the repository, goes on
// with the diff walk where the batch before it stopped (the walker keeps the
// decoded directories of its path, so no batch descends from the root
// again) and reads the blobs of the next batch. The repository handle is
// released before fn runs, so neither the blob bytes of the whole state nor
// the handle are held while the index applies a batch.
//
// Guarantees: when main exists fn is called at least once, every call with
// the same pinned head and state tree, and the last one has Last set; when
// main does not exist fn is not called and the zero result is returned.
// Errors: the context's error, also while a batch waits for the handle;
// those of planStateDiff, returned before the first call to fn
// (indexapp.ErrStateUnavailable, indexapp.ErrCommitNotFound among them);
// those of stateStream.next; fn's error, which ends the stream.
// Concurrency: holds the cached handle while it reads each batch, never
// while fn runs; as the port requires, fn must not call back into the
// source.
//
// Time: O(e + b) | Space: O(w + B), where e is the entries of the state
// directories whose hashes differ, which the walk visits once whatever the
// number of batches, b the bytes of the changed transactions, w the entries
// of the directories along one path, which the walker keeps between
// batches, and B the bytes of one batch; plus planStateDiff's, and the
// handle (take) once a batch.
func (s *Store) StateTxsSince(ctx context.Context, state indexapp.State, limits indexapp.BatchLimits, fn indexapp.StateBatchFunc) (indexapp.StateTxsResult, error) {
	if err := ctx.Err(); err != nil {
		return indexapp.StateTxsResult{}, err
	}

	stream := stateStream{rt: s.rt, repoPath: s.repoPath, limits: limits.Normalize()}
	found, err := stream.plan(ctx, state)
	if err != nil || !found {
		return indexapp.StateTxsResult{}, err
	}
	result := indexapp.StateTxsResult{
		HeadHash:  stream.headCommit.String(),
		StateHash: stream.headState.String(),
	}
	if stream.baseState == stream.headState {
		return result, fn(indexapp.StateBatch{HeadHash: result.HeadHash, StateHash: result.StateHash, Last: true})
	}

	for {
		batch, err := stream.next(ctx)
		if err != nil {
			return result, err
		}
		err = fn(indexapp.StateBatch{
			HeadHash:  result.HeadHash,
			StateHash: result.StateHash,
			Txs:       batch.txs,
			Last:      !batch.more,
		})
		if err != nil || !batch.more {
			return result, err
		}
	}
}

// stateStream is one streamed state sync: the trees it reads, pinned by
// hash, the walk of the differences between them, which keeps its place
// from one batch to the next, and the limits of a batch.
//
// Invariants: after plan, headState is the state tree of headCommit, and
// every batch reads these same hashes; baseState is the indexed state tree,
// ZeroHash to list every tx under headState (a fresh index, or an indexed
// commit without a state tree); walking is false until the first batch
// started the walker.
// Concurrency: a stream belongs to one StateTxsSince, on its goroutine; it
// holds the handle of the repository only inside plan and next.
type stateStream struct {
	rt       *Runtime
	repoPath string
	limits   indexapp.BatchLimits

	headCommit plumbing.Hash
	headState  plumbing.Hash
	baseState  plumbing.Hash

	walker  changedTxWalker
	walking bool
}

// plan resolves the head of main and the state tree the index was last
// built from, and pins them in st. found is false when main does not exist
// yet.
//
// Errors: ctx.Err() itself while it waits for the handle;
// indexapp.ErrStateUnavailable, bare, when the head of main has no state
// tree; those of loadMain, but a missing main, of indexedStateTree and of
// opening the repository. Other errors name the failed step.
// Concurrency: holds the cached handle while it reads.
//
// Time: O(n) | Space: O(n), where n is the number of entries of the root and
// state trees it decodes; plus the handle (take) and the read of the ref
// (loadMain).
func (st *stateStream) plan(ctx context.Context, state indexapp.State) (found bool, err error) {
	h, err := st.rt.take(ctx, st.repoPath)
	if err != nil {
		return false, err
	}
	defer h.release()

	headCommit, headTree, err := loadMain(h.repo)
	if errors.Is(err, domain.ErrDocNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	headState, err := headTree.Tree(domain.StateRoot)
	if err != nil {
		if errors.Is(err, object.ErrDirectoryNotFound) {
			return false, indexapp.ErrStateUnavailable
		}
		return false, fmt.Errorf("read state tree: %w", err)
	}

	st.headCommit, st.headState = headCommit.Hash, headState.Hash
	st.baseState, err = indexedStateTree(h.repo, state, headState.Hash)
	return err == nil, err
}

// indexedStateTree returns the state tree the index was built from, falling
// back to the state tree of the indexed commit when the recorded tree object
// is gone. ZeroHash means "index everything": a new index, or an indexed
// commit without state tree.
//
// Errors: indexapp.ErrCommitNotFound, bare, when the indexed commit is gone
// too. Other errors name the failed step.
// Concurrency: the caller holds repo.
//
// Time: O(n) | Space: O(n), where n is the number of entries of the trees it
// decodes.
func indexedStateTree(repo *git.Repository, state indexapp.State, headState plumbing.Hash) (plumbing.Hash, error) {
	if state.LastStateTree != "" {
		recorded := plumbing.NewHash(state.LastStateTree)
		if recorded == headState {
			return recorded, nil
		}
		if _, err := repo.TreeObject(recorded); err == nil {
			return recorded, nil
		} else if !errors.Is(err, plumbing.ErrObjectNotFound) {
			return plumbing.ZeroHash, fmt.Errorf("read state tree: %w", err)
		}
	}
	if state.LastCommit == "" {
		return plumbing.ZeroHash, nil
	}

	commit, err := repo.CommitObject(plumbing.NewHash(state.LastCommit))
	if err != nil {
		if errors.Is(err, plumbing.ErrObjectNotFound) {
			return plumbing.ZeroHash, indexapp.ErrCommitNotFound
		}
		return plumbing.ZeroHash, fmt.Errorf("read commit: %w", err)
	}
	tree, err := commit.Tree()
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("read commit tree: %w", err)
	}
	stateTree, err := tree.Tree(domain.StateRoot)
	if err != nil {
		if errors.Is(err, object.ErrDirectoryNotFound) {
			return plumbing.ZeroHash, nil
		}
		return plumbing.ZeroHash, fmt.Errorf("read state tree: %w", err)
	}
	return stateTree.Hash, nil
}

// stateBatch is one batch stateStream.next read.
type stateBatch struct {
	txs []chain.TxBlob
	// more reports that at least one changed tx follows this batch: the
	// walker stands at it.
	more bool
}

// next reads the next batch of changed state txs of the stream: up to
// limits.MaxTxs transactions, closed early once it holds limits.MaxBytes
// bytes; a single larger transaction still forms a batch of its own.
//
// Requires: plan succeeded and found main; limits is normalized.
// Guarantees: the first batch starts the walk, which the next ones go on
// with: the walker stands at the first transaction this batch did not take.
// Errors: ctx.Err() itself while it waits for the handle; those of the walk
// (changedTxWalker) and of opening the repository. Other errors name the
// failed step: the read of a root, which only the first batch does, or of a
// tx file.
// Concurrency: holds the cached handle for the whole batch, and leaves the
// walker with nothing that belongs to it.
// Why it stops before the first transaction that does not fit: that blob is
// never read, so a batch reads only what it returns.
//
// Time: O(e + b) | Space: O(w + b), where e is the entries of the changed
// directories the batch walks, b the bytes of its transactions and w the
// entries of the directories along one path; plus the handle (take).
func (st *stateStream) next(ctx context.Context) (stateBatch, error) {
	h, err := st.rt.take(ctx, st.repoPath)
	if err != nil {
		return stateBatch{}, err
	}
	defer h.release()
	repo := h.repo

	if !st.walking {
		head, err := repo.TreeObject(st.headState)
		if err != nil {
			return stateBatch{}, fmt.Errorf("read state tree: %w", err)
		}
		var base *object.Tree
		if !st.baseState.IsZero() {
			base, err = repo.TreeObject(st.baseState)
			if err != nil {
				return stateBatch{}, fmt.Errorf("read indexed state tree: %w", err)
			}
		}
		st.walker, st.walking = newChangedTxWalker(base, head), true
	}

	var batch stateBatch
	var size int64
	_, err = st.walker.walk(ctx, repo, func(relPath string, hash plumbing.Hash) (bool, error) {
		if len(batch.txs) >= st.limits.MaxTxs || (len(batch.txs) > 0 && size >= st.limits.MaxBytes) {
			// The batch is full and another tx exists: stop before reading it.
			batch.more = true
			return true, nil
		}
		data, err := readBlobBytes(repo, hash)
		if err != nil {
			return true, fmt.Errorf("read tx file %s: %w", relPath, err)
		}
		batch.txs = append(batch.txs, chain.TxBlob{Path: path.Join(domain.StateRoot, relPath), Bytes: data})
		size += int64(len(data))
		return false, nil
	})
	if err != nil {
		return stateBatch{}, err
	}
	return batch, nil
}

// readBlobBytes returns the content of the blob hash.
//
// Errors: go-git's, as they are.
// Concurrency: the caller holds repo.
//
// Time: O(b) | Space: O(b), where b is the size of the blob.
func readBlobBytes(repo *git.Repository, hash plumbing.Hash) ([]byte, error) {
	blob, err := repo.BlobObject(hash)
	if err != nil {
		return nil, err
	}
	return blobBytes(blob)
}

// commitTxsForRoot returns the transaction files below root that the commit
// of the repository of s added or changed, from the diff with its parent, or every one of them for
// a commit without parent; deleted files are left out.
//
// Errors: the context's error, also while it waits for the handle;
// indexapp.ErrMergeCommitUnsupported, bare, for a commit with more than one
// parent; those of commitTxFiles and of opening the repository. Other
// errors name the failed step.
// Concurrency: holds the cached handle while it reads.
//
// Time: see commitTxFiles, plus the handle (take).
func (s *Store) commitTxsForRoot(ctx context.Context, commitHash, root string) ([]chain.TxBlob, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := s.rt.take(ctx, s.repoPath)
	if err != nil {
		return nil, err
	}
	defer h.release()
	repo := h.repo

	commit, err := repo.CommitObject(plumbing.NewHash(commitHash))
	if err != nil {
		return nil, fmt.Errorf("read commit: %w", err)
	}
	if commit.NumParents() > 1 {
		return nil, indexapp.ErrMergeCommitUnsupported
	}
	return commitTxFiles(ctx, repo, commit, root)
}

// commitTxFiles returns the transaction files commit added or changed, with
// their content: those its tree holds and the tree of its parent does not
// hold the same way, or, for a commit that has no parent or several, every
// one of its tree, in tree order (treeTxFiles). root limits them to the
// files below one root directory (documents or state); the empty root
// takes both. It is the one listing of the transactions of a commit, for
// the index sync and for the statistics.
//
// Requires: commit was read through repo, whose handle the caller holds.
// Guarantees: deleted files are left out; nothing is decoded; only the
// transactions returned are read, each by the id the diff gives it
// (changedFile), not by a lookup of its path from the root.
// Errors: the context's error, checked before each file; those of
// changedFile for a changed file; those of treeTxFiles. Other errors name
// the failed step.
// Concurrency: as the handle of repo, which the caller holds.
// Why the type of the index sync: it hands the slice on as it is, once per
// commit of a history sync; the statistics decode each element.
//
// Time: O(c + b) | Space: O(c + b), where c is the number of entries of the
// trees the diff visits (of the whole tree without a single parent) and b
// the bytes of the transactions returned.
func commitTxFiles(ctx context.Context, repo *git.Repository, commit *object.Commit, root string) ([]chain.TxBlob, error) {
	tree, err := commit.Tree()
	if err != nil {
		return nil, fmt.Errorf("read commit tree: %w", err)
	}
	if commit.NumParents() != 1 {
		return treeTxFiles(ctx, repo, tree, root)
	}

	parent, err := commit.Parent(0)
	if err != nil {
		return nil, fmt.Errorf("read commit parent: %w", err)
	}
	parentTree, err := parent.Tree()
	if err != nil {
		return nil, fmt.Errorf("read parent tree: %w", err)
	}
	changes, err := object.DiffTreeContext(ctx, parentTree, tree)
	if err != nil {
		return nil, fmt.Errorf("diff trees: %w", err)
	}
	var txs []chain.TxBlob
	for _, change := range changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		action, err := change.Action()
		if err != nil {
			return nil, fmt.Errorf("read change action: %w", err)
		}
		if action == merkletrie.Delete || !isTxPathForRoot(change.To.Name, root) {
			continue
		}
		txBytes, err := changedFile(repo, tree, change.To)
		if err != nil {
			return nil, err
		}
		txs = append(txs, chain.TxBlob{Path: change.To.Name, Bytes: txBytes})
	}
	return txs, nil
}

// changedFile returns the content of the file a tree diff reports at
// to.Name of tree, read by the id the diff carries: the diff already walked
// to the file, and a lookup of its path would walk there again from the
// root, once for each changed file of the commit.
//
// Guarantees: the result and the errors of readTreeFile(tree, to.Name). A
// path go-git's lookup might refuse (plainTreePath) is read through that
// lookup, which then gives its own answer.
// Errors: object.ErrFileNotFound, bare, when the id names no blob; an error
// reading the blob, wrapped with the path.
// Requires: tree was read through repo, whose handle the caller holds.
//
// Time: O(f) | Space: O(f), where f is the size of the file.
func changedFile(repo *git.Repository, tree *object.Tree, to object.ChangeEntry) ([]byte, error) {
	if !plainTreePath(to.Name) {
		return readTreeFile(tree, to.Name)
	}
	blob, err := object.GetBlob(repo.Storer, to.TreeEntry.Hash)
	if err == plumbing.ErrObjectNotFound { //nolint:errorlint // go-git's Tree.File compares the same way: a wrapped one is another failure
		return nil, object.ErrFileNotFound
	}
	if err != nil {
		return nil, err
	}
	data, err := blobBytes(blob)
	if err != nil {
		return nil, fmt.Errorf("read file %s: %w", to.Name, err)
	}
	return data, nil
}

// treeTxFiles returns every transaction file of tree below root (both
// roots for the empty one), with its content, in tree order: what a commit
// without a single parent "changed", having no tree to be compared with.
// Every commit of the amend mode is one.
//
// Requires: tree was read through repo, whose handle the caller holds.
// Guarantees: only the transactions returned are read: the other files of
// the tree (those of the other root, every HEAD) are passed by their names,
// and their blobs never looked up.
// Errors: the context's error, checked before each file; go-git's, as they
// are, from the walk of the tree and from the lookup of a transaction it
// returns; the error of reading one, wrapped with its path.
// Concurrency: as the handle of repo, which the caller holds.
// Why the tree is walked and not its files (object.Tree.Files): that
// iterator looks up the blob of every file it passes before its caller can
// tell by the name whether it wants it, so a history sync of an amend-mode
// repository looked up every file of the repository, four for each
// document, to return one. (The object cache answered the lookups of a
// blob it had, a document's two HEAD files and the second copy of its
// transaction, so what is saved is a lookup and two values for each of
// them, not three reads of the pack.)
//
// Time: O(c + b) | Space: O(c + b), where c is the number of entries of
// tree, all of which the walk visits, and b the bytes of the transactions
// returned.
func treeTxFiles(ctx context.Context, repo *git.Repository, tree *object.Tree, root string) ([]chain.TxBlob, error) {
	var txs []chain.TxBlob
	walker := object.NewTreeWalker(tree, true, nil)
	defer walker.Close()
	for {
		name, entry, err := walker.Next()
		if errors.Is(err, io.EOF) {
			return txs, nil
		}
		if err != nil {
			return nil, err
		}
		if entry.Mode == filemode.Dir || entry.Mode == filemode.Submodule {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !isTxPathForRoot(name, root) {
			continue
		}
		blob, err := repo.BlobObject(entry.Hash)
		if err != nil {
			return nil, err
		}
		data, err := blobBytes(blob)
		if err != nil {
			return nil, fmt.Errorf("read tx file %s: %w", name, err)
		}
		txs = append(txs, chain.TxBlob{Path: name, Bytes: data})
	}
}

// isTxPath reports whether filePath names a transaction file: a .txpb file
// in a tx/ directory, at any depth.
//
// Time: O(n) | Space: O(1), where n is len(filePath).
func isTxPath(filePath string) bool {
	return strings.Contains(filePath, "/"+domain.TxDirName+"/") && strings.HasSuffix(filePath, domain.TxFileExt)
}

// isTxPathForRoot reports whether filePath names a transaction file below
// the root directory root (documents or state), or, for the empty root,
// anywhere.
//
// Time: O(n) | Space: O(1), where n is len(filePath).
func isTxPathForRoot(filePath, root string) bool {
	return (root == "" || strings.HasPrefix(filePath, root+"/")) && isTxPath(filePath)
}
