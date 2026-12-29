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
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/utils/merkletrie"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Fetch updates refs/remotes/origin/main of the repository of s and
// fast-forwards local main to it only when that cannot discard anything:
// local main is missing or is an ancestor of origin's main. Unpublished or
// diverged local commits are left untouched (Sync integrates them). A
// repository without origin, and an origin without main, are no-ops. It is
// the indexapp.Fetcher of the index sync, and backs `ledgerdb fetch`.
//
// It used to fetch "+refs/heads/*:refs/heads/*", which force-overwrote local
// main and silently dropped commits that had not been pushed yet.
//
// Guarantees: local main moves only from nothing, or from an ancestor of
// origin's main, to origin's main; diverged and unpublished local commits
// stay where they are.
// Errors: those of fetchOriginMain and fastForwardMain; errStaleRepoView
// only when a freshly opened handle cannot read the fetched commit either.
// Concurrency: as Sync.
// Why a second try: the cached handle may have indexed a pack while another
// fetch was writing it; a fresh handle reads the pack as it is now.
//
// Time: O(t + d) | Space: O(t + d), where t is the size of what the fetch
// transfers and d the commits relateHistories walks.
func (s *Store) Fetch(ctx context.Context) error {
	fetched, err := s.rt.fetchOriginMain(ctx, s.repoPath)
	if err != nil || !fetched.hasOrigin || fetched.tip.IsZero() {
		return err
	}
	_, err = s.rt.fastForwardMain(ctx, s.repoPath, fetched.tip)
	if errors.Is(err, errStaleRepoView) {
		s.rt.invalidateRepo(s.repoPath)
		_, err = s.rt.fastForwardMain(ctx, s.repoPath, fetched.tip)
	}
	return err
}

// ListCommitHashes returns the hashes of the commits of main of the
// repository of s after sinceHash, oldest first (indexapp.CommitSource): all of them when
// sinceHash is empty, none when main does not exist.
//
// Requires: sinceHash is empty or a full lowercase hexadecimal hash; it is
// compared as text.
// Errors: the context's error; indexapp.ErrCommitNotFound, bare, when
// sinceHash is not in the history of main; "read main ref: ..." and "read
// git log: ..." wrapping go-git's errors; those of opening the repository.
// Concurrency: holds the cached handle for the whole walk.
//
// Time: O(h) | Space: O(h), where h is the number of commits walked: those
// after sinceHash, or the whole history when sinceHash is empty or missing.
func (s *Store) ListCommitHashes(ctx context.Context, sinceHash string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return nil, err
	}
	defer release()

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
// Time: O(c + b) | Space: O(c + b), with the variables of commitTxsForRoot.
func (s *Store) CommitTxs(ctx context.Context, commitHash string) ([]indexapp.CommitTx, error) {
	return s.commitTxsForRoot(ctx, commitHash, domain.DocumentsRoot)
}

// StateTxsSince streams the state transactions that changed between the
// indexed state and the head of main of the repository of s, in batches
// bounded by limits.
//
// The head commit, its state tree and the base state tree are resolved once
// and pinned by hash; every batch then re-acquires the repository, resumes
// the diff walk right after the last path of the previous batch and reads the
// blobs of the next batch. The repository handle is released before fn runs,
// so neither the blob bytes of the whole state nor the repository lock are
// held while the index applies a batch.
//
// Guarantees: when main exists fn is called at least once, every call with
// the same pinned head and state tree, and the last one has Last set; when
// main does not exist fn is not called and the zero result is returned.
// Errors: the context's error; those of planStateDiff, returned before the
// first call to fn (indexapp.ErrStateUnavailable, indexapp.ErrCommitNotFound
// among them); those of readStateBatch; fn's error, which ends the stream.
// Concurrency: holds the cached handle while it reads each batch, never
// while fn runs; as the port requires, fn must not call back into the
// source.
//
// Time: O(e + b) | Space: O(w + B), where e is the entries of the state
// directories whose hashes differ, which the walk visits (each batch after
// the first also descends again to its resume point), b the bytes of the
// changed transactions, w the entries of the directories along one path and
// B the bytes of one batch.
func (s *Store) StateTxsSince(ctx context.Context, state indexapp.State, limits indexapp.BatchLimits, fn indexapp.StateBatchFunc) (indexapp.StateTxsResult, error) {
	if err := ctx.Err(); err != nil {
		return indexapp.StateTxsResult{}, err
	}

	plan, found, err := s.rt.planStateDiff(s.repoPath, state)
	if err != nil || !found {
		return indexapp.StateTxsResult{}, err
	}
	result := indexapp.StateTxsResult{
		HeadHash:  plan.headCommit.String(),
		StateHash: plan.headState.String(),
	}
	if plan.baseState == plan.headState {
		return result, fn(indexapp.StateBatch{HeadHash: result.HeadHash, StateHash: result.StateHash, Last: true})
	}

	limits = limits.Normalize()
	var resume []string
	for {
		batch, err := s.rt.readStateBatch(ctx, s.repoPath, plan, resume, limits)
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
		resume = batch.resume
	}
}

// stateDiffPlan pins the trees a streamed state sync reads from.
//
// Invariants: headState is the state tree of headCommit; every batch of one
// stream reads these same hashes.
type stateDiffPlan struct {
	headCommit plumbing.Hash
	headState  plumbing.Hash
	// baseState is the indexed state tree; ZeroHash lists every tx under
	// headState (fresh index, or the indexed commit has no state tree).
	baseState plumbing.Hash
}

// planStateDiff resolves the head of main and the state tree the index was
// last built from. found is false when main does not exist yet.
//
// Errors: indexapp.ErrStateUnavailable, bare, when the head of main has no
// state tree; "read main ref: ...", "read main commit: ...", "read main
// tree: ..." and "read state tree: ..." wrapping go-git's errors; those of
// indexedStateTree and of opening the repository.
// Concurrency: holds the cached handle while it reads.
//
// Time: O(n) | Space: O(n), where n is the number of entries of the root and
// state trees it decodes.
func (rt *Runtime) planStateDiff(repoPath string, state indexapp.State) (stateDiffPlan, bool, error) {
	repo, release, err := rt.acquireRepo(repoPath)
	if err != nil {
		return stateDiffPlan{}, false, err
	}
	defer release()

	ref, err := referenceShared(repo, plumbing.ReferenceName(mainRefName))
	if err != nil {
		if errors.Is(err, plumbing.ErrReferenceNotFound) {
			return stateDiffPlan{}, false, nil
		}
		return stateDiffPlan{}, false, fmt.Errorf("read main ref: %w", err)
	}
	headCommit, err := repo.CommitObject(ref.Hash())
	if err != nil {
		return stateDiffPlan{}, false, fmt.Errorf("read main commit: %w", err)
	}
	headTree, err := headCommit.Tree()
	if err != nil {
		return stateDiffPlan{}, false, fmt.Errorf("read main tree: %w", err)
	}
	headState, err := headTree.Tree(domain.StateRoot)
	if err != nil {
		if errors.Is(err, object.ErrDirectoryNotFound) {
			return stateDiffPlan{}, false, indexapp.ErrStateUnavailable
		}
		return stateDiffPlan{}, false, fmt.Errorf("read state tree: %w", err)
	}

	baseState, err := indexedStateTree(repo, state, headState.Hash)
	if err != nil {
		return stateDiffPlan{}, false, err
	}
	return stateDiffPlan{headCommit: headCommit.Hash, headState: headState.Hash, baseState: baseState}, true, nil
}

// indexedStateTree returns the state tree the index was built from, falling
// back to the state tree of the indexed commit when the recorded tree object
// is gone. ZeroHash means "index everything": a new index, or an indexed
// commit without state tree.
//
// Errors: indexapp.ErrCommitNotFound, bare, when the indexed commit is gone
// too; "read state tree: ...", "read commit: ..." and "read commit tree:
// ..." wrapping go-git's errors.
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

// stateBatch is one batch readStateBatch read.
//
// Invariants: resume is set exactly when more is.
type stateBatch struct {
	txs []indexapp.CommitTx
	// more reports that at least one changed tx follows this batch; resume
	// is then the path (relative to the state root) of the last tx read.
	more   bool
	resume []string
}

// readStateBatch reads the next batch of changed state txs after resume: up
// to limits.MaxTxs transactions, closed early once it holds limits.MaxBytes
// bytes; a single larger transaction still forms a batch of its own.
//
// Requires: limits is normalized; resume is nil or the resume of the
// previous batch of the same plan.
// Errors: "read state tree: ..." and "read indexed state tree: ..." wrapping
// go-git's errors; "read tx file <path>: ..." when a blob cannot be read;
// those of the walk (changedTxWalker) and of opening the repository.
// Concurrency: holds the cached handle for the whole batch.
// Why it stops before the first transaction that does not fit: that blob is
// never read, so a batch reads only what it returns.
//
// Time: O(e + b) | Space: O(w + b), where e is the entries of the changed
// directories the batch walks from its resume point, b the bytes of its
// transactions and w the entries of the directories along one path.
func (rt *Runtime) readStateBatch(ctx context.Context, repoPath string, plan stateDiffPlan, resume []string, limits indexapp.BatchLimits) (stateBatch, error) {
	repo, release, err := rt.acquireRepo(repoPath)
	if err != nil {
		return stateBatch{}, err
	}
	defer release()

	head, err := repo.TreeObject(plan.headState)
	if err != nil {
		return stateBatch{}, fmt.Errorf("read state tree: %w", err)
	}
	var base *object.Tree
	if !plan.baseState.IsZero() {
		base, err = repo.TreeObject(plan.baseState)
		if err != nil {
			return stateBatch{}, fmt.Errorf("read indexed state tree: %w", err)
		}
	}

	var batch stateBatch
	var size int64
	last := ""
	walker := changedTxWalker{ctx: ctx, repo: repo, visit: func(relPath string, hash plumbing.Hash) (bool, error) {
		if len(batch.txs) >= limits.MaxTxs || (len(batch.txs) > 0 && size >= limits.MaxBytes) {
			// The batch is full and another tx exists: stop before reading it.
			batch.more = true
			return true, nil
		}
		data, err := readBlobBytes(repo, hash)
		if err != nil {
			return true, fmt.Errorf("read tx file %s: %w", relPath, err)
		}
		batch.txs = append(batch.txs, indexapp.CommitTx{Path: path.Join(domain.StateRoot, relPath), Bytes: data})
		size += int64(len(data))
		last = relPath
		return false, nil
	}}
	if _, err := walker.walk(base, head, "", resume); err != nil {
		return stateBatch{}, err
	}
	if batch.more {
		batch.resume = strings.Split(last, "/")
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
	reader, err := blob.Reader()
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = reader.Close()
	}()
	return io.ReadAll(reader)
}

// commitTxsForRoot returns the transaction files below root that the commit
// of the repository of s added or changed, from the diff with its parent, or every one of them for
// a commit without parent; deleted files are left out.
//
// Errors: the context's error; indexapp.ErrMergeCommitUnsupported, bare, for
// a commit with more than one parent; "read commit: ...", "read commit tree:
// ...", "read commit parent: ...", "read parent tree: ...", "diff trees:
// ..." and "read change action: ..." wrapping go-git's errors; those of
// readTreeFile, listAllTxs and of opening the repository.
// Concurrency: holds the cached handle while it reads.
//
// Time: O(c + b) | Space: O(c + b), where c is the number of entries of the
// trees the diff visits (of the whole tree for a commit without parent) and
// b the bytes of the transactions returned.
func (s *Store) commitTxsForRoot(ctx context.Context, commitHash, root string) ([]indexapp.CommitTx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return nil, err
	}
	defer release()

	commit, err := repo.CommitObject(plumbing.NewHash(commitHash))
	if err != nil {
		return nil, fmt.Errorf("read commit: %w", err)
	}
	if commit.NumParents() > 1 {
		return nil, indexapp.ErrMergeCommitUnsupported
	}
	tree, err := commit.Tree()
	if err != nil {
		return nil, fmt.Errorf("read commit tree: %w", err)
	}
	if commit.NumParents() == 0 {
		return listAllTxs(ctx, tree, root)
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

	var txs []indexapp.CommitTx
	for _, change := range changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		action, err := change.Action()
		if err != nil {
			return nil, fmt.Errorf("read change action: %w", err)
		}
		if action == merkletrie.Delete {
			continue
		}
		name := change.To.Name
		if !isTxPathForRoot(name, root) {
			continue
		}
		txBytes, err := readTreeFile(tree, name)
		if err != nil {
			return nil, err
		}
		txs = append(txs, indexapp.CommitTx{Path: name, Bytes: txBytes})
	}
	return txs, nil
}

// listAllTxs returns every transaction file below root in tree, in tree
// order.
//
// Errors: the context's error; "read tx file <path>: ..." wrapping go-git's
// error; those of walking the tree.
// Concurrency: the caller holds the handle tree was read through.
//
// Time: O(c + b) | Space: O(c + b), where c is the number of entries of the
// tree and b the bytes of the transactions returned.
func listAllTxs(ctx context.Context, tree *object.Tree, root string) ([]indexapp.CommitTx, error) {
	iter := tree.Files()
	var txs []indexapp.CommitTx
	err := iter.ForEach(func(file *object.File) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !isTxPathForRoot(file.Name, root) {
			return nil
		}
		reader, err := file.Reader()
		if err != nil {
			return fmt.Errorf("read tx file %s: %w", file.Name, err)
		}
		defer func() {
			_ = reader.Close()
		}()
		data, err := io.ReadAll(reader)
		if err != nil {
			return fmt.Errorf("read tx file %s: %w", file.Name, err)
		}
		txs = append(txs, indexapp.CommitTx{Path: file.Name, Bytes: data})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return txs, nil
}

// isTxPath reports whether filePath names a transaction file: a .txpb file
// in a tx/ directory, at any depth.
//
// Time: O(n) | Space: O(1), where n is len(filePath).
func isTxPath(filePath string) bool {
	return strings.Contains(filePath, "/"+domain.TxDirName+"/") && strings.HasSuffix(filePath, domain.TxFileExt)
}

// isTxPathForRoot reports whether filePath names a transaction file below
// the root directory root (documents or state).
//
// Time: O(n) | Space: O(1), where n is len(filePath).
func isTxPathForRoot(filePath, root string) bool {
	return strings.HasPrefix(filePath, root+"/") && isTxPath(filePath)
}
