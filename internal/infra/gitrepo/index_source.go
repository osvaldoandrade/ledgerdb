package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/utils/merkletrie"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Fetch updates refs/remotes/origin/main and fast-forwards local main to it
// only when that cannot discard anything: local main is missing or is an
// ancestor of origin's main. Unpublished or diverged local commits are left
// untouched (Sync integrates them). A repository without origin is a no-op.
//
// It used to fetch "+refs/heads/*:refs/heads/*", which force-overwrote local
// main and silently dropped commits that had not been pushed yet.
func (s *Store) Fetch(ctx context.Context, repoPath string) error {
	_, _, err := s.fetchAndFastForward(ctx, repoPath)
	return err
}

func (s *Store) ListCommitHashes(ctx context.Context, repoPath, sinceHash string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	repo, release, err := s.rt.acquireRepo(repoPath)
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
	found := sinceHash == ""
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		commit, err := iter.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("read git log: %w", err)
		}
		if sinceHash != "" && commit.Hash.String() == sinceHash {
			found = true
			break
		}
		commits = append(commits, commit.Hash.String())
	}

	if !found {
		return nil, indexapp.ErrCommitNotFound
	}

	reverseStrings(commits)
	return commits, nil
}

func (s *Store) CommitTxs(ctx context.Context, repoPath, commitHash string) ([]indexapp.CommitTx, error) {
	return s.commitTxsForRoot(ctx, repoPath, commitHash, domain.DocumentsRoot)
}

func (s *Store) CommitStateTxs(ctx context.Context, repoPath, commitHash string) ([]indexapp.CommitTx, error) {
	return s.commitTxsForRoot(ctx, repoPath, commitHash, domain.StateRoot)
}

// StateTxsSince streams the state transactions that changed between the
// indexed state and the head of main, in batches bounded by limits.
//
// The head commit, its state tree and the base state tree are resolved once
// and pinned by hash; every batch then re-acquires the repository, resumes
// the diff walk right after the last path of the previous batch and reads the
// blobs of the next batch. The repository handle is released before fn runs,
// so neither the blob bytes of the whole state nor the repository lock are
// held while the index applies a batch.
func (s *Store) StateTxsSince(ctx context.Context, repoPath string, state indexapp.State, limits indexapp.BatchLimits, fn indexapp.StateBatchFunc) (indexapp.StateTxsResult, error) {
	if err := ctx.Err(); err != nil {
		return indexapp.StateTxsResult{}, err
	}

	plan, found, err := s.rt.planStateDiff(repoPath, state)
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
		batch, err := s.rt.readStateBatch(ctx, repoPath, plan, resume, limits)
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
type stateDiffPlan struct {
	headCommit plumbing.Hash
	headState  plumbing.Hash
	// baseState is the indexed state tree; ZeroHash lists every tx under
	// headState (fresh index, or the indexed commit has no state tree).
	baseState plumbing.Hash
}

// planStateDiff resolves the head of main and the state tree the index was
// last built from. found is false when main does not exist yet.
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
// is gone. ZeroHash means "index everything".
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

type stateBatch struct {
	txs []indexapp.CommitTx
	// more reports that at least one changed tx follows this batch; resume
	// is then the path (relative to the state root) of the last tx read.
	more   bool
	resume []string
}

// readStateBatch reads the next batch of changed state txs after resume.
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

func (s *Store) commitTxsForRoot(ctx context.Context, repoPath, commitHash, root string) ([]indexapp.CommitTx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	repo, release, err := s.rt.acquireRepo(repoPath)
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
		path := change.To.Name
		if !isTxPathForRoot(path, root) {
			continue
		}
		txBytes, err := readTreeFile(tree, path)
		if err != nil {
			return nil, err
		}
		txs = append(txs, indexapp.CommitTx{Path: path, Bytes: txBytes})
	}

	return txs, nil
}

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

func isTxPath(filePath string) bool {
	return strings.Contains(filePath, "/"+domain.TxDirName+"/") && strings.HasSuffix(filePath, domain.TxFileExt)
}

func isTxPathForRoot(filePath, root string) bool {
	if !strings.HasPrefix(filePath, root+"/") {
		return false
	}
	return isTxPath(filePath)
}

func reverseStrings(items []string) {
	for i, j := 0, len(items)-1; i < j; i, j = i+1, j-1 {
		items[i], items[j] = items[j], items[i]
	}
}
