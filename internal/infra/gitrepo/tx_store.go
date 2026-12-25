package gitrepo

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/storage"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

const (
	mainRefName    = "refs/heads/main"
	casMaxRetries  = 5
	casBackoffBase = 25 * time.Millisecond
)

// writeLockTimeout bounds how long a write waits for maintenance, which holds
// the repository lock exclusively, before failing with ErrRepoBusy.
var writeLockTimeout = 30 * time.Second

// errMainRefEmpty reports a zero-length refs/heads/main: what the old
// non-atomic ref write (truncate, then write, no fsync) leaves behind after a
// power loss. Writing on top of it would start a new root commit and orphan
// the whole history, so writes refuse until the ref is restored.
var errMainRefEmpty = errors.New("refs/heads/main is empty, probably torn by a crash during an earlier write; " +
	"restore it (for example from `git fsck --lost-found`) before writing")

// casRetryHook is a test-only telemetry hook fired each time the CAS loop
// retries because refs/heads/main moved (or was locked) between reading the
// base and updateRefCAS.
// It is nil in production (zero overhead) and only set by tests.
var casRetryHook func(attempt int)

// beforeRefUpdateHook is a test-only hook fired after a write stored its
// objects and right before refs/heads/main moves.
var beforeRefUpdateHook func()

func (s *Store) LoadStreamHead(ctx context.Context, repoPath, streamPath string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}

	repo, release, err := acquireRepo(repoPath)
	if err != nil {
		return "", err
	}
	defer release()

	ref, err := referenceShared(repo, plumbing.ReferenceName(mainRefName))
	if err != nil {
		if errors.Is(err, plumbing.ErrReferenceNotFound) {
			return "", nil
		}
		return "", fmt.Errorf("read main ref: %w", err)
	}

	commit, err := repo.CommitObject(ref.Hash())
	if err != nil {
		return "", fmt.Errorf("read main commit: %w", err)
	}

	tree, err := commit.Tree()
	if err != nil {
		return "", fmt.Errorf("read main tree: %w", err)
	}

	streamPath = normalizeTreePath(streamPath)
	headPath := path.Join(streamPath, domain.StreamHeadFile)
	headContent, err := readTreeFile(tree, headPath)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return "", nil
		}
		return "", err
	}

	relPath := strings.TrimSpace(string(headContent))
	if relPath == "" {
		return "", nil
	}

	txPath := path.Join(streamPath, relPath)
	txBytes, err := readTreeFile(tree, txPath)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return "", fmt.Errorf("stream tx missing at %s", txPath)
		}
		return "", err
	}

	return hashBytes(txBytes), nil
}

// PutTx appends one transaction to its document stream (and the state
// snapshot) in a single commit on refs/heads/main.
//
// Concurrency: the commit is built on the current main and published with a
// git-compatible compare-and-swap (updateRefCAS), retried with backoff when
// another writer moved main; the stream itself is checked against
// Tx.ParentHash (append mode) and write.ExpectedStreamHead (any mode), which
// fail with domain.ErrHeadChanged instead of retrying.
//
// Durability: in DurabilityFull every new object is on stable storage before
// the ref moves, and the ref update itself is fsynced. The repository lock is
// held shared for the whole write so maintenance (gc, repack, prune) never
// removes objects of a write that has not published its ref yet.
func (s *Store) PutTx(ctx context.Context, write doc.TxWrite) (doc.PutResult, error) {
	result, compact, err := s.putTx(ctx, write)
	if err == nil && compact != nil {
		// After the write is acknowledged by the ref and every lock of the
		// write is released: compaction never delays or fails a write.
		compact()
	}
	return result, err
}

func (s *Store) putTx(ctx context.Context, write doc.TxWrite) (doc.PutResult, func(), error) {
	result, gitDir, sync, err := s.putTxLocked(ctx, write)
	if err != nil {
		return result, nil, err
	}
	compact := func() {
		if backgroundCompaction.Load() {
			scheduleCompaction(write.RepoPath, gitDir, sync)
			return
		}
		_, _ = compactPacksIfDue(context.WithoutCancel(ctx), write.RepoPath, gitDir, sync, platformDurabilityOps)
	}
	return result, compact, nil
}

func (s *Store) putTxLocked(ctx context.Context, write doc.TxWrite) (doc.PutResult, string, bool, error) {
	if err := ctx.Err(); err != nil {
		return doc.PutResult{}, "", false, err
	}
	durability, err := domain.ParseDurability(string(s.options.Durability))
	if err != nil {
		return doc.PutResult{}, "", false, err
	}
	if err := requireRepository(write.RepoPath); err != nil {
		return doc.PutResult{}, "", false, err
	}

	// Lock order: the cross-process repository lock is always taken before the
	// in-process handle, so in-process maintenance cannot deadlock writers.
	lock, err := LockRepoShared(ctx, write.RepoPath, writeLockTimeout)
	if err != nil {
		return doc.PutResult{}, "", false, err
	}
	defer func() { _ = lock.Unlock() }()

	repo, release, err := acquireRepo(write.RepoPath)
	if err != nil {
		return doc.PutResult{}, "", false, err
	}
	defer release()

	gitDir, err := gitDirOf(repo)
	if err != nil {
		return doc.PutResult{}, "", false, err
	}
	objects := newObjectBatch(repo.Storer, gitDir, durability)
	defer objects.discard()

	// Blobs do not depend on the base commit: store them once for all attempts.
	edits, err := s.writeTxBlobs(objects, write)
	if err != nil {
		return doc.PutResult{}, "", false, err
	}

	for attempt := 0; attempt < casMaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return doc.PutResult{}, "", false, err
		}
		commitHash, err := s.commitTx(ctx, repo, gitDir, objects, write, edits)
		if err == nil {
			return doc.PutResult{
				CommitHash: commitHash.String(),
				TxHash:     write.TxHash,
				TxID:       write.Tx.TxID,
			}, gitDir, objects.sync, nil
		}
		if !errors.Is(err, storage.ErrReferenceHasChanged) {
			return doc.PutResult{}, "", false, err
		}
		if hook := casRetryHook; hook != nil {
			hook(attempt)
		}
		if attempt == casMaxRetries-1 {
			// Keep the ref error in the chain: it tells callers the conflict
			// was contention on main (retryable), not a concurrent change to
			// this document.
			return doc.PutResult{}, "", false, fmt.Errorf("%w: %w", domain.ErrHeadChanged, err)
		}
		if err := sleepWithBackoff(ctx, attempt); err != nil {
			return doc.PutResult{}, "", false, err
		}
	}

	return doc.PutResult{}, "", false, domain.ErrHeadChanged
}

// writeTxBlobs stores the blobs of a write and returns the tree edits that
// place them. The state entry reuses the stream tx blob when the bytes are
// identical (puts and deletes), so git keeps a single copy of the snapshot.
func (s *Store) writeTxBlobs(objects storer.EncodedObjectStorer, write doc.TxWrite) ([]treeEdit, error) {
	streamPath := normalizeTreePath(write.StreamPath)
	txFileName := txFileName(write.Tx)
	if s.historyMode() == domain.HistoryModeAmend {
		txFileName = domain.TxCompactFile
	}
	relTxPath := path.Join(domain.TxDirName, txFileName)

	txBlobHash, err := writeBlob(objects, write.TxBytes)
	if err != nil {
		return nil, err
	}
	headBlobHash, err := writeBlob(objects, []byte(relTxPath+"\n"))
	if err != nil {
		return nil, err
	}
	edits := []treeEdit{
		{Path: path.Join(streamPath, relTxPath), Hash: txBlobHash, Mode: filemode.Regular},
		{Path: path.Join(streamPath, domain.StreamHeadFile), Hash: headBlobHash, Mode: filemode.Regular},
	}
	if write.StatePath == "" || len(write.StateTxBytes) == 0 {
		return edits, nil
	}

	statePath := normalizeTreePath(write.StatePath)
	stateTxBlobHash := txBlobHash
	if !bytes.Equal(write.StateTxBytes, write.TxBytes) {
		stateTxBlobHash, err = writeBlob(objects, write.StateTxBytes)
		if err != nil {
			return nil, err
		}
	}
	relStateTxPath := path.Join(domain.TxDirName, domain.TxCompactFile)
	stateHeadBlobHash, err := writeBlob(objects, []byte(relStateTxPath+"\n"))
	if err != nil {
		return nil, err
	}
	return append(edits,
		treeEdit{Path: path.Join(statePath, relStateTxPath), Hash: stateTxBlobHash, Mode: filemode.Regular},
		treeEdit{Path: path.Join(statePath, domain.StreamHeadFile), Hash: stateHeadBlobHash, Mode: filemode.Regular},
	), nil
}

// commitTx runs one compare-and-swap attempt: build the commit on the current
// main, take the ref lock, publish the objects and move the ref. A moved main
// surfaces as an error wrapping storage.ErrReferenceHasChanged (the caller
// retries); the objects staged by a failed attempt are dropped.
func (s *Store) commitTx(ctx context.Context, repo *git.Repository, gitDir string, objects *objectBatch, write doc.TxWrite, edits []treeEdit) (plumbing.Hash, error) {
	mark := objects.mark()
	commitHash, err := s.commitTxAttempt(ctx, repo, gitDir, objects, write, edits)
	if err != nil {
		objects.rollback(mark)
	}
	return commitHash, err
}

func (s *Store) commitTxAttempt(ctx context.Context, repo *git.Repository, gitDir string, objects *objectBatch, write doc.TxWrite, edits []treeEdit) (plumbing.Hash, error) {
	base, err := loadWriteBase(repo, gitDir)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	currentHead, err := loadStreamHeadHash(base.tree, normalizeTreePath(write.StreamPath))
	if err != nil {
		return plumbing.ZeroHash, err
	}
	if err := s.checkStreamHead(write, currentHead); err != nil {
		return plumbing.ZeroHash, err
	}

	treeHash, err := applyTreeEdits(objects, base.treeHash, edits)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	commitHash, err := s.writeTxCommit(ctx, write.RepoPath, objects, treeHash, base.ref, write.Tx.TxID)
	if err != nil {
		return plumbing.ZeroHash, err
	}

	// Lock and check the ref before publishing: a lost compare-and-swap
	// publishes nothing, and the barrier that orders the objects also orders
	// the new ref value written in the lock.
	txn, err := beginRefUpdate(gitDir, refUpdate{
		Name:        plumbing.ReferenceName(mainRefName),
		Expected:    base.hash,
		Next:        commitHash,
		Message:     "ledgerdb tx " + write.Tx.TxID,
		NoSync:      !objects.sync,
		NoFullFlush: !objects.full,
	}, objects.ops, objects)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("update main ref: %w", err)
	}
	defer txn.abort()
	if err := objects.publish(); err != nil {
		return plumbing.ZeroHash, err
	}
	if hook := beforeRefUpdateHook; hook != nil {
		hook()
	}
	if err := txn.commit(); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("update main ref: %w", err)
	}
	return commitHash, nil
}

// checkStreamHead enforces optimistic concurrency on the document stream.
func (s *Store) checkStreamHead(write doc.TxWrite, currentHead string) error {
	if s.historyMode() != domain.HistoryModeAmend && currentHead != write.Tx.ParentHash {
		return domain.ErrHeadChanged
	}
	switch write.ExpectedStreamHead {
	case "":
		return nil
	case doc.ExpectNoStream:
		if currentHead != "" {
			return domain.ErrHeadChanged
		}
	default:
		if currentHead != write.ExpectedStreamHead {
			return domain.ErrHeadChanged
		}
	}
	return nil
}

// writeBase is the commit a write builds on. hash is ZeroHash (and ref, tree
// nil) when refs/heads/main does not exist yet.
type writeBase struct {
	hash     plumbing.Hash
	ref      *plumbing.Reference
	tree     *object.Tree
	treeHash plumbing.Hash
}

// loadWriteBase reads refs/heads/main the same way updateRefCAS compares it
// (loose ref, then packed-refs), so the CAS expectation is exactly what the
// commit was built on.
func loadWriteBase(repo *git.Repository, gitDir string) (writeBase, error) {
	name := plumbing.ReferenceName(mainRefName)
	if err := ensureMainRefIntact(gitDir); err != nil {
		return writeBase{}, err
	}
	hash, err := readRefValue(gitDir, name)
	if err != nil {
		return writeBase{}, fmt.Errorf("read main ref: %w", err)
	}
	if hash.IsZero() {
		return writeBase{}, nil
	}
	commit, err := repo.CommitObject(hash)
	if err != nil {
		return writeBase{}, fmt.Errorf("read main commit: %w", err)
	}
	tree, err := commit.Tree()
	if err != nil {
		return writeBase{}, fmt.Errorf("read main tree: %w", err)
	}
	return writeBase{
		hash:     hash,
		ref:      plumbing.NewHashReference(name, hash),
		tree:     tree,
		treeHash: commit.TreeHash,
	}, nil
}

// ensureMainRefIntact rejects a zero-length loose main ref (see
// errMainRefEmpty). readRefValue would treat it as absent, or fall back to a
// stale packed-refs value; either way history would be lost.
func ensureMainRefIntact(gitDir string) error {
	data, err := os.ReadFile(filepath.Join(gitDir, filepath.FromSlash(mainRefName)))
	if err != nil {
		// Missing is normal (new repository or packed ref); other read errors
		// are reported by readRefValue.
		return nil
	}
	if strings.TrimSpace(string(data)) == "" {
		return errMainRefEmpty
	}
	return nil
}

// requireRepository fails like acquireRepo when repoPath is not a git
// repository, so the write lock file is never created outside a repository.
func requireRepository(repoPath string) error {
	gitDir, err := resolveGitDir(repoPath)
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(gitDir, "HEAD")); err != nil {
		return fmt.Errorf("open git repo: %w", git.ErrRepositoryNotExists)
	}
	return nil
}

func loadStreamHeadHash(tree *object.Tree, streamPath string) (string, error) {
	if tree == nil {
		return "", nil
	}

	headPath := path.Join(streamPath, domain.StreamHeadFile)
	headContent, err := readTreeFile(tree, headPath)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return "", nil
		}
		return "", err
	}

	relPath := strings.TrimSpace(string(headContent))
	if relPath == "" {
		return "", nil
	}

	txPath := path.Join(streamPath, relPath)
	txBytes, err := readTreeFile(tree, txPath)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return "", fmt.Errorf("stream tx missing at %s", txPath)
		}
		return "", err
	}

	return hashBytes(txBytes), nil
}

func sleepWithBackoff(ctx context.Context, attempt int) error {
	// Full jitter (AWS pattern): sleep ∈ [0, base<<attempt) reduces thundering-herd retry collisions.
	delay := jitteredBackoff(attempt)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func jitteredBackoff(attempt int) time.Duration {
	maxDelay := int64(casBackoffBase) << attempt
	if maxDelay <= 0 {
		return casBackoffBase
	}
	return time.Duration(rand.Int64N(maxDelay))
}

func readTreeFile(tree *object.Tree, filePath string) ([]byte, error) {
	file, err := tree.File(filePath)
	if err != nil {
		return nil, err
	}

	reader, err := file.Reader()
	if err != nil {
		return nil, fmt.Errorf("read file %s: %w", filePath, err)
	}
	defer func() {
		_ = reader.Close()
	}()

	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("read file %s: %w", filePath, err)
	}

	return data, nil
}

func writeBlob(s storer.EncodedObjectStorer, data []byte) (plumbing.Hash, error) {
	obj := s.NewEncodedObject()
	obj.SetType(plumbing.BlobObject)
	writer, err := obj.Writer()
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	if _, err := io.Copy(writer, bytes.NewReader(data)); err != nil {
		_ = writer.Close()
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	if err := writer.Close(); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	return s.SetEncodedObject(obj)
}

func writeTree(s storer.EncodedObjectStorer, tree *object.Tree) (plumbing.Hash, error) {
	obj := s.NewEncodedObject()
	if err := tree.Encode(obj); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("encode tree: %w", err)
	}
	return s.SetEncodedObject(obj)
}

// writeTxCommit writes the commit of a transaction. Signed commits are created
// by `git commit-tree`, which reads the tree from disk, so the staged objects
// are published first; the commit object git writes is then tracked for the
// durability flush.
func (s *Store) writeTxCommit(ctx context.Context, repoPath string, objects *objectBatch, treeHash plumbing.Hash, baseRef *plumbing.Reference, txID string) (plumbing.Hash, error) {
	parentRef := baseRef
	if s.historyMode() == domain.HistoryModeAmend {
		parentRef = nil
	}
	if !s.options.SignCommits {
		return writeUnsignedCommit(objects, treeHash, parentRef, txID)
	}
	if err := objects.publish(); err != nil {
		return plumbing.ZeroHash, err
	}
	var gitConfig []string
	if objects.sync {
		// Ask git to fsync the commit object before renaming it into place
		// (git >= 2.36; older versions ignore the key and rely on the
		// writeout done by publish).
		gitConfig = []string{"core.fsync=loose-object", "core.fsyncMethod=fsync"}
	}
	commitHash, err := s.commitTree(ctx, repoPath, treeHash, parentRef, txID, gitConfig)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	objects.trackExternal(commitHash)
	return commitHash, nil
}

func writeUnsignedCommit(s storer.EncodedObjectStorer, treeHash plumbing.Hash, baseRef *plumbing.Reference, txID string) (plumbing.Hash, error) {
	author := object.Signature{
		Name:  "ledgerdb",
		Email: "ledgerdb@local",
		When:  time.Now().UTC(),
	}

	commit := &object.Commit{
		Author:       author,
		Committer:    author,
		Message:      fmt.Sprintf("ledgerdb tx %s", txID),
		TreeHash:     treeHash,
		ParentHashes: nil,
	}

	if baseRef != nil {
		commit.ParentHashes = []plumbing.Hash{baseRef.Hash()}
	}

	obj := s.NewEncodedObject()
	if err := commit.Encode(obj); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("encode commit: %w", err)
	}
	return s.SetEncodedObject(obj)
}

func (s *Store) historyMode() domain.HistoryMode {
	return domain.NormalizeHistoryMode(s.options.HistoryMode)
}

// writeSignedCommit creates a signed commit with `git commit-tree -S`.
func (s *Store) writeSignedCommit(ctx context.Context, repoPath string, treeHash plumbing.Hash, baseRef *plumbing.Reference, txID string) (plumbing.Hash, error) {
	return s.commitTree(ctx, repoPath, treeHash, baseRef, txID, nil)
}

// commitTree runs `git commit-tree -S` with optional `-c key=value` settings.
func (s *Store) commitTree(ctx context.Context, repoPath string, treeHash plumbing.Hash, baseRef *plumbing.Reference, txID string, gitConfig []string) (plumbing.Hash, error) {
	if err := ctx.Err(); err != nil {
		return plumbing.ZeroHash, err
	}

	message := fmt.Sprintf("ledgerdb tx %s", txID)
	args := make([]string, 0, 2*len(gitConfig)+8)
	for _, setting := range gitConfig {
		args = append(args, "-c", setting)
	}
	args = append(args, "-C", repoPath, "commit-tree", treeHash.String(), "-m", message)
	if baseRef != nil {
		args = append(args, "-p", baseRef.Hash().String())
	}
	if s.options.SignKey != "" {
		args = append(args, "-S"+s.options.SignKey)
	} else {
		args = append(args, "-S")
	}

	cmd := exec.CommandContext(ctx, "git", args...)
	now := time.Now().UTC()
	date := fmt.Sprintf("%d +0000", now.Unix())
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=ledgerdb",
		"GIT_AUTHOR_EMAIL=ledgerdb@local",
		"GIT_AUTHOR_DATE="+date,
		"GIT_COMMITTER_NAME=ledgerdb",
		"GIT_COMMITTER_EMAIL=ledgerdb@local",
		"GIT_COMMITTER_DATE="+date,
	)

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return plumbing.ZeroHash, fmt.Errorf("git commit-tree: %w: %s", err, msg)
		}
		return plumbing.ZeroHash, fmt.Errorf("git commit-tree: %w", err)
	}

	hash := strings.TrimSpace(stdout.String())
	if hash == "" {
		return plumbing.ZeroHash, errors.New("git commit-tree returned empty hash")
	}
	return plumbing.NewHash(hash), nil
}

func normalizeTreePath(p string) string {
	p = strings.ReplaceAll(p, "\\", "/")
	return strings.TrimPrefix(p, "./")
}

func txFileName(tx domain.Transaction) string {
	op := "unknown"
	switch tx.Op {
	case domain.TxOpPut:
		op = "put"
	case domain.TxOpPatch:
		op = "patch"
	case domain.TxOpDelete:
		op = "delete"
	case domain.TxOpMerge:
		op = "merge"
	}
	return fmt.Sprintf("%d_%s%s", tx.Timestamp, op, domain.TxFileExt)
}

func hashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
