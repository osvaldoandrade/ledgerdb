package gitrepo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/storage"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The ledger's branch and the retry policy of a write that loses the
// compare-and-swap on it: at most casMaxRetries attempts, the n-th (from 0)
// after a random wait below casBackoffBase << n.
const (
	mainRefName    = "refs/heads/main"
	casMaxRetries  = 5
	casBackoffBase = 25 * time.Millisecond
)

// errMainRefEmpty reports a zero-length refs/heads/main: what the old
// non-atomic ref write (truncate, then write, no fsync) leaves behind after a
// power loss. Writing on top of it would start a new root commit and orphan
// the whole history, so writes refuse until the ref is restored.
var errMainRefEmpty = errors.New("refs/heads/main is empty, probably torn by a crash during an earlier write; " +
	"restore it (for example from `git fsck --lost-found`) before writing")

// LoadStreamHead returns the content hash (hex SHA-256) of the transaction
// the HEAD file of streamPath names on main of the repository of s, or ""
// when main, the stream or its HEAD does not exist, or HEAD is blank.
//
// Errors: ctx.Err() before anything is read; the errors of acquireRepo;
// "read main ref: ...", "read main commit: ..." or "read main tree: ..."
// wrapping go-git's error; "stream tx missing at <path>" (no sentinel) when
// HEAD names a file that does not exist.
// Concurrency: holds the handle of the repository for the read; main is
// resolved once, so the result is one commit's view.
//
// Time: O(p·log p + T + x) | Space: O(p + T + x), where p is the number of
// files in objects/pack (see acquireRepo), T the size of the trees on the
// path to the stream and x the size of the transaction.
func (s *Store) LoadStreamHead(ctx context.Context, streamPath string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}

	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return "", err
	}
	defer release()

	tree, err := loadMainTree(repo)
	if err != nil {
		if errors.Is(err, domain.ErrDocNotFound) {
			return "", nil
		}
		return "", err
	}
	return loadStreamHeadHash(tree, normalizeTreePath(streamPath))
}

// PutTx appends one transaction to its document stream (and the state
// snapshot) in a single commit on refs/heads/main of the repository of s.
//
// The write's history mode decides the rest (see chain.TxWrite.HistoryMode):
// the name of the transaction's file, whether the commit has main as its
// parent, and whether the stream's head must be Tx.ParentHash.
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
//
// Guarantees: once the write succeeded, and its locks are released, the
// packs are compacted when due: inline, or on the runtime's goroutine when
// background compaction is on. A compaction never fails or undoes the write.
// Errors: those of putTx.
//
// Time: O(W + c·T) | Space: O(W + T), where W is the size of the
// transaction and state bytes, T the size of the trees on the paths the
// write edits and c ≤ casMaxRetries the attempts; a compaction that is due
// adds its own cost (see compactPacksIfDue).
func (s *Store) PutTx(ctx context.Context, write chain.TxWrite) (chain.PutResult, error) {
	out, err := s.putTx(ctx, write)
	if err != nil {
		return chain.PutResult{}, err
	}
	// After the write is acknowledged by the ref and every lock of the
	// write is released: compaction never delays or fails a write.
	if s.rt.background.Load() {
		s.rt.scheduleCompaction(s.repoPath, out.gitDir, out.sync)
	} else {
		_, _ = s.rt.compactPacksIfDue(context.WithoutCancel(ctx), s.repoPath, out.gitDir, out.sync)
	}
	return out.result, nil
}

// putOutcome is what a write that succeeded hands PutTx: its result, and
// the git directory of the repository and whether the write synced, which
// the compaction after it needs.
type putOutcome struct {
	result chain.PutResult
	gitDir string
	sync   bool
}

// putTx is PutTx without the compaction: it takes the repository lock and
// the handle, stores the blobs of the write once, and tries commitTx until
// main stays still long enough.
//
// Guarantees: on error main is unmoved by this write. The objects it
// published before it failed (an attempt that failed after publish, or a
// signed commit, whose trees are published before the compare-and-swap)
// stay unreferenced until gc prunes them.
// Errors: ctx.Err(); the error of domain.ParseDurability, wrapping
// domain.ErrInvalidDurability; "open git repo: ..." wrapping
// git.ErrRepositoryNotExists when the path holds no repository;
// domain.ErrRepoBusy when maintenance holds the repository lock past the
// write timeout; domain.ErrHeadChanged, bare, when the stream's head is not
// the expected one; after casMaxRetries lost compare-and-swaps,
// domain.ErrHeadChanged wrapping the last ref error, which also matches
// domain.ErrRefChanged; the other errors of the steps, as they are.
// Concurrency: takes the repository lock shared, then the handle, and
// releases both before it returns. It keeps both while it sleeps between
// attempts, so the other operations of the process on the repository wait
// for its retries too.
//
// Time: O(W + c·T) | Space: O(W + T), as for PutTx.
func (s *Store) putTx(ctx context.Context, write chain.TxWrite) (putOutcome, error) {
	if err := ctx.Err(); err != nil {
		return putOutcome{}, err
	}
	durability, err := domain.ParseDurability(string(s.options.Durability))
	if err != nil {
		return putOutcome{}, err
	}
	if err := requireRepository(s.repoPath); err != nil {
		return putOutcome{}, err
	}

	// Lock order: the cross-process repository lock is always taken before the
	// in-process handle, so in-process maintenance cannot deadlock writers.
	lock, err := LockRepoShared(ctx, s.repoPath, s.rt.writeLockTimeout)
	if err != nil {
		return putOutcome{}, err
	}
	defer func() { _ = lock.Unlock() }()

	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return putOutcome{}, err
	}
	defer release()

	gitDir, err := gitDirOf(repo)
	if err != nil {
		return putOutcome{}, err
	}
	objects := newObjectBatch(repo.Storer, gitDir, durability, s.rt.durability)
	defer objects.discard()

	// Blobs do not depend on the base commit: store them once for all attempts.
	edits, err := s.writeTxBlobs(objects, write)
	if err != nil {
		return putOutcome{}, err
	}

	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return putOutcome{}, err
		}
		mark := objects.mark()
		commitHash, err := s.commitTx(ctx, repo, gitDir, objects, write, edits)
		if err == nil {
			result := chain.PutResult{CommitHash: commitHash.String(), TxHash: write.TxHash, TxID: write.Tx.TxID}
			return putOutcome{result: result, gitDir: gitDir, sync: objects.sync}, nil
		}
		// Drop the trees and the commit of the attempt: a retry builds them
		// again on the new main. The blobs, staged before the mark, stay.
		objects.rollback(mark)
		if !errors.Is(err, storage.ErrReferenceHasChanged) {
			return putOutcome{}, err
		}
		if hook := s.rt.hooks.casRetry; hook != nil {
			hook(attempt)
		}
		if attempt == casMaxRetries-1 {
			// Keep the ref error in the chain: it tells callers the conflict
			// was contention on main (retryable), not a concurrent change to
			// this document.
			return putOutcome{}, fmt.Errorf("%w: %w", domain.ErrHeadChanged, err)
		}
		if err := sleepWithBackoff(ctx, attempt); err != nil {
			return putOutcome{}, err
		}
	}
}

// writeTxBlobs stores the blobs of a write and returns the tree edits that
// place them. The state entry reuses the stream tx blob when the bytes are
// identical (puts and deletes), so git keeps a single copy of the snapshot.
//
// Guarantees: the stream gets tx/<name> (txFileName in the append mode,
// current.txpb in the amend mode, as write.HistoryMode says) and a HEAD
// naming it; the state entry, when the write has one, gets tx/current.txpb
// and its HEAD.
// Errors: those of writeBlob.
//
// Time: O(W) | Space: O(W), where W is the size of the transaction and
// state bytes.
func (s *Store) writeTxBlobs(objects storer.EncodedObjectStorer, write chain.TxWrite) ([]treeEdit, error) {
	streamPath := normalizeTreePath(write.StreamPath)
	txFileName := txFileName(write.Tx)
	if write.HistoryMode == domain.HistoryModeAmend {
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
// retries).
//
// Requires: the caller holds the repository lock and the handle, and rolls
// objects back to its mark when the attempt fails.
// Guarantees: the commit has main as its parent, or none in the amend mode
// (write.HistoryMode) or for the first write.
// Errors: the errors of loadWriteBase and loadStreamHeadHash;
// domain.ErrHeadChanged from checkStreamHead; those of applyTreeEdits and
// writeTxCommit; "update main ref: ..." wrapping the errors of
// beginRefUpdate (a lost compare-and-swap among them) and of refTxn.commit;
// those of objectBatch.publish.
//
// Time: O(T + w) | Space: O(T + w), where T is the size of the trees on the
// edited paths and w the size of the objects published.
func (s *Store) commitTx(ctx context.Context, repo *git.Repository, gitDir string, objects *objectBatch, write chain.TxWrite, edits []treeEdit) (plumbing.Hash, error) {
	base, err := loadWriteBase(repo, gitDir)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	currentHead, err := loadStreamHeadHash(base.tree, normalizeTreePath(write.StreamPath))
	if err != nil {
		return plumbing.ZeroHash, err
	}
	if err := checkStreamHead(write, currentHead); err != nil {
		return plumbing.ZeroHash, err
	}

	treeHash, err := applyTreeEdits(objects, base.treeHash, edits)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	parent := base.ref
	if write.HistoryMode == domain.HistoryModeAmend {
		parent = nil // every commit of the amend mode is a new root
	}
	commitHash, err := s.writeTxCommit(ctx, objects, treeHash, parent, write.Tx.TxID)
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
	if hook := s.rt.hooks.beforeRefUpdate; hook != nil {
		hook()
	}
	if err := txn.commit(); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("update main ref: %w", err)
	}
	return commitHash, nil
}

// checkStreamHead enforces optimistic concurrency on the document stream.
//
// Guarantees: nil only when, in the append mode (write.HistoryMode), the
// stream's head is the transaction's parent, and, in any mode, the head is
// what the write expects: anything when ExpectedStreamHead is empty, no
// stream for chain.ExpectNoStream, that exact hash otherwise.
// Errors: domain.ErrHeadChanged, bare.
//
// Time: O(1) | Space: O(1).
func checkStreamHead(write chain.TxWrite, currentHead string) error {
	if write.HistoryMode != domain.HistoryModeAmend && currentHead != write.Tx.ParentHash {
		return domain.ErrHeadChanged
	}
	switch write.ExpectedStreamHead {
	case "":
		return nil
	case chain.ExpectNoStream:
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
//
// Errors: errMainRefEmpty for a torn main (ensureMainRefIntact); "read main
// ref: ...", "read main commit: ..." or "read main tree: ..." wrapping the
// cause.
// Requires: the caller holds the handle of repo.
//
// Time: O(r + t) | Space: O(t), where r is the size of packed-refs, read
// only when the loose ref is missing, and t the size of the root tree.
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
//
// Errors: errMainRefEmpty (no sentinel outside the package) when the loose
// ref holds only blanks.
//
// Time: O(1) | Space: O(1): one read of a 41-byte file.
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
//
// Errors: "open git repo: ..." wrapping git.ErrRepositoryNotExists when the
// git directory resolveGitDir names has no HEAD.
//
// Time: O(l) | Space: O(l), where l is len(repoPath); two stat calls.
func requireRepository(repoPath string) error {
	if _, err := os.Stat(filepath.Join(resolveGitDir(repoPath), "HEAD")); err != nil {
		return fmt.Errorf("open git repo: %w", git.ErrRepositoryNotExists)
	}
	return nil
}

// loadStreamHeadHash returns the content hash of the transaction the HEAD
// file of streamPath names in tree, or "" when tree is nil (no main yet), or
// the HEAD file is missing or blank.
//
// Errors: "stream tx missing at <path>" (no sentinel) when HEAD names a file
// that does not exist; the errors of readTreeFile.
// Requires: the caller holds the handle the tree was read through.
// Why the HEAD file is read inline: see LoadHeadTx; every write reads it.
//
// Time: O(T + x) | Space: O(T + x), where T is the size of the trees on the
// path to the stream and x the size of the transaction.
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

	return domain.TxHash(txBytes), nil
}

// sleepWithBackoff waits before the retry that follows attempt, a random
// time below casBackoffBase << attempt (full jitter, the AWS pattern: writers
// that collided once spread their retries instead of colliding again).
//
// Errors: ctx.Err() when ctx ends first.
//
// Time: O(1) | Space: O(1): one timer.
func sleepWithBackoff(ctx context.Context, attempt int) error {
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

// jitteredBackoff returns a random delay in [0, casBackoffBase << attempt),
// or casBackoffBase itself when the shift overflows.
//
// Concurrency: math/rand/v2's global source is safe for concurrent use.
//
// Time: O(1) | Space: O(1).
func jitteredBackoff(attempt int) time.Duration {
	maxDelay := int64(casBackoffBase) << attempt
	if maxDelay <= 0 {
		return casBackoffBase
	}
	return time.Duration(rand.Int64N(maxDelay))
}

// readTreeFile returns the content of the file at filePath (slash
// separated) in tree.
//
// Errors: object.ErrFileNotFound, bare, when no file is at filePath (a
// directory there included); "read file <path>: ..." wrapping an error
// reading the blob.
// Requires: the caller holds the handle the tree was read through.
//
// Time: O(T + f) | Space: O(T + f), where T is the size of the trees on
// filePath and f the size of the file.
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

// writeBlob stores data as a blob through s and returns its id.
//
// Errors: "write blob: ..." wrapping an error of the object's writer; the
// errors of s.SetEncodedObject, as they are.
//
// Time: O(d) | Space: O(d), where d is len(data).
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

// writeTree stores tree through s and returns its id.
//
// Requires: tree's entries are sorted in git's order (object.TreeEntrySorter).
// Errors: "encode tree: ..." wrapping go-git's error; the errors of
// s.SetEncodedObject, as they are.
//
// Time: O(e) | Space: O(e), where e is the number of entries.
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
//
// Guarantees: the commit has parentRef as its parent, none when it is nil.
// Errors: those of writeUnsignedCommit; for a signed commit, those of
// objectBatch.publish and commitTree.
//
// Time: O(1) | Space: O(1) for an unsigned commit; a signed one runs git.
func (s *Store) writeTxCommit(ctx context.Context, objects *objectBatch, treeHash plumbing.Hash, parentRef *plumbing.Reference, txID string) (plumbing.Hash, error) {
	if !s.options.SignCommits {
		return writeUnsignedCommit(objects, treeHash, parentRef, txID)
	}
	if err := objects.publish(); err != nil {
		return plumbing.ZeroHash, err
	}
	var extras gitExtra
	if objects.sync {
		// Ask git to fsync the commit object before renaming it into place
		// (git >= 2.36; older versions ignore the key and rely on the
		// writeout done by publish).
		extras = gitFsyncObject
	}
	commitHash, err := s.commitTree(ctx, treeHash, parentRef, txID, ledgerCommit(time.Now()), extras)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	objects.trackExternal(commitHash)
	return commitHash, nil
}

// writeUnsignedCommit stores the commit of a transaction through s: author
// and committer "ledgerdb <ledgerdb@local>" at the current UTC time, the
// message "ledgerdb tx <txID>", and baseRef as the parent when there is one.
//
// Errors: "encode commit: ..." wrapping go-git's error; the errors of
// s.SetEncodedObject, as they are.
//
// Time: O(1) | Space: O(1).
func writeUnsignedCommit(s storer.EncodedObjectStorer, treeHash plumbing.Hash, baseRef *plumbing.Reference, txID string) (plumbing.Hash, error) {
	author := object.Signature{
		Name:  "ledgerdb",
		Email: "ledgerdb@local",
		When:  time.Now().UTC(),
	}

	commit := &object.Commit{
		Author:    author,
		Committer: author,
		Message:   "ledgerdb tx " + txID,
		TreeHash:  treeHash,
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

// commitIdentity is who a commit written by `git commit-tree` is by, and
// when: git takes both signatures from its environment.
type commitIdentity struct {
	author, committer object.Signature
}

// ledgerCommit is the identity of a commit of LedgerDB's own: author and
// committer "ledgerdb <ledgerdb@local>", both at the second of now, UTC.
func ledgerCommit(now time.Time) commitIdentity {
	sig := object.Signature{Name: "ledgerdb", Email: "ledgerdb@local", When: now.UTC()}
	return commitIdentity{author: sig, committer: sig}
}

// replayedCommit is the identity of the signed rewrite of original that a
// sync replays on top of origin's main: the author of original, whole (name,
// email, date and zone), and its committer's name and email at now, UTC.
// It is what an unsigned replay keeps (replayer.commitReplayed), so signing
// a commit again does not rewrite who wrote it and when.
func replayedCommit(original *object.Commit, now time.Time) commitIdentity {
	return commitIdentity{
		author:    original.Author,
		committer: object.Signature{Name: original.Committer.Name, Email: original.Committer.Email, When: now.UTC()},
	}
}

// env returns the variables that make git write id into a commit: the name,
// the email and the date of the author and of the committer. A date goes as
// "@<unix seconds> <zone offset>", the form git stores, so the zone of each
// signature is kept; the "@" makes git read the number as seconds whatever
// its length (without it, a date before 1973 reads as a calendar date).
//
// Time: O(1) | Space: O(1): six short strings.
func (id commitIdentity) env() []string {
	date := func(t time.Time) string { return "@" + strconv.FormatInt(t.Unix(), 10) + t.Format(" -0700") }
	return []string{
		"GIT_AUTHOR_NAME=" + id.author.Name, "GIT_AUTHOR_EMAIL=" + id.author.Email, "GIT_AUTHOR_DATE=" + date(id.author.When),
		"GIT_COMMITTER_NAME=" + id.committer.Name, "GIT_COMMITTER_EMAIL=" + id.committer.Email, "GIT_COMMITTER_DATE=" + date(id.committer.When),
	}
}

// commitTree runs `git commit-tree -S` in the repository of s, with the
// settings of extras (see gitExtras).
//
// Guarantees: the commit's author and committer are who's, to the second,
// and its message "ledgerdb tx <txID>"; it is signed with the store's
// SignKey, or with the key git configures. git works on the path of s
// whatever GIT_DIR or GIT_OBJECT_DIRECTORY the environment exports
// (runGitIn), so the commit lands in the object store the ref will be
// moved in.
// Errors: ctx.Err() before git starts; runGitIn's "git commit-tree: ..."
// wrapping the error of running git, followed by git's trimmed stderr when
// it wrote one, or wrapping ctx.Err() when ctx ended while git ran; "git
// commit-tree returned empty hash".
// Concurrency: git writes the commit as a loose object, which needs no
// lock; a cancelled ctx kills the git process.
//
// Time: O(1) | Space: O(1), besides the git process.
func (s *Store) commitTree(ctx context.Context, treeHash plumbing.Hash, baseRef *plumbing.Reference, txID string, who commitIdentity, extras gitExtra) (plumbing.Hash, error) {
	if err := ctx.Err(); err != nil {
		return plumbing.ZeroHash, err
	}

	args := make([]string, 0, 7)
	args = append(args, "commit-tree", treeHash.String(), "-m", "ledgerdb tx "+txID)
	if baseRef != nil {
		args = append(args, "-p", baseRef.Hash().String())
	}
	args = append(args, "-S"+s.options.SignKey)

	out, err := s.rt.runGitIn(ctx, s.repoPath, gitCall{extras: extras, env: who.env()}, args...)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	hash := strings.TrimSpace(out.stdout)
	if hash == "" {
		return plumbing.ZeroHash, errors.New("git commit-tree returned empty hash")
	}
	return plumbing.NewHash(hash), nil
}

// normalizeTreePath turns a stream or state path into the form tree lookups
// take: forward slashes, without a leading "./".
//
// Time: O(l) | Space: O(l), where l is len(p).
func normalizeTreePath(p string) string {
	p = strings.ReplaceAll(p, "\\", "/")
	return strings.TrimPrefix(p, "./")
}

// txFileName returns the name of tx's file in an append-mode stream:
// "<unix nanoseconds>_<op>.txpb", where op is domain.TxOp.String(),
// "unknown" for an operation that is not valid.
//
// Time: O(1) | Space: O(1).
func txFileName(tx domain.Transaction) string {
	return strconv.FormatInt(tx.Timestamp, 10) + "_" + tx.Op.String() + domain.TxFileExt
}
