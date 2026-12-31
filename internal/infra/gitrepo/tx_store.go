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
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// The ledger's branch (domain.MainRef) and the retry policy of a write that
// loses the compare-and-swap on it: at most casMaxRetries attempts, and
// between them waits that add up to less than casWaitBudget, the sum of
// casBackoffBase << n over the attempts that are followed by another (375
// ms). refLockPoll is how often a write that waits for the lock of main
// looks whether it is gone (awaitRetry).
const (
	mainRefName    = domain.MainRef
	casMaxRetries  = 5
	casBackoffBase = 25 * time.Millisecond
	casWaitBudget  = casBackoffBase * (1<<(casMaxRetries-1) - 1)
	refLockPoll    = time.Millisecond
)

// errMainRefEmpty reports a zero-length refs/heads/main: what the old
// non-atomic ref write (truncate, then write, no fsync) leaves behind after a
// power loss. Writing on top of it would start a new root commit and orphan
// the whole history, so writes refuse until the ref is restored.
var errMainRefEmpty = errors.New("refs/heads/main is empty, probably torn by a crash during an earlier write; " +
	"restore it (for example from `git fsck --lost-found`) before writing")

// LoadStreamHead returns the content hash (hex SHA-256) of the transaction
// the HEAD file of streamPath names on main of the repository of s, or ""
// when main, the stream or its HEAD does not exist, or HEAD is blank. With
// it comes the timestamp of that transaction as the name of its file tells
// it (<unix nanoseconds>_<op>.txpb, see txFileName): 0 for a name that
// does not begin with a number and "_" (tx/current.txpb, the one file of an
// amend-mode stream) and when there is no head.
//
// Errors: those of withMainTree, but a missing main; those of
// loadStreamHeadHash, which has no sentinel for a HEAD that names a file
// that does not exist.
// Concurrency: holds the handle of the repository for the read; main is
// resolved once, so the result is one commit's view.
// Why the timestamp is read from the name: the name is in hand once HEAD is
// resolved, so a put, which reads no transaction, learns what to stamp
// later than without a decode (doc.PutService); a file of that name is what
// a transaction stamped the same would replace.
//
// Time: O(p + T + x) | Space: O(T + x), where p is the cost of taking the
// handle (see acquireRepo), T the size of the trees on the path to the
// stream and x the size of the transaction.
func (s *Store) LoadStreamHead(ctx context.Context, streamPath string) (string, int64, error) {
	tree, release, err := s.withMainTree(ctx)
	if err != nil {
		if errors.Is(err, domain.ErrDocNotFound) {
			return "", 0, nil
		}
		return "", 0, err
	}
	defer release()
	hash, rel, err := loadStreamHeadHash(tree, normalizeTreePath(streamPath))
	// The digits before the first "_" of the file name, read by hand:
	// strconv allocates its error for a name without them, which is the
	// name of every head of an amend-mode stream. More than 19 digits, or
	// 19 past the largest int64 (they wrap below zero), are no timestamp.
	name := rel[bytes.LastIndexByte(rel, '/')+1:]
	digits := name[:max(bytes.IndexByte(name, '_'), 0)]
	var at int64
	if len(digits) <= 19 {
		for _, c := range digits {
			if c < '0' || c > '9' {
				return hash, 0, err
			}
			at = at*10 + int64(c-'0')
		}
	}
	return hash, max(at, 0), err
}

// PutTx appends one transaction to its document stream (and the state
// snapshot) in a single commit on refs/heads/main of the repository of s.
//
// The write's history mode decides the rest (see chain.TxWrite.HistoryMode):
// the name of the transaction's file, whether the commit has main as its
// parent, and whether the stream's head must be Tx.ParentHash.
//
// Concurrency: the commit is built on the current main and published with a
// git-compatible compare-and-swap (objstore.UpdateRef), retried with backoff
// when another writer moved main; the stream itself is checked against
// Tx.ParentHash (append mode) and write.ExpectedStreamHead (any mode), which
// fail with domain.ErrHeadChanged instead of retrying.
//
// Durability: that of the store, with the protocol of objstore (see its
// package comment): in DurabilityFull the new objects are written out and
// ordered before the ref moves, and one flush of the device after the move
// makes both durable before PutTx returns. The repository lock is held
// shared for the whole write so maintenance (gc, repack, prune) never
// removes objects of a write that has not published its ref yet.
//
// Guarantees: once the write is committed, and its locks are released, the
// packs are compacted when due: inline, or on the runtime's goroutine when
// background compaction is on. A compaction never fails or undoes the
// write: its failure goes to the owner of the runtime
// (RuntimeOptions.CompactionFailed), and an inline one stops when ctx ends.
// The result is zero with every error but domain.ErrDurabilityUnknown,
// which comes with the result of the write it is about: that write is
// committed (main names its commit), and is compacted like any other.
// Errors: those of putTx.
// Why the committed write is returned beside its error: the caller is told
// what main holds now, in place of a zero result it would have to read
// main to replace; the error still says that no flush made it durable.
//
// Time: O(W + c·(p + T + x)) | Space: O(W + T + x), where W is the size of
// the transaction and state bytes, T the size of the trees on the paths the
// write edits, x the size of the transaction at the head of the stream,
// which each attempt reads, c ≤ casMaxRetries the attempts and p the cost
// of taking the handle, once per attempt (see acquireRepo); a compaction
// that is due adds its own cost (see compactPacksIfDue).
func (s *Store) PutTx(ctx context.Context, write chain.TxWrite) (chain.PutResult, error) {
	out, err := s.putTx(ctx, write)
	if err != nil && !errors.Is(err, domain.ErrDurabilityUnknown) {
		return chain.PutResult{}, err
	}
	if s.rt.background.Load() {
		s.rt.scheduleCompaction(s.repoPath, out.gitDir, out.sync)
	} else {
		s.rt.compact(ctx, s.repoPath, out.gitDir, out.sync)
	}
	return out.result, err
}

// putOutcome is what a write that is committed hands PutTx: its result, and
// the git directory of the repository and whether the write synced, which
// the compaction after it needs.
type putOutcome struct {
	result chain.PutResult
	gitDir string
	sync   bool
}

// pendingTx is a write between its attempts: what the first attempt made
// and the later ones use again.
//
// Invariants: objects is nil until the first attempt took the handle; from
// then on gitDir is the git directory of the repository and edits place the
// blobs of the write, which objects holds staged.
type pendingTx struct {
	objects *objstore.Batch
	edits   []treeEdit
	gitDir  string
}

// putTx is PutTx without the compaction: it takes the repository lock and
// tries attemptTx until main stays still long enough.
//
// Guarantees: on error main is unmoved by this write and the outcome is
// zero, but for domain.ErrDurabilityUnknown: main moved and the write is
// committed, only the flush of the device that ends a write of full
// durability failed (TestRefFlushFailureIsReportedAsCommittedNotLost), and
// the outcome is that of the committed write. The objects it published
// before it failed (an attempt that failed after publish, or a signed
// commit, whose trees are published before the compare-and-swap) stay
// unreferenced until gc prunes them. No transaction file of the stream is
// ever replaced in the append mode: a write whose file is already there
// fails as a write on a stream that moved does (see writeTxBlobs).
// Errors: ctx.Err(); the error of domain.ParseDurability, wrapping
// domain.ErrInvalidDurability, for a store whose durability does not exist;
// git.ErrRepositoryNotExists, wrapped, when the path holds no repository;
// domain.ErrRepoBusy when maintenance holds the repository lock past the
// write timeout; domain.ErrHeadChanged, bare, when the stream's head is not
// the expected one, or holds the file of the transaction already; after
// casMaxRetries lost compare-and-swaps, domain.ErrHeadChanged wrapping the
// last ref error, which also matches domain.ErrRefChanged;
// domain.ErrDurabilityUnknown, wrapped (see Guarantees); the other errors
// of the steps, as they are.
// Concurrency: takes the repository lock shared for the whole write, and
// the handle for each attempt only: while it waits between two attempts the
// other operations of the process on the repository run, reads included.
// Why the lock takes the directory requireRepository resolved: resolving it
// a second time cost every write a stat (objstore.LockGitDirShared).
//
// Time: O(W + c·(p + T + x)) | Space: O(W + T + x), as for PutTx.
func (s *Store) putTx(ctx context.Context, write chain.TxWrite) (putOutcome, error) {
	if err := ctx.Err(); err != nil {
		return putOutcome{}, err
	}
	if s.durabilityErr != nil {
		return putOutcome{}, s.durabilityErr
	}
	gitDir, err := requireRepository(s.repoPath)
	if err != nil {
		return putOutcome{}, err
	}

	// Lock order: the cross-process repository lock is always taken before the
	// in-process handle, so in-process maintenance cannot deadlock writers.
	lock, err := objstore.LockGitDirShared(ctx, gitDir, s.rt.writeLockTimeout)
	if err != nil {
		return putOutcome{}, err
	}
	defer func() { _ = lock.Unlock() }()

	var pending pendingTx
	wait := casWaitBudget
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return putOutcome{}, err
		}
		commitHash, err := s.attemptTx(ctx, write, &pending)
		if err == nil || !errors.Is(err, storage.ErrReferenceHasChanged) {
			// The write is over: committed, also when its last flush
			// failed, or failed for a reason no other attempt changes.
			if err != nil && !errors.Is(err, domain.ErrDurabilityUnknown) {
				return putOutcome{}, err
			}
			result := chain.PutResult{CommitHash: commitHash.String(), TxHash: write.TxHash, TxID: write.Tx.TxID}
			return putOutcome{result: result, gitDir: pending.gitDir, sync: pending.objects.Sync}, err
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
		if err := awaitRetry(ctx, pending.gitDir, attempt, errors.Is(err, objstore.ErrRefLocked), &wait); err != nil {
			return putOutcome{}, err
		}
	}
}

// attemptTx is one attempt of a write, inside one acquisition of the
// handle: the first one stores the blobs of the write, which do not depend
// on the base commit, and every one tries commitTx on main as it is now.
//
// Guarantees: the handle is released when it returns, whatever happened.
// After a failed attempt the trees and the commit it staged are dropped, so
// that the next one builds them again on the new main; the blobs stay. The
// hash is that of the commit main was moved to, zero when it was not: it
// comes with domain.ErrDurabilityUnknown too (see commitTx), an attempt
// that staged nothing it could drop, since it published everything.
// Errors: those of acquireRepo, gitDirOf, writeTxBlobs and commitTx.
// Concurrency: holds the handle of the repository from its first line to
// its return. The handle may have been reopened since the attempt before
// (ForgetRepo), so the batch reads through the storer of this acquisition.
//
// Time: O(p + W + T + x) for the first attempt, O(p + T + x) for the others
// | Space: O(W + T + x), with the variables of PutTx.
func (s *Store) attemptTx(ctx context.Context, write chain.TxWrite, pending *pendingTx) (plumbing.Hash, error) {
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	defer release()

	if pending.objects == nil {
		gitDir, err := gitDirOf(repo)
		if err != nil {
			return plumbing.ZeroHash, err
		}
		objects := objstore.NewBatch(repo.Storer, gitDir, s.options.Durability, s.rt.durability)
		edits, err := writeTxBlobs(objects, write)
		if err != nil {
			return plumbing.ZeroHash, err
		}
		*pending = pendingTx{objects: objects, edits: edits, gitDir: gitDir}
	}
	objects := pending.objects
	objects.EncodedObjectStorer = repo.Storer

	mark := objects.Mark()
	commitHash, err := s.commitTx(ctx, repo, pending.gitDir, objects, write, pending.edits)
	if err != nil {
		objects.Rollback(mark)
	}
	return commitHash, err
}

// writeTxBlobs stores the blobs of a write and returns the tree edits that
// place them. The state entry reuses the stream tx blob when the bytes are
// identical (puts and deletes), so git keeps a single copy of the snapshot.
//
// Guarantees: the stream gets tx/<name> (txFileName in the append mode,
// current.txpb in the amend mode, as write.HistoryMode says) and a HEAD
// naming it; the state entry, when the write has one, gets tx/current.txpb
// and its HEAD. In the append mode the edit of the transaction file only
// adds (treeEdit.Add): applied to a tree that holds a file of that name
// already, it fails with domain.ErrHeadChanged and replaces nothing.
// Errors: those of objstore.WriteBlob.
// Why the file of an append-mode transaction must be new: its name is the
// timestamp and the operation of the transaction, so two transactions of
// one document stamped in the same nanosecond (a coarse clock, a clock set
// back) have one name, and the second would take the place of the first,
// which the chain of the stream still names as a parent. The writers stamp
// later than the head they read where they hold it; this refusal is what
// holds for the rest, a writer that holds no head and a file that is not
// the head.
// Concurrency: it reads nothing but its arguments; objects belongs to the
// write (or the integration) that calls.
//
// Time: O(W) | Space: O(W), where W is the size of the transaction and
// state bytes.
func writeTxBlobs(objects storer.EncodedObjectStorer, write chain.TxWrite) ([]treeEdit, error) {
	streamPath := normalizeTreePath(write.StreamPath)
	txFileName := txFileName(write.Tx)
	if write.HistoryMode == domain.HistoryModeAmend {
		txFileName = domain.TxCompactFile
	}
	relTxPath := path.Join(domain.TxDirName, txFileName)

	txBlobHash, err := objstore.WriteBlob(objects, write.TxBytes)
	if err != nil {
		return nil, err
	}
	headBlobHash, err := objstore.WriteBlob(objects, []byte(relTxPath+"\n"))
	if err != nil {
		return nil, err
	}
	// Room for the two files of the state entry too, which nearly every
	// write has: one allocation, where growing the slice made two.
	edits := make([]treeEdit, 2, 4)
	edits[0] = treeEdit{Path: path.Join(streamPath, relTxPath), Hash: txBlobHash, Mode: filemode.Regular, Add: write.HistoryMode != domain.HistoryModeAmend}
	edits[1] = treeEdit{Path: path.Join(streamPath, domain.StreamHeadFile), Hash: headBlobHash, Mode: filemode.Regular}
	if write.StatePath == "" || len(write.StateTxBytes) == 0 {
		return edits, nil
	}

	statePath := normalizeTreePath(write.StatePath)
	stateTxBlobHash := txBlobHash
	if !bytes.Equal(write.StateTxBytes, write.TxBytes) {
		stateTxBlobHash, err = objstore.WriteBlob(objects, write.StateTxBytes)
		if err != nil {
			return nil, err
		}
	}
	relStateTxPath := path.Join(domain.TxDirName, domain.TxCompactFile)
	stateHeadBlobHash, err := objstore.WriteBlob(objects, []byte(relStateTxPath+"\n"))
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
// (write.HistoryMode) or for the first write, and is dated as its
// transaction is: write.Tx.Timestamp, which the use case read from its
// clock port (the epoch for a timestamp before it, which git cannot
// write). The hash returned is that of the commit main holds through this
// attempt: the zero hash with every error but domain.ErrDurabilityUnknown,
// which is returned after main moved.
// Why the time of the transaction and not the wall clock: the adapter has
// no clock of its own to ask, and the commit of a transaction then says
// when the transaction was made, whatever the retries and the signing
// between the two took.
// Errors: the errors of loadWriteBase and loadStreamHeadHash;
// domain.ErrHeadChanged, bare, from checkStreamHead and for an append-mode
// write whose transaction file the stream already holds; the other errors
// of applyTreeEdits and those of writeTxCommit; wrapped, the errors of
// objstore.BeginRefUpdate (a lost compare-and-swap among them) and of
// objstore.RefTxn.Commit (domain.ErrDurabilityUnknown among them, with main
// moved); those of objstore.Batch.Publish.
//
// Time: O(T + x + w) | Space: O(T + x + w), where T is the size of the
// trees on the edited paths, x the size of the transaction at the head of
// the stream, read to compare its hash, and w the size of the objects
// published.
func (s *Store) commitTx(ctx context.Context, repo *git.Repository, gitDir string, objects *objstore.Batch, write chain.TxWrite, edits []treeEdit) (plumbing.Hash, error) {
	base, err := loadWriteBase(repo, gitDir)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	currentHead, _, err := loadStreamHeadHash(base.tree, normalizeTreePath(write.StreamPath))
	if err != nil {
		return plumbing.ZeroHash, err
	}
	if err := checkStreamHead(write, currentHead); err != nil {
		return plumbing.ZeroHash, err
	}

	treeHash, err := applyTreeEdits(objects, base.treeHash, edits)
	if err != nil {
		if errors.Is(err, domain.ErrHeadChanged) {
			// The file of the transaction is in the stream already: the
			// conflict of the stream, as checkStreamHead words it, without
			// the path the editor put in front.
			err = domain.ErrHeadChanged
		}
		return plumbing.ZeroHash, err
	}
	parent := base.ref
	if write.HistoryMode == domain.HistoryModeAmend {
		parent = nil // every commit of the amend mode is a new root
	}
	commitHash, err := s.writeTxCommit(ctx, objects, treeHash, parent, write.Tx.TxID, time.Unix(0, max(write.Tx.Timestamp, 0)))
	if err != nil {
		return plumbing.ZeroHash, err
	}

	// Lock and check the ref before publishing: a lost compare-and-swap
	// publishes nothing, and the barrier that orders the objects also orders
	// the new ref value written in the lock.
	txn, err := objstore.BeginRefUpdate(gitDir, objstore.RefUpdate{
		Name:        plumbing.ReferenceName(mainRefName),
		Expected:    base.hash,
		Next:        commitHash,
		Message:     "ledgerdb tx " + write.Tx.TxID,
		NoSync:      !objects.Sync,
		NoFullFlush: !objects.Full,
	}, objects.Ops, objects)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("update main ref: %w", err)
	}
	defer txn.Abort()
	if err := objects.Publish(); err != nil {
		return plumbing.ZeroHash, err
	}
	if hook := s.rt.hooks.beforeRefUpdate; hook != nil {
		hook()
	}
	if err := txn.Commit(); err != nil {
		if !errors.Is(err, domain.ErrDurabilityUnknown) {
			commitHash = plumbing.ZeroHash // main did not move
		}
		return commitHash, fmt.Errorf("update main ref: %w", err)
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

// loadWriteBase reads refs/heads/main the same way objstore.UpdateRef compares
// it (loose ref, then packed-refs), so the CAS expectation is exactly what the
// commit was built on.
//
// Guarantees: main is read once: the read that returns its value is the one
// that refuses a torn ref (objstore.ReadIntactRef). The update of the ref
// reads it once more, under its lock, to compare.
// Errors: errMainRefEmpty for a torn main, a zero-length loose ref:
// reading past it would take main for absent, or for a stale value of
// packed-refs, and history would be lost either way. Other errors name the
// failed step.
// Requires: the caller holds the handle of repo.
//
// Time: O(r + t) | Space: O(t), where r is the size of packed-refs, read
// only when the loose ref is missing, and t the size of the root tree.
func loadWriteBase(repo *git.Repository, gitDir string) (writeBase, error) {
	name := plumbing.ReferenceName(mainRefName)
	hash, torn, err := objstore.ReadIntactRef(gitDir, name)
	if err != nil {
		return writeBase{}, fmt.Errorf("read main ref: %w", err)
	}
	if torn {
		return writeBase{}, errMainRefEmpty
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
// errMainRefEmpty). objstore.ReadRef would treat it as absent, or fall back to
// a stale packed-refs value; either way history would be lost. It is the
// check of the readers of main that read it with objstore.ReadRef (the
// integration of a sync, the fast-forward of a fetch); a write makes the
// check with the read itself (loadWriteBase).
//
// Errors: errMainRefEmpty (no sentinel outside the package) when the loose
// ref holds only blanks.
//
// Time: O(1) | Space: O(1): one read of a 41-byte file.
func ensureMainRefIntact(gitDir string) error {
	data, err := os.ReadFile(filepath.Join(gitDir, filepath.FromSlash(mainRefName)))
	if err != nil {
		// Missing is normal (new repository or packed ref); other read errors
		// are reported by objstore.ReadRef.
		return nil
	}
	if strings.TrimSpace(string(data)) == "" {
		return errMainRefEmpty
	}
	return nil
}

// requireRepository returns the git directory of repoPath
// (objstore.ResolveGitDir), and fails like acquireRepo when it is not a git
// repository, so that the callers that would create a lock file there, or read
// a ref, stop first.
//
// Guarantees: the directory is spelled as repoPath is, its links not
// resolved; it holds a HEAD.
// Errors: git.ErrRepositoryNotExists, wrapped as acquireRepo wraps it, when
// the git directory objstore.ResolveGitDir names has no HEAD.
//
// Time: O(l) | Space: O(l), where l is len(repoPath); two stat calls.
func requireRepository(repoPath string) (string, error) {
	gitDir := objstore.ResolveGitDir(repoPath)
	if _, err := os.Stat(filepath.Join(gitDir, "HEAD")); err != nil {
		return "", fmt.Errorf("open git repo: %w", git.ErrRepositoryNotExists)
	}
	return gitDir, nil
}

// loadStreamHeadHash returns the content hash of the transaction the HEAD
// file of streamPath names in tree, or "" when tree is nil (no main yet), or
// the HEAD file is missing or blank, and what the HEAD file holds: the path
// of that transaction's file relative to the stream, nil without a head.
//
// Errors: one without a sentinel, which names the path, when HEAD names a
// file that does not exist; the errors of resolveHead and readTreeFile.
// Requires: the caller holds the handle the tree was read through.
//
// Time: O(T + x) | Space: O(T + x), where T is the size of the trees on the
// path to the stream and x the size of the transaction.
func loadStreamHeadHash(tree *object.Tree, streamPath string) (string, []byte, error) {
	if tree == nil {
		return "", nil, nil
	}
	rel, err := resolveHead(tree, path.Join(streamPath, domain.StreamHeadFile))
	if err != nil || len(rel) == 0 {
		return "", nil, err
	}
	txPath := path.Join(streamPath, string(rel))
	txBytes, err := readTreeFile(tree, txPath)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return "", nil, fmt.Errorf("stream tx missing at %s", txPath)
		}
		return "", nil, err
	}
	return domain.TxHash(txBytes), rel, nil
}

// resolveHead returns what the HEAD file at headPath of tree names: the
// text of the file without the white space around it, the path of the
// newest transaction relative to the directory of the file. It is the one
// reading of a HEAD file, of a stream and of a state entry alike.
//
// Guarantees: nil, without error, when there is no file at headPath or it
// is blank.
// Errors: those of readTreeFile, but a missing file.
// Requires: the caller holds the handle the tree was read through.
// Why bytes and not a string: every caller joins the name to a path at
// once, and a conversion that does not outlive that expression stays in a
// stack buffer (a state entry's HEAD is 16 bytes); a string returned from
// here would be allocated on every read and every write.
//
// Time: O(T + h) | Space: O(T + h), where T is the size of the trees on the
// path to the file and h its size.
func resolveHead(tree *object.Tree, headPath string) ([]byte, error) {
	content, err := readTreeFile(tree, headPath)
	if errors.Is(err, object.ErrFileNotFound) {
		return nil, nil
	}
	return bytes.TrimSpace(content), err
}

// awaitRetry waits before the retry that follows attempt, and takes what it
// waited out of budget, the time the write may still wait in all.
//
// A write that lost because main had moved first waits a random time below
// casBackoffBase << attempt (jitteredBackoff: writers that collided once
// spread their retries instead of colliding again); one that lost because
// the ref was locked does not. Then either waits for as long as the lock of
// main is there: its holder is about to move main, so an attempt made
// before it has is lost in advance, and one made long after it meets the
// next holder's lock.
//
// Guarantees: it returns as soon as the lock file of main is gone (looked
// at every refLockPoll), and when budget is spent at the latest: a write
// makes at most casMaxRetries attempts and waits less than casWaitBudget
// (375 ms) in all. With no budget left it returns at once, and the attempts
// that remain follow each other without a wait.
// Errors: ctx.Err() when ctx ends first.
// Why the lock is waited for: with waits drawn at random whatever the
// reason, a writer in a loop took the lock again within its own turnaround
// while the others slept tens of milliseconds, and they found it locked at
// every attempt, each attempt made into a held lock costing them the moment
// it was released. That starved a writer for all hundred attempts of
// TestCompactionRunsAlongsideWriters on a slow disk, where a lock is held
// for long.
//
// Time: O(k) | Space: O(1), where k ≤ budget/refLockPoll is the number of
// looks at the lock file, one lstat each; three timers at most.
func awaitRetry(ctx context.Context, gitDir string, attempt int, locked bool, budget *time.Duration) error {
	started := time.Now()
	defer func() { *budget -= time.Since(started) }()
	if !locked {
		if err := jitterSleep(ctx, min(jitteredBackoff(attempt), *budget)); err != nil {
			return err
		}
	}
	deadline := time.NewTimer(*budget - time.Since(started))
	defer deadline.Stop()
	poll := time.NewTicker(refLockPoll)
	defer poll.Stop()
	lockPath := filepath.Join(gitDir, filepath.FromSlash(mainRefName)) + ".lock"
	for {
		if _, err := os.Lstat(lockPath); err != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return nil
		case <-poll.C:
		}
	}
}

// jitterSleep waits for delay, or until ctx ends: the wait of awaitRetry,
// which draws the delay at random (full jitter, the AWS pattern).
//
// Errors: ctx.Err() when ctx ends first.
func jitterSleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// jitteredBackoff returns a random delay in [0, casBackoffBase << attempt).
//
// Requires: attempt is below 39, where the shift would overflow; a write
// makes at most casMaxRetries attempts.
// Concurrency: math/rand/v2's global source is safe for concurrent use.
func jitteredBackoff(attempt int) time.Duration {
	return time.Duration(rand.Int64N(int64(casBackoffBase) << attempt))
}

// readTreeFile returns the content of the file at filePath (slash
// separated) in tree.
//
// Errors: object.ErrFileNotFound, bare, when no file is at filePath (a
// directory there included); an error reading the blob, wrapped.
// Requires: the caller holds the handle the tree was read through.
//
// Time: O(T + f) | Space: O(T + f), where T is the size of the trees on
// filePath and f the size of the file.
func readTreeFile(tree *object.Tree, filePath string) ([]byte, error) {
	file, err := tree.File(filePath)
	if err != nil {
		return nil, err
	}
	data, err := blobBytes(&file.Blob)
	if err != nil {
		return nil, fmt.Errorf("read file %s: %w", filePath, err)
	}
	return data, nil
}

// blobBytes returns the content of blob in one buffer of the size the blob
// declares: the one read of a blob of this package, behind the texts each
// caller gives its failures.
//
// Guarantees: exactly blob.Size bytes, never nil.
// Errors: the error of opening the blob's reader, or of reading it, as it
// is; io.ErrUnexpectedEOF when the content ends before the declared size.
// Requires: the caller holds the handle the blob was read through.
// Why not io.ReadAll: it starts from 512 bytes and grows, copying what it
// read each time, although the size is known before the first byte.
//
// Time: O(b) | Space: O(b), where b is the size of the blob: one allocation.
func blobBytes(blob *object.Blob) ([]byte, error) {
	reader, err := blob.Reader()
	if err != nil {
		return nil, err
	}
	data := make([]byte, blob.Size)
	_, err = io.ReadFull(reader, data)
	_ = reader.Close()
	if err != nil {
		return nil, err
	}
	return data, nil
}

// writeTxCommit writes the commit of the transaction txID, dated when.
// Signed commits are created by `git commit-tree`, which reads the tree
// from disk, so the staged objects are published first; the commit object
// git writes is then tracked for the durability flush.
//
// Guarantees: the commit has parentRef as its parent, none when it is nil;
// its author and its committer are LedgerDB's, at when, to the second, in
// UTC.
// Errors: those of writeUnsignedCommit; for a signed commit, those of
// objstore.Batch.Publish and commitTree.
// Concurrency: the caller holds the handle of the repository, a signed
// commit included: git, and the program that signs for it, run while the
// other operations of the process on the repository wait.
//
// Time: O(1) | Space: O(1) for an unsigned commit; a signed one publishes
// the staged objects first (see objstore.Batch.Publish) and runs git.
func (s *Store) writeTxCommit(ctx context.Context, objects *objstore.Batch, treeHash plumbing.Hash, parentRef *plumbing.Reference, txID string, when time.Time) (plumbing.Hash, error) {
	if !s.options.SignCommits {
		return writeUnsignedCommit(objects, treeHash, parentRef, txID, when)
	}
	if err := objects.Publish(); err != nil {
		return plumbing.ZeroHash, err
	}
	var extras gitexec.Extra
	if objects.Sync {
		// Ask git to fsync the commit object before renaming it into place
		// (git >= 2.36; older versions ignore the key and rely on the
		// writeout done by publish).
		extras = gitexec.FsyncObject
	}
	commitHash, err := s.commitTree(ctx, treeHash, parentRef, txID, ledgerCommit(when), extras)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	objects.TrackExternal(commitHash)
	return commitHash, nil
}

// writeUnsignedCommit stores the commit of a transaction through s: author
// and committer "ledgerdb <ledgerdb@local>" at when, in UTC, the message
// "ledgerdb tx <txID>", and baseRef as the parent when there is one.
//
// Errors: go-git's error encoding the commit, wrapped; the errors of
// s.SetEncodedObject, as they are.
//
// Time: O(1) | Space: O(1): one commit object of a fixed shape.
func writeUnsignedCommit(s storer.EncodedObjectStorer, treeHash plumbing.Hash, baseRef *plumbing.Reference, txID string, when time.Time) (plumbing.Hash, error) {
	author := object.Signature{
		Name:  "ledgerdb",
		Email: "ledgerdb@local",
		When:  when.UTC(),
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
// It is what an unsigned replay keeps (integration.commitReplayed), so signing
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
func (id commitIdentity) env() []string {
	date := func(t time.Time) string { return "@" + strconv.FormatInt(t.Unix(), 10) + t.Format(" -0700") }
	return []string{
		"GIT_AUTHOR_NAME=" + id.author.Name, "GIT_AUTHOR_EMAIL=" + id.author.Email, "GIT_AUTHOR_DATE=" + date(id.author.When),
		"GIT_COMMITTER_NAME=" + id.committer.Name, "GIT_COMMITTER_EMAIL=" + id.committer.Email, "GIT_COMMITTER_DATE=" + date(id.committer.When),
	}
}

// commitTree runs `git commit-tree -S` in the repository of s, with the
// settings of extras (see gitexec.Extra).
//
// Guarantees: the commit's author and committer are who's, to the second, and
// its message "ledgerdb tx <txID>"; it is signed with the store's SignKey, or
// with the key git configures. git works on the path of s whatever GIT_DIR or
// GIT_OBJECT_DIRECTORY the environment exports (gitexec.Program.RunIn), so the
// commit lands in the object store the ref will be moved in.
// Errors: ctx.Err() before git starts; those of gitexec.Program.RunIn, which
// wrap the error of running git, followed by git's stderr, or ctx.Err() when
// ctx ended while git ran; one without a sentinel when git printed no hash.
// Concurrency: git writes the commit as a loose object, which needs no
// lock; a cancelled ctx kills the git process.
//
// Time: O(1) | Space: O(1), besides the git process.
func (s *Store) commitTree(ctx context.Context, treeHash plumbing.Hash, baseRef *plumbing.Reference, txID string, who commitIdentity, extras gitexec.Extra) (plumbing.Hash, error) {
	if err := ctx.Err(); err != nil {
		return plumbing.ZeroHash, err
	}

	args := make([]string, 0, 7)
	args = append(args, "commit-tree", treeHash.String(), "-m", "ledgerdb tx "+txID)
	if baseRef != nil {
		args = append(args, "-p", baseRef.Hash().String())
	}
	args = append(args, "-S"+s.options.SignKey)

	out, err := s.rt.git.RunIn(ctx, s.repoPath, gitexec.Call{Extras: extras, Env: who.env()}, args...)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	hash := strings.TrimSpace(out.Stdout)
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
func txFileName(tx domain.Transaction) string {
	return strconv.FormatInt(tx.Timestamp, 10) + "_" + tx.Op.String() + domain.TxFileExt
}
