package gitrepo

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
)

// staleRefLockAge is how old a leftover "<ref>.lock" must be before it is
// treated as abandoned by a crashed writer. A writer holds a ref lock for the
// milliseconds its objects take to reach the disk, so a lock older than this
// is not a live writer's.
const staleRefLockAge = 30 * time.Second

// errRefLocked reports that another process currently holds the ref lock.
// It wraps errRefChanged so CAS loops retry it and drivers see
// domain.ErrRefChanged.
var errRefLocked = fmt.Errorf("%w: ref is locked by another writer", errRefChanged)

// refUpdate describes one compare-and-swap of a reference.
//
// Invariants: Name is a full name under refs/ (beginRefUpdate refuses any
// other); NoFullFlush matters only when NoSync is false.
type refUpdate struct {
	Name plumbing.ReferenceName
	// Expected is the value the ref must have now. plumbing.ZeroHash means
	// the ref must not exist (create-only).
	Expected plumbing.Hash
	// Next is the new value.
	Next plumbing.Hash
	// Message is recorded in the reflog.
	Message string
	// NoSync skips the fsyncs (relaxed durability): the move stays atomic and
	// lock-protected but may be lost on power loss. Syncing the ref is
	// pointless when the objects it points to were not synced either.
	NoSync bool
	// NoFullFlush (ordered durability) keeps the writeouts and the barrier
	// but replaces the final full device flush with a writeout.
	NoFullFlush bool
}

// gitDirOf returns the directory that holds refs/ and objects/ for repo.
//
// Errors: "ref update requires filesystem storage" (no sentinel) when repo
// is not stored in the operating system's filesystem.
// Requires: the caller holds the handle of repo.
//
// Time: O(1) | Space: O(1).
func gitDirOf(repo *git.Repository) (string, error) {
	fsStorage, ok := fsStorageOf(repo)
	if !ok {
		return "", errors.New("ref update requires filesystem storage")
	}
	return fsStorage.Filesystem().Root(), nil
}

// updateRefCAS moves a reference with git's lockfile protocol, so it
// interoperates with concurrent git processes (receive-pack, fetch, pack-refs,
// gc) and never leaves a torn or empty ref after a crash:
//
//  1. create "<ref>.lock" with O_EXCL (another writer holding it -> retryable error);
//  2. read the current value from the loose ref or packed-refs;
//  3. compare it with Expected (ZeroHash = must not exist);
//  4. write the new value into the lock file and fsync it;
//  5. rename the lock over the ref and fsync the directory;
//  6. append a reflog entry so every move can be audited and recovered.
//
// A mismatch returns an error wrapping errRefChanged, which matches both
// storage.ErrReferenceHasChanged and domain.ErrRefChanged. The
// fsyncs use the flush primitives of rt.
//
// Guarantees: on success the ref holds update.Next; on error it is
// unchanged and the lock this call took is removed (best effort: see abort).
// Errors: errRefLocked while another writer holds a fresh lock; the
// mismatch, "<ref> is at <current>, expected <expected>" after errRefChanged's
// text; the errors of beginRefUpdate and refTxn.commit otherwise, none of
// which matches errRefChanged.
// Concurrency: safe against any number of updates of the same ref, from
// this process or another one that follows git's protocol: exactly one
// creates the lock, and the others fail fast. It takes no lock of the
// process.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs, read only
// when the loose ref is missing or empty.
func (rt *Runtime) updateRefCAS(gitDir string, update refUpdate) error {
	txn, err := beginRefUpdate(gitDir, update, rt.durability, nil)
	if err != nil {
		return err
	}
	defer txn.abort()
	return txn.commit()
}

// refTxn is a ref update whose lock is held: the compare-and-swap succeeded
// and the new value is written (and written out) in the lock file, but the
// ref has not moved. A write publishes its objects in between, so the barrier
// that orders the objects also orders the new ref value.
//
// Invariants: the lock file exists until done is set, by commit (the lock
// became the ref) or by abort (the lock was removed).
// Concurrency: owned by the goroutine that began it; the ref lock keeps
// every other writer of the ref out until commit or abort.
type refTxn struct {
	gitDir   string
	update   refUpdate
	refPath  string
	lockPath string
	current  plumbing.Hash
	ops      durabilityOps
	// batch, when set, is the object batch published while the lock is
	// held; its barrier count tells commit whether the lock content was
	// already ordered.
	batch      *objectBatch
	barriersAt int
	done       bool
}

// beginRefUpdate takes the lock of update.Name, checks Expected and writes
// Next into the lock file (steps 1-4 of updateRefCAS, with a plain writeout
// instead of a full flush). commit or abort must follow.
//
// Guarantees: on error the lock this call created, if any, is removed (best
// effort: see abort).
// Errors: "invalid ref name ..." for a name outside refs/; "create ref
// directory: ..."; errRefLocked and the other errors of createRefLock; the
// mismatch, wrapping errRefChanged; the errors of readRefValue; "write ref
// lock: ...", "sync ref lock: ..." or "close ref lock: ..." wrapping the
// error of the file system.
// Concurrency: see updateRefCAS; the lock is held when it returns a refTxn.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs, read only
// when the loose ref is missing or empty.
func beginRefUpdate(gitDir string, update refUpdate, ops durabilityOps, batch *objectBatch) (*refTxn, error) {
	if update.Name == "" || !strings.HasPrefix(update.Name.String(), "refs/") {
		return nil, fmt.Errorf("invalid ref name %q", update.Name)
	}
	refPath := filepath.Join(gitDir, filepath.FromSlash(update.Name.String()))
	lockPath := refPath + ".lock"

	if err := os.MkdirAll(filepath.Dir(refPath), 0o755); err != nil {
		return nil, fmt.Errorf("create ref directory: %w", err)
	}

	lock, err := createRefLock(lockPath)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*refTxn, error) {
		_ = lock.Close()
		_ = removeShared(lockPath)
		return nil, err
	}

	current, err := readRefValue(gitDir, update.Name)
	if err != nil {
		return fail(err)
	}
	if current != update.Expected {
		return fail(fmt.Errorf("%w: %s is at %s, expected %s", errRefChanged,
			update.Name, current, update.Expected))
	}

	if _, err := lock.WriteString(update.Next.String() + "\n"); err != nil {
		return fail(fmt.Errorf("write ref lock: %w", err))
	}
	if !update.NoSync {
		if err := ops.writeout(lock); err != nil {
			return fail(fmt.Errorf("sync ref lock: %w", err))
		}
	}
	if err := lock.Close(); err != nil {
		_ = removeShared(lockPath)
		return nil, fmt.Errorf("close ref lock: %w", err)
	}
	txn := &refTxn{
		gitDir: gitDir, update: update, refPath: refPath, lockPath: lockPath,
		current: current, ops: ops, batch: batch,
	}
	if batch != nil {
		txn.barriersAt = batch.barriers
	}
	return txn, nil
}

// commit moves the ref (steps 5-6 of updateRefCAS). In synced durability the
// lock content is ordered before the rename (by the barrier of the objects
// published since beginRefUpdate, or by one issued here) and the ref
// directory then gets one full device flush, which makes the rename and
// everything written before it durable.
//
// Guarantees: on success the ref holds the new value and the lock is gone.
// The reflog line is appended before the rename, while the lock is held, as
// git does; a rename that then fails leaves that line behind.
// Errors: "ref update already committed" on a second call; "flush ref lock:
// ..." when the barrier fails and "commit ref: ..." when the rename fails,
// both with the ref unmoved and the lock still held for abort to remove. A
// failure of the final directory flush is not reported: the ref already
// moved, and a retry would apply the write twice.
// Concurrency: see refTxn.
//
// Time: O(1) | Space: O(1): a fixed number of system calls.
func (t *refTxn) commit() error {
	if t.done {
		return errors.New("ref update already committed")
	}
	if !t.update.NoSync && (t.batch == nil || t.batch.barriers == t.barriersAt) {
		if err := t.ops.barrier(t.lockPath); err != nil {
			return fmt.Errorf("flush ref lock: %w", err)
		}
	}

	// The reflog is written while the lock is held, like git does.
	appendReflog(t.gitDir, t.update, t.current)

	// On Windows the rename fails while another process reads the ref; it is
	// retried, as git for Windows does.
	if err := renameShared(t.lockPath, t.refPath); err != nil {
		return fmt.Errorf("commit ref: %w", err)
	}
	t.done = true
	switch {
	case t.update.NoSync:
	case t.update.NoFullFlush:
		// The ref already moved: a failing flush cannot be reported as a
		// failed write (a retry would apply it twice).
		_ = t.ops.dir(filepath.Dir(t.refPath))
	default:
		_ = t.ops.fullDir(filepath.Dir(t.refPath))
	}
	return nil
}

// abort releases the lock of an uncommitted update; after commit it does
// nothing, so callers defer it right after beginRefUpdate.
//
// Guarantees: an error removing the lock is dropped: a lock left behind goes
// stale after staleRefLockAge, and the next writer removes it.
// Concurrency: see refTxn.
//
// Time: O(1) | Space: O(1): one unlink, retried on Windows.
func (t *refTxn) abort() {
	if !t.done {
		// A lock left behind blocks every writer until it goes stale.
		_ = removeShared(t.lockPath)
		t.done = true
	}
}

// createRefLock creates the lock file at lockPath, exclusively, and opens it
// for writing.
//
// Guarantees: a lock older than staleRefLockAge, left by a writer that
// crashed between create and rename, is removed and the creation tried once
// more.
// Errors: errRefLocked when a fresh lock exists, or when the lock existed
// and was gone at the next look (its writer just finished); "create ref
// lock: ..." wrapping any other error of the file system.
// Concurrency: O_EXCL makes exactly one of the concurrent callers, in any
// process, own the lock.
// Why it takes a stale lock over: git leaves a stale lock for a person to
// delete, which would stop every write of an unattended database for good.
//
// Time: O(1) | Space: O(1): at most two attempts, each retried on Windows
// while the file is shared.
func createRefLock(lockPath string) (*os.File, error) {
	for attempt := 0; attempt < 2; attempt++ {
		// On Windows a lock another writer is renaming or deleting at this
		// moment refuses to be created with a sharing violation instead of
		// "exists": wait for it to settle.
		var lock *os.File
		err := retrySharing(func() error {
			var err error
			lock, err = os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
			return err
		})
		if err == nil {
			return lock, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("create ref lock: %w", err)
		}
		info, statErr := os.Stat(lockPath)
		if statErr != nil || time.Since(info.ModTime()) < staleRefLockAge {
			return nil, errRefLocked
		}
		// Left behind by a writer that crashed between create and rename.
		_ = removeShared(lockPath)
	}
	return nil, errRefLocked
}

// readRefValue returns the hash a direct reference points to, or ZeroHash
// when it does not exist. Loose refs take precedence over packed-refs.
//
// Guarantees: an empty loose ref counts as absent, and packed-refs decides
// (writes refuse an empty main before they get here: ensureMainRefIntact).
// Errors: "ref <name> is symbolic" and "ref <name> holds an invalid value"
// (no sentinel) for a loose ref that is not a hash; "read ref <name>: ..."
// wrapping an error reading it; the errors of readPackedRef.
// Concurrency: takes no lock. A ref is replaced by a rename, so a read sees
// the old or the new file whole; on Windows a read that meets the rename is
// retried.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs, read only
// when the loose ref is missing or empty.
func readRefValue(gitDir string, name plumbing.ReferenceName) (plumbing.Hash, error) {
	data, err := readFileShared(filepath.Join(gitDir, filepath.FromSlash(name.String())))
	switch {
	case err == nil:
		value := strings.TrimSpace(string(data))
		if value != "" {
			if strings.HasPrefix(value, "ref:") {
				return plumbing.ZeroHash, fmt.Errorf("ref %s is symbolic", name)
			}
			if !plumbing.IsHash(value) {
				return plumbing.ZeroHash, fmt.Errorf("ref %s holds an invalid value", name)
			}
			return plumbing.NewHash(value), nil
		}
		// An empty loose ref is treated as absent; packed-refs decides.
	case errors.Is(err, os.ErrNotExist):
	default:
		return plumbing.ZeroHash, fmt.Errorf("read ref %s: %w", name, err)
	}
	return readPackedRef(gitDir, name)
}

// readPackedRef returns the hash packed-refs lists for name, or ZeroHash
// when the file is missing or does not list it.
//
// Guarantees: comments and peeled lines ("^...") are skipped; a line whose
// hash is not one is ignored.
// Errors: "read packed-refs: ..." wrapping an error opening or reading the
// file, bufio.ErrTooLong for a line above 1 MiB included.
// Concurrency: takes no lock; git replaces packed-refs by a rename, so the
// file read is one version of it.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs; the line
// buffer starts at 64 KiB and may grow to 1 MiB.
func readPackedRef(gitDir string, name plumbing.ReferenceName) (plumbing.Hash, error) {
	var f *os.File
	err := retrySharing(func() error {
		var err error
		f, err = os.Open(filepath.Join(gitDir, "packed-refs"))
		return err
	})
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return plumbing.ZeroHash, nil
		}
		return plumbing.ZeroHash, fmt.Errorf("read packed-refs: %w", err)
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || line[0] == '#' || line[0] == '^' {
			continue
		}
		hash, ref, ok := strings.Cut(line, " ")
		if ok && ref == name.String() && plumbing.IsHash(hash) {
			return plumbing.NewHash(hash), nil
		}
	}
	if err := scanner.Err(); err != nil && !errors.Is(err, io.EOF) {
		return plumbing.ZeroHash, fmt.Errorf("read packed-refs: %w", err)
	}
	return plumbing.ZeroHash, nil
}

// appendReflog records a ref move in logs/<ref>. It is best effort: a reflog
// failure must never fail a write that is otherwise committed.
//
// Guarantees: one line in git's format, "<previous> <next> ledgerdb
// <ledgerdb@local> <unix seconds> +0000\t<message>\n", with the message
// trimmed, its line breaks turned into spaces, and "ledgerdb: update" when it
// is empty.
// Concurrency: runs with the ref lock held, so the moves of one ref are
// logged in the order they happen.
//
// Time: O(m) | Space: O(m), where m is the length of the message.
func appendReflog(gitDir string, update refUpdate, previous plumbing.Hash) {
	logPath := filepath.Join(gitDir, "logs", filepath.FromSlash(update.Name.String()))
	if err := os.MkdirAll(filepath.Dir(logPath), 0o755); err != nil {
		return
	}
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return
	}
	message := strings.ReplaceAll(strings.TrimSpace(update.Message), "\n", " ")
	if message == "" {
		message = "ledgerdb: update"
	}
	line := fmt.Sprintf("%s %s ledgerdb <ledgerdb@local> %d +0000\t%s\n",
		previous, update.Next, time.Now().UTC().Unix(), message)
	_, _ = f.WriteString(line)
	_ = f.Close()
}

// syncDir flushes a directory entry (rename) to stable storage, device cache
// included, exactly as syncDirFull does, but reports nothing. Its callers
// (the manifest writer, maintenance, sync) flush after a rename that already
// happened: the change is made, and a failed flush cannot undo it.
//
// Time: O(1) | Space: O(1): three system calls, none on Windows.
func syncDir(dir string) {
	_ = syncDirFull(dir)
}
