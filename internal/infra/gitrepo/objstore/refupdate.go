package objstore

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// staleRefLockAge is how old a leftover "<ref>.lock" must be before it is
// treated as abandoned by a crashed writer: domain.StaleRefLockAge, the age
// from which the health report calls a lock stale too.
const staleRefLockAge = domain.StaleRefLockAge

// refTakeoverLockFile is the file, in the git directory, whose advisory
// lock serializes the takeovers of stale ref locks (takeOverRefLock).
// It sits outside refs/, where git reads every file as a ref. Like
// ledgerdb.lock it is created on first use, stays empty and is never
// removed: it is the target of a lock, not a marker.
const refTakeoverLockFile = "ledgerdb-reflock.lock"

// ErrRefLocked reports that another process currently holds the ref lock.
// It wraps ErrRefChanged so CAS loops retry it and drivers see
// domain.ErrRefChanged.
var ErrRefLocked = fmt.Errorf("%w: ref is locked by another writer", ErrRefChanged)

// errRefLockLost reports that the lock of an update was taken over as stale
// while the update still ran: it held the lock for staleRefLockAge or more.
// Whoever took it over may have moved the ref, so the comparison the update
// made no longer holds; it wraps ErrRefChanged, and the caller starts again
// from the ref as it is now.
var errRefLockLost = fmt.Errorf("%w: ref lock was taken over as stale", ErrRefChanged)

// ErrDurabilityUnknown is domain.ErrDurabilityUnknown, the same value under
// the name the adapter always gave it: a ref that moved, so that the write
// is committed and every reader sees it, but whose final device flush
// failed. The sentinel lives in the domain, where the use cases and the
// drivers that must tell such a write from a failed one can name it; an
// error matches the one exactly when it matches the other.
var ErrDurabilityUnknown = domain.ErrDurabilityUnknown

// RefUpdate describes one compare-and-swap of a reference.
//
// Invariants: Name is a full name under refs/ (BeginRefUpdate refuses any
// other); NoFullFlush matters only when NoSync is false.
type RefUpdate struct {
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

// UpdateRef moves a reference with git's lockfile protocol, so it
// interoperates with concurrent git processes (receive-pack, fetch, pack-refs,
// gc) and never leaves a torn or empty ref after a crash:
//
//  1. create "<ref>.lock" with O_EXCL (another writer holding it -> retryable
//     error; a lock abandoned by a crashed writer is taken over first);
//  2. read the current value from the loose ref or packed-refs;
//  3. compare it with Expected (ZeroHash = must not exist);
//  4. write the new value into the lock file and fsync it;
//  5. append a reflog entry, while the lock is held, so every move can be
//     audited and recovered;
//  6. make sure the lock is still this update's, rename it over the ref and
//     fsync the directory.
//
// A mismatch returns an error wrapping ErrRefChanged, which matches both
// storage.ErrReferenceHasChanged and domain.ErrRefChanged. The
// fsyncs use the flush primitives ops.
//
// Guarantees: on success the ref holds update.Next; on error it is
// unchanged and the lock this call took is removed (best effort: see Abort),
// with one exception: ErrDurabilityUnknown means the ref does hold
// update.Next, and only the device flush that makes the move durable failed.
// Errors: ErrRefLocked while another writer holds a fresh lock; the
// mismatch, which names the ref, the value found and the one expected;
// errRefLockLost, which matches ErrRefChanged too; the errors of
// BeginRefUpdate and RefTxn.Commit otherwise, none of which matches
// ErrRefChanged.
// Concurrency: safe against any number of updates of the same ref, from
// this process or another one that follows git's protocol: O_EXCL lets
// exactly one of them create the lock, and the others fail fast. A lock
// left by a crashed writer is removed by one updater at a time, which
// removes that lock and no other (takeOverRefLock), so two updaters never
// both believe they hold the ref. It takes no lock of the process.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs, read only
// when the loose ref is missing or empty.
func UpdateRef(gitDir string, update RefUpdate, ops Ops) error {
	txn, err := BeginRefUpdate(gitDir, update, ops, nil)
	if err != nil {
		return err
	}
	defer txn.Abort()
	return txn.Commit()
}

// RefTxn is a ref update whose lock is held: the compare-and-swap succeeded
// and the new value is written (and written out) in the lock file, but the
// ref has not moved. A write publishes its objects in between, so the barrier
// that orders the objects also orders the new ref value.
//
// Invariants: the lock file exists, and lock is its open descriptor, until
// Commit or Abort releases it; done is set once nothing of the update is
// left to release: by Commit (the lock became the ref), by Abort (the lock
// was removed) or when the lock turned out to be lost (errRefLockLost). The
// ref's file is lockPath without its ".lock".
// Concurrency: owned by the goroutine that began it; the ref lock keeps
// every other writer of the ref out until Commit or Abort.
// Why the field order, and no field for the path of the ref: done sits in
// the padding after current, and the ref's path is a prefix of the lock's,
// so the open lock, its age and the table of the runtime leave the value in
// the size class it had, which every write allocates.
type RefTxn struct {
	gitDir   string
	update   RefUpdate
	lockPath string
	current  plumbing.Hash
	done     bool
	ops      Ops
	// batch, when set, is the object batch published while the lock is
	// held; its barrier count tells Commit whether the lock content was
	// already ordered.
	batch      *Batch
	barriersAt int32
	// lock is the lock file as this update created it, kept open until the
	// ref moves or the update is abandoned: it is the identity of the lock,
	// which closeLock asks, right before the rename, whether it is still
	// the lock at lockPath. It is nil where a lock cannot be held open
	// (keepsRefLockOpen): there the update closed the file once it was
	// written, and knows it by its content. begun is when the update
	// started, in Unix nanoseconds of the wall clock, the clock other
	// writers judge the age of the lock file by.
	lock  *os.File
	begun int64
}

// BeginRefUpdate takes the lock of update.Name, checks Expected and writes
// Next into the lock file (steps 1-4 of UpdateRef, with a plain writeout
// instead of a full flush). Commit or Abort must follow.
//
// Guarantees: on error the lock this call created, if any, is removed (best
// effort: see Abort). The directory of the ref is created when it is
// missing.
// Errors: ErrRefLocked and the other errors of createRefLock; the mismatch,
// wrapping ErrRefChanged; the errors of ReadRef; one without a sentinel for
// a name outside refs/. Other errors name the failed step and wrap the
// error of the file system.
// Concurrency: see UpdateRef; the lock is held when it returns a RefTxn,
// and its file open where it can be (keepsRefLockOpen).
// Why the directory is looked at only after the lock failed: main, and
// every ref that was moved before, has its directory, and asking first cost
// each update a stat. A lock that cannot be created for any reason but a
// writer holding it asks, so that a directory that cannot be made is still
// reported as that.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs, read only
// when the loose ref is missing or empty.
func BeginRefUpdate(gitDir string, update RefUpdate, ops Ops, batch *Batch) (*RefTxn, error) {
	if update.Name == "" || !strings.HasPrefix(update.Name.String(), "refs/") {
		return nil, fmt.Errorf("invalid ref name %q", update.Name)
	}
	lockPath := filepath.Join(gitDir, filepath.FromSlash(update.Name.String())) + ".lock"

	// Read before the lock exists: the age closeLock derives from it is
	// then never less than the age other writers see in the file's time.
	begun := time.Now().UnixNano()
	lock, err := createRefLock(gitDir, lockPath)
	if err != nil && !errors.Is(err, ErrRefLocked) {
		if mkErr := os.MkdirAll(filepath.Dir(lockPath), 0o755); mkErr != nil {
			return nil, fmt.Errorf("create ref directory: %w", mkErr)
		}
		if errors.Is(err, os.ErrNotExist) {
			lock, err = createRefLock(gitDir, lockPath)
		}
	}
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*RefTxn, error) {
		_ = lock.Close()
		_ = platform.RemoveShared(lockPath)
		return nil, err
	}

	current, err := ReadRef(gitDir, update.Name)
	if err != nil {
		return fail(err)
	}
	if current != update.Expected {
		return fail(fmt.Errorf("%w: %s is at %s, expected %s", ErrRefChanged,
			update.Name, current, update.Expected))
	}

	if _, err := lock.WriteString(update.Next.String() + "\n"); err != nil {
		return fail(fmt.Errorf("write ref lock: %w", err))
	}
	if !update.NoSync {
		if err := ops.Writeout(lock); err != nil {
			return fail(fmt.Errorf("sync ref lock: %w", err))
		}
	}
	if !keepsRefLockOpen {
		if err := lock.Close(); err != nil {
			return fail(fmt.Errorf("close ref lock: %w", err))
		}
		lock = nil
	}
	txn := &RefTxn{
		gitDir: gitDir, update: update, lockPath: lockPath,
		current: current, ops: ops, batch: batch, lock: lock, begun: begun,
	}
	if batch != nil {
		txn.barriersAt = batch.barriers
	}
	return txn, nil
}

// Commit moves the ref (steps 5-6 of UpdateRef). In synced durability the
// lock content is ordered before the rename (by the barrier of the objects
// published since BeginRefUpdate, or by one issued here). In full
// durability the ref directory then gets one full device flush, which makes
// the rename and everything written before it durable; in ordered
// durability it is written out instead.
//
// Guarantees: on success the ref holds the new value and the lock is gone.
// The lock renamed over the ref is the one this update created: that is
// asked last, after the barrier and the reflog line, however long they
// took (closeLock). The reflog line is appended before the rename, while
// the lock is held, as git does; a rename that then fails, or a lock found
// lost, leaves that line behind.
// Errors: one without a sentinel on a second call; a failure of the
// barrier, named by its step and wrapping its cause; errRefLockLost when
// the lock was taken over as stale meanwhile, and a failure to close the
// lock (where it is held open until here: keepsRefLockOpen) or of the
// rename, each named by its step and wrapping its cause; all with the ref
// unmoved (and, but for a lost lock, the lock still held for Abort to
// remove). In full durability a failure of the final device flush is
// ErrDurabilityUnknown wrapping the cause: the ref did move, the write is
// committed, and the caller must not retry it. In ordered durability the
// final writeout is best effort, as the mode promises no device flush.
// Concurrency: see RefTxn.
//
// Time: O(1) | Space: O(1): a fixed number of system calls.
func (t *RefTxn) Commit() error {
	if t.done {
		return errors.New("ref update already committed")
	}
	if !t.update.NoSync && (t.batch == nil || t.batch.barriers == t.barriersAt) {
		if err := t.ops.Barrier(t.lockPath); err != nil {
			return fmt.Errorf("flush ref lock: %w", err)
		}
	}

	appendReflog(t.gitDir, t.update, t.current, time.Now())

	if err := t.closeLock(); err != nil {
		return err
	}
	// On Windows the rename fails while another process reads the ref; it is
	// retried, as git for Windows does.
	refPath := strings.TrimSuffix(t.lockPath, ".lock")
	if err := platform.RenameShared(t.lockPath, refPath); err != nil {
		return fmt.Errorf("commit ref: %w", err)
	}
	t.done = true
	switch {
	case t.update.NoSync:
	case t.update.NoFullFlush:
		// The ref already moved: a failing writeout cannot be reported as a
		// failed write (a retry would apply it twice), and ordered
		// durability promises no more than the order of what was written.
		_ = t.ops.Dir(filepath.Dir(refPath))
	default:
		if err := t.ops.FullDir(filepath.Dir(refPath)); err != nil {
			return fmt.Errorf("%w: flush %s: %w", ErrDurabilityUnknown, filepath.Dir(refPath), err)
		}
	}
	return nil
}

// Abort releases the lock of an uncommitted update; after Commit it does
// nothing, so callers defer it right after BeginRefUpdate.
//
// Guarantees: the lock file is removed only while it is still the one this
// update created (closeLock); an error removing it is dropped: a lock left
// behind goes stale after staleRefLockAge, and the next writer removes it.
// Concurrency: see RefTxn.
//
// Time: O(1) | Space: O(1): the check of closeLock, one close and one
// unlink, retried on Windows.
func (t *RefTxn) Abort() {
	if t.done {
		return
	}
	if !errors.Is(t.closeLock(), errRefLockLost) {
		_ = platform.RemoveShared(t.lockPath)
	}
	t.done = true
}

// closeLock makes sure the file at lockPath is still the one this update
// created, and closes it, which must happen before it is renamed or removed
// (Windows refuses both on an open file). Commit calls it as its last step
// before the rename, and Abort before it removes the file.
//
// A writer that held its lock for staleRefLockAge looks crashed to the
// others, and one of them may have taken the lock over, moved the ref and
// left a lock of its own at the same path: renaming or removing that file
// would publish, or destroy, another writer's update. A writer gets that
// old while it waits inside Commit (a barrier that hangs, a process that
// was stopped), so the lock is asked here, where the answer is used, and
// its age is read here too, not when Commit began.
//
// A lock held open is asked always whether its file still has a name
// (lockIsLinked): one system call, whatever the age of the update. Once
// the update is half of staleRefLockAge old, the file at lockPath is
// compared with the lock (ownsLock): by then a writer may have taken it for
// abandoned, and the comparison also holds where a file removed while it is
// open keeps its link (a network file system). A lock that had to be closed
// (keepsRefLockOpen) has only that comparison, by its content: younger, no
// writer may have taken it for abandoned, and the common write reads
// nothing.
//
// Guarantees: lock is closed and nil afterwards, whatever is returned; a
// second call closes nothing. On errRefLockLost done is set: nothing at
// lockPath belongs to this update.
// Errors: errRefLockLost; the error of closing the file, wrapped, with the
// lock still at lockPath.
// Concurrency: see RefTxn. The check and the rename that follows are two
// system calls with a close between them: a takeover in that instant is
// not seen. No pause of the update before the check, however long, opens
// that window.
//
// Time: O(1) | Space: O(1): one fstat and one close; for an old update two
// stats more, or one read of the lock file where it is not held open.
func (t *RefTxn) closeLock() error {
	lock := t.lock
	if lock == nil && keepsRefLockOpen {
		return nil // closed by an earlier call
	}
	t.lock = nil
	owned := lock == nil || lockIsLinked(lock)
	if owned && time.Now().UnixNano()-t.begun >= int64(staleRefLockAge/2) {
		owned = t.ownsLock(lock)
	}
	if !owned {
		if lock != nil {
			_ = lock.Close()
		}
		t.done = true
		return errRefLockLost
	}
	if lock == nil {
		return nil // closed when it was written: see BeginRefUpdate
	}
	if err := lock.Close(); err != nil {
		return fmt.Errorf("close ref lock: %w", err)
	}
	return nil
}

// ownsLock reports whether the file at lockPath is still the lock this
// update created. Held open (lock is not nil), it is the file lock has open
// (os.SameFile). Where the update had to close it (keepsRefLockOpen), it is
// the file that holds exactly what the update wrote: a writer that took the
// lock over wrote its own next value there, or nothing yet, and two updates
// to one value cannot both be under way, since the value is the hash of a
// commit each of them made.
//
// A path that names nothing, or cannot be read, is not the lock.
//
// Time: O(1) | Space: O(1): two stats, or one read of at most a line.
func (t *RefTxn) ownsLock(lock *os.File) bool {
	if lock == nil {
		data, err := os.ReadFile(t.lockPath)
		return err == nil && string(data) == t.update.Next.String()+"\n"
	}
	opened, err := lock.Stat()
	if err != nil {
		return false
	}
	named, err := os.Stat(t.lockPath)
	return err == nil && os.SameFile(opened, named)
}

// createRefLock creates the lock file at lockPath, exclusively, and opens it
// for writing.
//
// Guarantees: a lock older than staleRefLockAge, left by a writer that
// crashed between create and rename, is taken over (takeOverRefLock) and
// the creation tried once more.
// Errors: ErrRefLocked when a fresh lock exists, when the lock existed and
// was gone at the next look (its writer just finished), when another writer
// is taking the stale lock over, or created its own first; any other error
// of the file system, wrapped.
// Concurrency: O_EXCL makes exactly one of the concurrent callers, in any
// process, create the lock; it says nothing about a lock being removed,
// which is why a stale one is removed under a lock of its own.
// Why it takes a stale lock over: git leaves a stale lock for a person to
// delete, which would stop every write of an unattended database for good.
//
// Time: O(1) | Space: O(1): at most two attempts, each retried on Windows
// while the file is shared.
func createRefLock(gitDir, lockPath string) (*os.File, error) {
	for attempt := 0; attempt < 2; attempt++ {
		// On Windows a lock another writer is renaming or deleting at this
		// moment refuses to be created with a sharing violation instead of
		// "exists": wait for it to settle.
		var lock *os.File
		err := platform.RetrySharing(func() error {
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
		found, err := os.Stat(lockPath)
		if attempt > 0 || err != nil || time.Since(found.ModTime()) < staleRefLockAge || !takeOverRefLock(gitDir, lockPath, found) {
			return nil, ErrRefLocked
		}
	}
	return nil, ErrRefLocked
}

// takeOverRefLock removes the lock file at lockPath, which the caller found
// to be found, a lock a crashed writer left (older than staleRefLockAge),
// and reports whether the caller may try to create its own.
//
// Removing a lock is the one step of the protocol O_EXCL does not protect:
// two writers that both find the old lock stale would each remove "the
// stale lock", and the second would remove the lock the first had just
// created in its place, after which both hold the ref. So takeovers are
// serialized under an exclusive advisory lock on refTakeoverLockFile, and
// under it the lock is looked at again: it is removed only when it is still
// the file the caller found (os.SameFile) and still stale (a new lock can
// get the inode number of the one it replaced).
//
// Guarantees: false, with nothing removed, when another writer is taking a
// lock over at this moment (the takeover lock is not waited for) and when
// the lock was replaced since the caller looked. True when the stale lock
// is gone, removed by this call or by another taker in between.
// Errors: none: a takeover lock that cannot be opened or taken, and a lock
// that cannot be removed, read as "locked", which the caller retries.
// Concurrency: safe against takers in any process; the takeover lock is
// released before it returns. It is taken only on this path: a write that
// meets no stale lock never touches the file.
//
// Time: O(1) | Space: O(1): one open, one lock, one stat and one unlink.
func takeOverRefLock(gitDir, lockPath string, found os.FileInfo) bool {
	takeover, err := openLockFile(filepath.Join(gitDir, refTakeoverLockFile))
	if err != nil {
		return false
	}
	if taken, err := tryLockFile(takeover.file, true); err != nil || !taken {
		_ = takeover.file.Close()
		return false
	}
	defer func() { _ = takeover.Release() }()

	now, err := os.Stat(lockPath)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return true // another taker removed it since the caller looked
	case err != nil, !os.SameFile(found, now), time.Since(now.ModTime()) < staleRefLockAge:
		return false
	}
	return platform.RemoveShared(lockPath) == nil
}

// ReadRef returns the hash a direct reference points to, or ZeroHash
// when it does not exist. Loose refs take precedence over packed-refs.
//
// Guarantees: an empty loose ref counts as absent, and packed-refs decides
// (the writes, the integration of a sync and the fast-forward of a fetch
// refuse an empty main before they get here: ReadIntactRef, and
// ensureMainRefIntact of package gitrepo).
// Errors: those of ReadIntactRef; the errors of readPackedRef.
// Concurrency: takes no lock. A ref is replaced by a rename, so a read sees
// the old or the new file whole; on Windows a read that meets the rename is
// retried.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs, read only
// when the loose ref is missing or empty.
func ReadRef(gitDir string, name plumbing.ReferenceName) (plumbing.Hash, error) {
	hash, torn, err := ReadIntactRef(gitDir, name)
	if torn {
		return readPackedRef(gitDir, name)
	}
	return hash, err
}

// ReadIntactRef is ReadRef for a caller that must not read past a torn ref:
// a loose ref that holds only blanks, which is what a ref write without
// git's lockfile protocol (truncate, then write, no fsync) leaves behind
// after a power loss. torn reports it, with the zero hash and no error, and
// packed-refs is not read: the value there is the one the torn write was
// replacing.
//
// Guarantees: torn is false whenever hash or err is set.
// Errors: one without a sentinel for a loose ref that is not a hash,
// symbolic or invalid; an error reading it, wrapped; the errors of
// readPackedRef, read when there is no loose ref.
// Concurrency: as ReadRef.
// Why one function for the check and the read: a write looked at main
// twice, once for each, and reads it once here.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs, read only
// when the loose ref is missing.
func ReadIntactRef(gitDir string, name plumbing.ReferenceName) (hash plumbing.Hash, torn bool, err error) {
	data, err := platform.ReadFileShared(filepath.Join(gitDir, filepath.FromSlash(name.String())))
	switch {
	case err == nil:
		value := strings.TrimSpace(string(data))
		switch {
		case value == "":
			return plumbing.ZeroHash, true, nil
		case strings.HasPrefix(value, "ref:"):
			return plumbing.ZeroHash, false, fmt.Errorf("ref %s is symbolic", name)
		case !plumbing.IsHash(value):
			return plumbing.ZeroHash, false, fmt.Errorf("ref %s holds an invalid value", name)
		}
		return plumbing.NewHash(value), false, nil
	case errors.Is(err, os.ErrNotExist):
		hash, err = readPackedRef(gitDir, name)
		return hash, false, err
	}
	return plumbing.ZeroHash, false, fmt.Errorf("read ref %s: %w", name, err)
}

// readPackedRef returns the hash packed-refs lists for name, or ZeroHash
// when the file is missing or does not list it.
//
// Guarantees: comments and peeled lines ("^...") are skipped; a line whose
// hash is not one is ignored.
// Errors: an error opening or reading the file, wrapped, bufio.ErrTooLong
// for a line above 1 MiB included.
// Concurrency: takes no lock; git replaces packed-refs by a rename, so the
// file read is one version of it.
//
// Time: O(r) | Space: O(1), where r is the size of packed-refs; the line
// buffer starts at 64 KiB and may grow to 1 MiB.
func readPackedRef(gitDir string, name plumbing.ReferenceName) (plumbing.Hash, error) {
	var f *os.File
	err := platform.RetrySharing(func() error {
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
	if err := scanner.Err(); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("read packed-refs: %w", err)
	}
	return plumbing.ZeroHash, nil
}

// appendReflog records a ref move, made at now, in logs/<ref>. It is best
// effort: a reflog failure must never fail a write that is otherwise
// committed.
//
// Guarantees: one line in git's format, "<previous> <next> ledgerdb
// <ledgerdb@local> <unix seconds> +0000\t<message>\n", with the message
// trimmed, its line breaks turned into spaces, and "ledgerdb: update" when it
// is empty. The directory of the log is created when the log cannot be
// opened without it: every move of a ref but its first finds it there.
// Concurrency: runs with the ref lock held, so the moves of one ref are
// logged in the order they happen.
//
// Time: O(m) | Space: O(m), where m is the length of the message.
func appendReflog(gitDir string, update RefUpdate, previous plumbing.Hash, now time.Time) {
	logPath := filepath.Join(gitDir, "logs", filepath.FromSlash(update.Name.String()))
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if errors.Is(err, os.ErrNotExist) && os.MkdirAll(filepath.Dir(logPath), 0o755) == nil {
		f, err = os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	}
	if err != nil {
		return
	}
	message := strings.ReplaceAll(strings.TrimSpace(update.Message), "\n", " ")
	if message == "" {
		message = "ledgerdb: update"
	}
	line := fmt.Sprintf("%s %s ledgerdb <ledgerdb@local> %d +0000\t%s\n",
		previous, update.Next, now.Unix(), message)
	_, _ = f.WriteString(line)
	_ = f.Close()
}
