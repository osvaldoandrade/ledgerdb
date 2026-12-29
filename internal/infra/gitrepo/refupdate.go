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

// refTakeoverLockFile is the file, in the git directory, whose advisory
// lock serializes the takeovers of stale ref locks (takeOverRefLock).
// It sits outside refs/, where git reads every file as a ref. Like
// ledgerdb.lock it is created on first use, stays empty and is never
// removed: it is the target of a lock, not a marker.
const refTakeoverLockFile = "ledgerdb-reflock.lock"

// errRefLocked reports that another process currently holds the ref lock.
// It wraps errRefChanged so CAS loops retry it and drivers see
// domain.ErrRefChanged.
var errRefLocked = fmt.Errorf("%w: ref is locked by another writer", errRefChanged)

// errRefLockLost reports that the lock of an update was taken over as stale
// while the update still ran: it held the lock for staleRefLockAge or more.
// Whoever took it over may have moved the ref, so the comparison the update
// made no longer holds; it wraps errRefChanged, and the caller starts again
// from the ref as it is now.
var errRefLockLost = fmt.Errorf("%w: ref lock was taken over as stale", errRefChanged)

// errDurabilityUnknown reports a ref that moved, so that the write is
// committed and every reader sees it, but whose final device flush failed:
// after a power loss the ref may read as it did before. It is not a failed
// write, and matches neither errRefChanged nor any error a caller retries:
// a retry would apply the write a second time.
var errDurabilityUnknown = errors.New("write committed, durability unknown: the ref moved but its flush to disk failed")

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
//  1. create "<ref>.lock" with O_EXCL (another writer holding it -> retryable
//     error; a lock abandoned by a crashed writer is taken over first);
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
// unchanged and the lock this call took is removed (best effort: see abort),
// with one exception: errDurabilityUnknown means the ref does hold
// update.Next, and only the device flush that makes the move durable failed.
// Errors: errRefLocked while another writer holds a fresh lock; the
// mismatch, "<ref> is at <current>, expected <expected>" after errRefChanged's
// text; errRefLockLost, which matches errRefChanged too; the errors of
// beginRefUpdate and refTxn.commit otherwise, none of which matches
// errRefChanged.
// Concurrency: safe against any number of updates of the same ref, from
// this process or another one that follows git's protocol: O_EXCL lets
// exactly one of them create the lock, and the others fail fast. A lock
// left by a crashed writer is removed by one updater at a time, which
// removes that lock and no other (takeOverRefLock), so two updaters never
// both believe they hold the ref. It takes no lock of the process.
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
// Invariants: the lock file exists, and lock is its open descriptor, until
// commit or abort releases it; done is set once nothing of the update is
// left to release: by commit (the lock became the ref), by abort (the lock
// was removed) or when the lock turned out to be lost (errRefLockLost).
// Concurrency: owned by the goroutine that began it; the ref lock keeps
// every other writer of the ref out until commit or abort.
// Why the field order: done sits in the padding after current, so the open
// lock and its age add nothing to the size class of the value, which every
// write allocates.
type refTxn struct {
	gitDir   string
	update   refUpdate
	refPath  string
	lockPath string
	current  plumbing.Hash
	done     bool
	ops      durabilityOps
	// batch, when set, is the object batch published while the lock is
	// held; its barrier count tells commit whether the lock content was
	// already ordered.
	batch      *objectBatch
	barriersAt int
	// lock is the lock file as this update created it, kept open until the
	// ref moves or the update is abandoned: it is the identity of the lock,
	// which closeLock compares with what sits at lockPath by then. It is nil
	// where a lock cannot be held open (keepsRefLockOpen): there the update
	// closed the file once it was written, and knows it by its content.
	// begun is when the update started, in Unix nanoseconds of the wall
	// clock, the clock other writers judge the age of the lock file by.
	lock  *os.File
	begun int64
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
// lock: ..." or "sync ref lock: ..." wrapping the error of the file system,
// and "close ref lock: ..." where the file is closed here (keepsRefLockOpen).
// Concurrency: see updateRefCAS; the lock is held when it returns a refTxn,
// and its file open where it can be (keepsRefLockOpen).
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

	// Read before the lock exists: the age closeLock derives from it is
	// then never less than the age other writers see in the file's time.
	begun := time.Now().UnixNano()
	lock, err := createRefLock(gitDir, lockPath)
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
	if !keepsRefLockOpen {
		if err := lock.Close(); err != nil {
			return fail(fmt.Errorf("close ref lock: %w", err))
		}
		lock = nil
	}
	txn := &refTxn{
		gitDir: gitDir, update: update, refPath: refPath, lockPath: lockPath,
		current: current, ops: ops, batch: batch, lock: lock, begun: begun,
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
// Errors: "ref update already committed" on a second call; errRefLockLost
// when the lock was taken over as stale meanwhile, and "close ref lock:
// ..." (where the lock is held open until here: keepsRefLockOpen),
// "flush ref lock: ..." when the barrier fails and "commit ref: ..."
// when the rename fails, all with the ref unmoved (and, but for a lost
// lock, the lock still held for abort to remove). In full durability a
// failure of the final device flush is errDurabilityUnknown wrapping the
// cause: the ref did move, the write is committed, and the caller must not
// retry it. In ordered durability the final writeout is best effort, as the
// mode promises no device flush.
// Concurrency: see refTxn.
//
// Time: O(1) | Space: O(1): a fixed number of system calls.
func (t *refTxn) commit() error {
	if t.done {
		return errors.New("ref update already committed")
	}
	now := time.Now()
	if err := t.closeLock(now); err != nil {
		return err
	}
	if !t.update.NoSync && (t.batch == nil || t.batch.barriers == t.barriersAt) {
		if err := t.ops.barrier(t.lockPath); err != nil {
			return fmt.Errorf("flush ref lock: %w", err)
		}
	}

	// The reflog is written while the lock is held, like git does.
	appendReflog(t.gitDir, t.update, t.current, now)

	// On Windows the rename fails while another process reads the ref; it is
	// retried, as git for Windows does.
	if err := renameShared(t.lockPath, t.refPath); err != nil {
		return fmt.Errorf("commit ref: %w", err)
	}
	t.done = true
	switch {
	case t.update.NoSync:
	case t.update.NoFullFlush:
		// The ref already moved: a failing writeout cannot be reported as a
		// failed write (a retry would apply it twice), and ordered
		// durability promises no more than the order of what was written.
		_ = t.ops.dir(filepath.Dir(t.refPath))
	default:
		if err := t.ops.fullDir(filepath.Dir(t.refPath)); err != nil {
			return fmt.Errorf("%w: flush %s: %w", errDurabilityUnknown, filepath.Dir(t.refPath), err)
		}
	}
	return nil
}

// abort releases the lock of an uncommitted update; after commit it does
// nothing, so callers defer it right after beginRefUpdate.
//
// Guarantees: the lock file is removed only while it is still the one this
// update created (closeLock); an error removing it is dropped: a lock left
// behind goes stale after staleRefLockAge, and the next writer removes it.
// Concurrency: see refTxn.
//
// Time: O(1) | Space: O(1): one close and one unlink, retried on Windows.
func (t *refTxn) abort() {
	if t.done {
		return
	}
	// A lock left behind blocks every writer until it goes stale.
	if !errors.Is(t.closeLock(time.Now()), errRefLockLost) {
		_ = removeShared(t.lockPath)
	}
	t.done = true
}

// closeLock closes the lock file, which must happen before it is renamed or
// removed (Windows refuses both on an open file), and makes sure the file
// at lockPath is still the one this update created.
//
// A writer that held its lock for staleRefLockAge looks crashed to the
// others, and one of them may have taken the lock over, moved the ref and
// left a lock of its own at the same path: renaming or removing that file
// would publish, or destroy, another writer's update. So once the update is
// half that age at now, the file at lockPath is checked to be this update's
// (ownsLock). Younger, no writer may have touched it, and the common write
// pays no system call for the check.
//
// Guarantees: lock is closed and nil afterwards, whatever is returned; a
// second call closes nothing. On errRefLockLost done is set: nothing at
// lockPath belongs to this update.
// Errors: errRefLockLost; "close ref lock: ..." wrapping the error of the
// file system, with the lock still at lockPath.
// Concurrency: see refTxn. The check and the rename that follows are two
// steps: a takeover in the instant between them is not seen, a window of
// microseconds once in staleRefLockAge.
//
// Time: O(1) | Space: O(1): one close; for an old lock, two stats more, or
// one read of the lock file where it is not held open.
func (t *refTxn) closeLock(now time.Time) error {
	lock := t.lock
	if lock == nil && keepsRefLockOpen {
		return nil // closed by an earlier call
	}
	t.lock = nil
	if now.UnixNano()-t.begun >= int64(staleRefLockAge/2) && !t.ownsLock(lock) {
		if lock != nil {
			_ = lock.Close()
		}
		t.done = true
		return errRefLockLost
	}
	if lock == nil {
		return nil // closed when it was written: see beginRefUpdate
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
func (t *refTxn) ownsLock(lock *os.File) bool {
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
// Errors: errRefLocked when a fresh lock exists, when the lock existed and
// was gone at the next look (its writer just finished), when another writer
// is taking the stale lock over, or created its own first; "create ref
// lock: ..." wrapping any other error of the file system.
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
		found, err := os.Stat(lockPath)
		if attempt > 0 || err != nil || time.Since(found.ModTime()) < staleRefLockAge || !takeOverRefLock(gitDir, lockPath, found) {
			return nil, errRefLocked
		}
	}
	return nil, errRefLocked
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
	takeover, err := os.OpenFile(filepath.Join(gitDir, refTakeoverLockFile), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return false
	}
	defer func() { _ = takeover.Close() }()
	if taken, err := tryLockFile(takeover, true); err != nil || !taken {
		return false
	}
	defer func() { _ = unlockFile(takeover) }()

	now, err := os.Stat(lockPath)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return true // another taker removed it since the caller looked
	case err != nil, !os.SameFile(found, now), time.Since(now.ModTime()) < staleRefLockAge:
		return false
	}
	// Left behind by a writer that crashed between create and rename.
	return removeShared(lockPath) == nil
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

// appendReflog records a ref move, made at now, in logs/<ref>. It is best
// effort: a reflog failure must never fail a write that is otherwise
// committed.
//
// Guarantees: one line in git's format, "<previous> <next> ledgerdb
// <ledgerdb@local> <unix seconds> +0000\t<message>\n", with the message
// trimmed, its line breaks turned into spaces, and "ledgerdb: update" when it
// is empty.
// Concurrency: runs with the ref lock held, so the moves of one ref are
// logged in the order they happen.
//
// Time: O(m) | Space: O(m), where m is the length of the message.
func appendReflog(gitDir string, update refUpdate, previous plumbing.Hash, now time.Time) {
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
		previous, update.Next, now.Unix(), message)
	_, _ = f.WriteString(line)
	_ = f.Close()
}
