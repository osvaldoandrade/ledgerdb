package backupfile

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
)

// Target reports what is at path, where a restore is about to publish:
// nothing, an empty directory, a directory that holds entries, or something
// that is not a directory. A symbolic link is followed. It writes nothing,
// and has no undo to hand out: a restore works in a scratch directory of its
// own until it publishes (Publish), so nothing it cleans up can be what was
// at its target.
//
// Errors: "stat target: <cause>" when path cannot be examined for another
// reason than not existing (it lies below a file, say), "read target dir:
// <cause>" when the directory cannot be listed; the state is then
// TargetAbsent.
// Concurrency: safe; nothing stops another process from writing at path
// after the probe, which is why Publish looks again. ctx is not consulted:
// two system calls.
//
// Time: O(e) | Space: O(e), where e is the number of entries of the directory
// at path (os.ReadDir reads them all).
func (Files) Target(_ context.Context, path string) (dr.TargetState, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return dr.TargetAbsent, nil
	}
	if err != nil {
		return dr.TargetAbsent, fmt.Errorf("stat target: %w", err)
	}
	if !info.IsDir() {
		return dr.TargetNotDir, nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return dr.TargetAbsent, fmt.Errorf("read target dir: %w", err)
	}
	if len(entries) != 0 {
		return dr.TargetNotEmpty, nil
	}
	return dr.TargetEmpty, nil
}

// Publish moves the repository a restore built at build to target (see
// dr.RestoreFiles), in one of two ways, by where Scratch made the directory
// build is in. Beside the target, which did not exist: build is renamed to
// target, after the directories above target that are missing were created
// (0755). Inside the target, which was an empty directory: every entry of
// build is renamed into target.
//
// Requires: build is a directory directly inside a directory Scratch made
// in target (near = target) or beside it, spelled as Scratch returned it, on
// the file system of target; nothing keeps a file of it open (on Windows an
// open file blocks the rename of a directory above it).
// Guarantees: a target that did not exist appears whole, by one rename, or
// not at all. A target that is a directory receives every entry of build or
// none: entries moved before one that fails are moved back (one that cannot
// be moved back either stays, the only way a failed publish leaves anything),
// and it is filled from the last name to the first, so that HEAD, without
// which neither git nor LedgerDB takes a directory for a repository, comes
// after the objects and the refs. What came to be at target since the restore began is never
// replaced, merged with or deleted: an entry in the directory beside the
// scratch directory, a file or a directory with entries where nothing was.
// The state then says what is there (TargetNotEmpty, TargetNotDir), with a
// nil error, and build is as it was. Only an empty directory that appeared
// where nothing was is not kept, where the operating system lets a rename
// replace one: it holds nothing, and is what a restore accepts as a target.
// Errors: "move restored repository into place: <cause>", for a directory
// above the target that cannot be created, a rename that fails for another
// reason than a target that was taken, or a directory that cannot be listed.
// Concurrency: safe for distinct targets. The check and the renames into a
// directory are not one step: an entry created there in between, under a
// name of the repository, fails the rename (a directory) or is replaced (a
// file). ctx is not consulted: the move is a few renames.
// Why two ways: a directory that exists may be a mount point, or lie in a
// directory that cannot be written, where no sibling could take its place;
// and no rename replaces a directory on Windows.
//
// Time: O(d) | Space: O(d), where d is the number of entries of build: one
// rename for a target that did not exist.
func (f Files) Publish(ctx context.Context, build, target string) (dr.TargetState, error) {
	var state dr.TargetState
	var err error
	if scratch := filepath.Dir(build); filepath.Dir(scratch) == target {
		state, err = moveInto(build, filepath.Base(scratch), target)
	} else {
		state, err = f.renameTo(ctx, build, target)
	}
	if err != nil {
		return state, fmt.Errorf("move restored repository into place: %w", err)
	}
	return state, nil
}

// renameTo publishes build at target, where nothing was when the restore
// began: one rename, retried once after creating the directories above target
// when that is what was missing.
//
// Guarantees: see Publish. A rename that fails because target is now a file,
// or a directory with entries, is no error: the state says which.
// Errors: the operating system's, unwrapped: Publish says what was being
// done.
// Why renameNew and not rename: on Windows a rename replaces a file that
// exists at its destination, also when what moves is a directory, and what
// appeared at the target must stay.
// Why the rename first and the directories after: they are missing only for
// a target several levels below what exists, and the common restore then
// pays one system call.
//
// Time: O(1) | Space: O(1), plus one lstat and one mkdir for each directory
// that was missing.
func (f Files) renameTo(ctx context.Context, build, target string) (dr.TargetState, error) {
	err := renameNew(build, target)
	if errors.Is(err, fs.ErrNotExist) {
		if err = os.MkdirAll(filepath.Dir(target), 0o755); err == nil {
			err = renameNew(build, target)
		}
	}
	if err == nil {
		return dr.TargetAbsent, nil
	}
	if state, probeErr := f.Target(ctx, target); probeErr == nil && (state == dr.TargetNotEmpty || state == dr.TargetNotDir) {
		return state, nil
	}
	return dr.TargetAbsent, err
}

// moveInto publishes build in target, the directory that holds the scratch
// directory build is in (scratch, its base name) and was empty when the
// restore began: every entry of build is renamed into target, from the last
// name to the first.
//
// Guarantees: see Publish. A target that holds another entry than scratch is
// TargetNotEmpty, with nothing moved; a rename that fails moves back the
// entries moved before it.
// Errors: the operating system's, unwrapped: Publish says what was being
// done.
//
// Time: O(d) | Space: O(d), where d is the number of entries of build.
func moveInto(build, scratch, target string) (dr.TargetState, error) {
	held, err := os.ReadDir(target)
	if err != nil {
		return dr.TargetEmpty, err
	}
	if len(held) != 1 || held[0].Name() != scratch {
		return dr.TargetNotEmpty, nil
	}
	entries, err := os.ReadDir(build)
	if err != nil {
		return dr.TargetEmpty, err
	}
	for i := len(entries) - 1; i >= 0; i-- {
		name := entries[i].Name()
		if err := rename(filepath.Join(build, name), filepath.Join(target, name)); err != nil {
			for _, moved := range entries[i+1:] {
				_ = rename(filepath.Join(target, moved.Name()), filepath.Join(build, moved.Name()))
			}
			return dr.TargetEmpty, err
		}
	}
	return dr.TargetEmpty, nil
}

// heldRetryDelays are the waits before each new attempt of a rename Windows
// refused because another handle has a file open: a virus scanner or an
// indexer reading what the restore has just written, in a directory that is
// no longer the system's temporary one. They are the waits the git adapter
// gives its own renames (sharingRetryDelays): 631 ms in all. Read-only.
var heldRetryDelays = [...]time.Duration{
	0, time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond,
	40 * time.Millisecond, 80 * time.Millisecond, 160 * time.Millisecond, 320 * time.Millisecond,
}

// rename is os.Rename, tried again while Windows refuses it because another
// handle keeps a file of the tree open (retryHeld). It replaces a file that
// exists at newPath, as os.Rename does.
//
// Errors: the last error of os.Rename, as it is.
// Concurrency: the calling goroutine sleeps between attempts.
//
// Time: O(1) | Space: O(1): one system call; on Windows at most nine, and
// 631 ms of waits.
func rename(oldPath, newPath string) error {
	return retryHeld(func() error { return os.Rename(oldPath, newPath) })
}

// retryHeld runs move, and again after each of heldRetryDelays while Windows
// refuses it because another handle keeps a file of the tree open. Elsewhere
// a move is refused for no such reason, and runs once.
//
// Errors: the last error of move, as it is.
// Concurrency: the calling goroutine sleeps between attempts.
// Why here: a directory cannot be renamed on Windows while a file below it
// is open, and the publish of a restore is the first rename of a directory
// LedgerDB has just filled.
//
// Time: O(1) | Space: O(1): one call of move; on Windows at most nine, and
// 631 ms of waits.
func retryHeld(move func() error) error {
	err := move()
	for _, delay := range heldRetryDelays {
		if !heldOpen(runtime.GOOS, err) {
			break
		}
		time.Sleep(delay)
		err = move()
	}
	return err
}

// heldOpen reports whether err is how the operating system goos refuses to
// move a file or a directory that another handle keeps open: on Windows,
// ERROR_ACCESS_DENIED (5), ERROR_SHARING_VIOLATION (32) and
// ERROR_LOCK_VIOLATION (33); never elsewhere, where these numbers mean
// something else and an open file blocks no rename.
//
// Why access denied counts: Windows answers the rename of a directory with an
// open file below it that way; a rename that is really not permitted, or onto
// a directory that exists, fails the same way after the last attempt.
//
// Time: O(d) | Space: O(1), where d is the depth of err's chain.
func heldOpen(goos string, err error) bool {
	var errno syscall.Errno
	return goos == "windows" && errors.As(err, &errno) && (errno == 5 || errno == 32 || errno == 33)
}

// Extract reads the gzip-compressed tar at archivePath from start to end
// and does with every entry, in archive order, what plan decides (see
// dr.RestoreFiles): plan sees the entry's name and kind before any of its
// bytes is read. Reading to the end of the gzip stream checks its CRC and
// length footer, which also covers entries no recorded hash protects (the
// db.yaml of a v1 archive).
//
// Guarantees: the result lists every entry in archive order, with the size
// and sha256 of its bytes (only the size for a kept entry, whose bytes are in
// Data); a staged file holds exactly those bytes. On error, the files staged
// so far stay where plan put them: the use case owns that directory.
// Errors: "open backup: <cause>"; plan's error as it is; ctx.Err() when ctx
// ends during a copy; dr.ErrInvalidBackup, wrapped with the reason, for a
// file that is not a gzip stream ("not a gzip stream"), a tar stream that
// cannot be read ("read tar"), an entry that ends early ("read <name>"), a
// kept entry above its limit ("<name> is larger than <limit> bytes"), a
// staged file that already exists ("entry <name> collides with another
// entry": two names for one file on a case-insensitive file system) and a
// damaged footer ("corrupt gzip stream"); "create staging dir for <name>:
// <cause>", "stage <name>: <cause>" and "extract <name>: <cause>" when a
// staged file cannot be written.
// Concurrency: safe for distinct archives and staging files; plan is called
// on the calling goroutine, one entry at a time.
//
// Time: O(A) | Space: O(e + k), where A is the uncompressed size of the
// archive, e the number of entries and k the size of the kept entries; the
// copies stream through fixed buffers.
func (Files) Extract(ctx context.Context, archivePath string, plan func(name, kind string) (dr.EntryPlan, error)) ([]dr.ExtractedEntry, error) {
	f, err := os.Open(archivePath)
	if err != nil {
		return nil, fmt.Errorf("open backup: %w", err)
	}
	defer func() {
		_ = f.Close()
	}()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return nil, invalidf("not a gzip stream: %v", err)
	}
	defer func() {
		_ = gz.Close()
	}()

	var entries []dr.ExtractedEntry
	tr := tar.NewReader(gz)
	for {
		header, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, invalidf("read tar: %v", err)
		}
		kind := ""
		if header.Typeflag != tar.TypeReg {
			kind = fmt.Sprintf("%q", header.Typeflag)
		}
		p, err := plan(header.Name, kind)
		if err != nil {
			return nil, err
		}
		entry, err := extractEntry(ctx, header.Name, tr, p)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	if _, err := io.Copy(io.Discard, &contextReader{ctx: ctx, r: gz}); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, invalidf("corrupt gzip stream: %v", err)
	}
	return entries, nil
}

// extractEntry does with the bytes of the entry name, read from r, what p
// says: stage them in a new file, keep them in memory, or only hash them.
//
// Errors: those of stage, readKept and hashCopy.
// Concurrency: the call owns r, the tar reader of one Extract.
//
// Time: O(b) | Space: O(b) for a kept entry, O(1) otherwise, where b is the
// size of the entry.
func extractEntry(ctx context.Context, name string, r io.Reader, p dr.EntryPlan) (dr.ExtractedEntry, error) {
	switch {
	case p.Stage != "":
		file, err := stage(ctx, name, r, p.Stage)
		return dr.ExtractedEntry{BackupFile: file}, err
	case p.Keep > 0:
		data, err := readKept(ctx, name, r, p.Keep)
		return dr.ExtractedEntry{BackupFile: dr.BackupFile{Name: name, Size: int64(len(data))}, Data: data}, err
	}
	file, err := hashCopy(ctx, name, io.Discard, r)
	return dr.ExtractedEntry{BackupFile: file}, err
}

// stage writes the bytes of the entry name, read from r, to the new file dst
// (mode 0600; missing parent directories 0700) and hashes them on the way.
// O_EXCL makes two names that map to the same file (case-insensitive file
// systems) fail loudly instead of one silently replacing the other.
//
// Errors: "create staging dir for <name>: <cause>"; dr.ErrInvalidBackup,
// "entry <name> collides with another entry", when dst exists; "stage <name>:
// <cause>" when dst cannot be created or closed; those of hashCopy. A copy
// error wins over a close error; dst stays behind either way, in the
// staging directory the use case owns.
// Concurrency: safe for distinct dst; O_EXCL refuses a second writer of the
// same one.
//
// Time: O(b) | Space: O(1), where b is the size of the entry.
func stage(ctx context.Context, name string, r io.Reader, dst string) (dr.BackupFile, error) {
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return dr.BackupFile{}, fmt.Errorf("create staging dir for %s: %w", name, err)
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			return dr.BackupFile{}, invalidf("entry %q collides with another entry", name)
		}
		return dr.BackupFile{}, fmt.Errorf("stage %s: %w", name, err)
	}
	file, copyErr := hashCopy(ctx, name, out, r)
	closeErr := out.Close()
	if copyErr != nil {
		return dr.BackupFile{}, copyErr
	}
	if closeErr != nil {
		return dr.BackupFile{}, fmt.Errorf("stage %s: %w", name, closeErr)
	}
	return file, nil
}

// readKept reads the bytes of the entry name from r into memory, refusing
// more than limit of them.
//
// Errors: ctx.Err() when ctx ends; dr.ErrInvalidBackup, "read <name>:
// <cause>", when the entry cannot be read to its end, and "<name> is larger
// than <limit> bytes".
// Concurrency: the call owns r.
// Why limit+1 bytes: reading one byte past the limit is how an entry that is
// too large is told apart from one exactly at it, without trusting the size
// its header claims.
//
// Time: O(b) | Space: O(b), where b is min(size of the entry, limit+1).
func readKept(ctx context.Context, name string, r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(&contextReader{ctx: ctx, r: r}, limit+1))
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, invalidf("read %s: %v", name, err)
	}
	if int64(len(data)) > limit {
		return nil, invalidf("%s is larger than %d bytes", name, limit)
	}
	return data, nil
}

// hashCopy copies the bytes of the entry name from r to w and hashes them.
// Read failures mean the archive itself is damaged (dr.ErrInvalidBackup);
// write failures are local I/O errors.
//
// Errors: ctx.Err() when ctx ends; dr.ErrInvalidBackup, "read <name>:
// <cause>"; "extract <name>: <cause>" when w fails.
// Concurrency: the call owns w and r.
//
// Time: O(b) | Space: O(1), where b is the size of the entry.
func hashCopy(ctx context.Context, name string, w io.Writer, r io.Reader) (dr.BackupFile, error) {
	src := &readErrRecorder{r: &contextReader{ctx: ctx, r: r}}
	hasher := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, hasher), src)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return dr.BackupFile{}, ctxErr
		}
		if src.err != nil {
			return dr.BackupFile{}, invalidf("read %s: %v", name, err)
		}
		return dr.BackupFile{}, fmt.Errorf("extract %s: %w", name, err)
	}
	return dr.BackupFile{Name: name, Size: n, SHA256: hex.EncodeToString(hasher.Sum(nil))}, nil
}

// readErrRecorder remembers a read failure so hashCopy can tell a damaged
// archive apart from a failing destination.
//
// Concurrency: one copy reads it at a time; err is read after the copy.
// Why a recorder: io.Copy returns one error for both sides, and only the
// reader knows whether it was the one that failed.
type readErrRecorder struct {
	r   io.Reader
	err error // the last read error other than io.EOF
}

// Read reads from the wrapped reader and records its error, io.EOF aside.
//
// Errors: the wrapped reader's, as it is.
//
// Time: O(len(p)) | Space: O(1).
func (r *readErrRecorder) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		r.err = err
	}
	return n, err
}

// Install copies every staged file, in order, to its Rel under target, the
// directory a restore builds its repository in: the file is created or
// truncated with mode 0644, its missing parent directories are created with
// 0755 (both before the umask). The archive's copy wins over anything
// repository initialisation may have written (db.yaml).
//
// Requires: every Rel was accepted by filepath.Localize when it was staged;
// the check is repeated here.
// Errors: dr.ErrInvalidBackup, "entry <rel>: <cause>", for a Rel this system
// cannot represent; "restore <rel>: <cause>" when a directory or the file
// cannot be written. The files copied before a failure stay: the use case
// then removes the whole directory.
// Concurrency: safe for distinct targets. ctx is not consulted: the files
// are small (db.yaml, schemas, migrations), and the integrity verify that
// follows notices a canceled context.
// Why a plain write and no temporary file renamed over each: no reader can
// see the directory before the restore publishes it, whole, so a rename for
// each file would buy nothing. Why a copy and no rename of the staged file:
// that one is private to the user (0600), and these are created like the
// files of `init` and `collection apply` (0644 less the umask), which only
// the create call can apply.
//
// Time: O(Σb) | Space: O(1), where b is the size of one file.
func (Files) Install(_ context.Context, target string, files []dr.StagedFile) error {
	for _, file := range files {
		local, err := filepath.Localize(file.Rel)
		if err != nil {
			return invalidf("entry %q: %v", file.Rel, err)
		}
		dst := filepath.Join(target, local)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return fmt.Errorf("restore %s: %w", file.Rel, err)
		}
		if err := copyFile(file.Path, dst); err != nil {
			return fmt.Errorf("restore %s: %w", file.Rel, err)
		}
	}
	return nil
}

// copyFile writes the content of the file src to dst, created or truncated
// with mode 0644.
//
// Errors: the operating system's, unwrapped: Install names the file. A
// copy error wins over the close error that follows it.
// Concurrency: safe for distinct dst.
//
// Time: O(b) | Space: O(1), where b is the size of src.
func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() {
		_ = in.Close()
	}()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
