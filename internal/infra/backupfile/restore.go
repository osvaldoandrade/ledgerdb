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

	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
)

// Target reports what is at path, where a restore is about to write, and
// returns undo, which deletes what the restore then creates there: path
// itself when nothing was there, the entries of the directory (and not the
// directory) when it was empty, and nothing at all for a directory that holds
// entries or for something that is not a directory, so that undo can never
// delete what was there before. A symbolic link is followed.
//
// Errors: "stat target: <cause>" when path cannot be examined for another
// reason than not existing (it lies below a file, say), "read target dir:
// <cause>" when the directory cannot be listed; the state is then
// TargetAbsent and undo does nothing. undo ignores errors.
// Concurrency: safe; nothing stops another process from writing at path
// after the probe. ctx is not consulted: two system calls.
//
// Time: O(e) | Space: O(e), where e is the number of entries of the directory
// at path (os.ReadDir reads them all), or under it when undo runs.
func (Files) Target(_ context.Context, path string) (dr.TargetState, func(), error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return dr.TargetAbsent, func() { _ = os.RemoveAll(path) }, nil
	}
	if err != nil {
		return dr.TargetAbsent, untouched, fmt.Errorf("stat target: %w", err)
	}
	if !info.IsDir() {
		return dr.TargetNotDir, untouched, nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return dr.TargetAbsent, untouched, fmt.Errorf("read target dir: %w", err)
	}
	if len(entries) != 0 {
		return dr.TargetNotEmpty, untouched, nil
	}
	return dr.TargetEmpty, func() {
		entries, err := os.ReadDir(path)
		if err != nil {
			return
		}
		for _, entry := range entries {
			_ = os.RemoveAll(filepath.Join(path, entry.Name()))
		}
	}, nil
}

// untouched is the undo of a target a restore must not touch: it deletes
// nothing, so an undo that runs by mistake still cannot destroy data.
func untouched() {}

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

// Install copies every staged file, in order, to its Rel under target: the
// file is created or truncated with mode 0644, its missing parent directories
// are created with 0755 (both before the umask). Copy rather than rename: the
// staging directory may be on another file system. The archive's copy wins
// over anything repository initialisation may have written (db.yaml).
//
// Requires: every Rel was accepted by filepath.Localize when it was staged;
// the check is repeated here.
// Errors: dr.ErrInvalidBackup, "entry <rel>: <cause>", for a Rel this system
// cannot represent; "restore <rel>: <cause>" when a directory or the file
// cannot be written. The files copied before a failure stay: the use case
// then undoes the whole target.
// Concurrency: safe for distinct targets. ctx is not consulted: the files
// are small (db.yaml, schemas, migrations), and the integrity verify that
// follows notices a canceled context.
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
