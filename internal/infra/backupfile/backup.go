package backupfile

import (
	"archive/tar"
	"bufio"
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
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
)

// archiveWriteBuffer batches the small writes compress/flate emits (a few
// hundred bytes each for compressible data) into large file writes: one
// buffer of 1 MiB per archive being written, for a system call per MiB
// instead of one per few hundred bytes.
const archiveWriteBuffer = 1 << 20

// RepoFiles returns an archive source for every file under roots of the
// repository at repoPath, root by root: a root that is a file is itself the
// source, a directory is walked in lexical order (filepath.WalkDir, so a
// directory comes before the files that sort after its name), and a root that
// does not exist is skipped. name maps the slash-separated path of a file
// relative to repoPath to its entry name, or refuses it.
//
// Guarantees: a link to a regular file is archived by content under the name
// of the link; anything else that is not a regular file fails the call
// instead of being left out.
// Errors: "stat <root path>: <cause>" when a root cannot be examined; for a
// failure inside a root, "collect <root>: " followed by the walk's own error
// (a directory that cannot be read), "stat <file>: <cause>", "cannot archive
// <file>: not a regular file", "relative path of <file>: <cause>", or
// "cannot archive <file>: " and name's error.
// Concurrency: safe; nothing is written. ctx is not consulted: the walk
// covers a few small directories, and a canceled backup stops in the copy
// that follows, as it always has.
//
// Time: O(f·log f) | Space: O(f), where f is the number of files and
// directories under the roots (each directory is read and sorted whole).
func (Files) RepoFiles(_ context.Context, repoPath string, roots []string, name func(rel string) (string, error)) ([]dr.ArchiveSource, error) {
	var sources []dr.ArchiveSource
	for _, root := range roots {
		rootPath := filepath.Join(repoPath, root)
		if _, err := os.Lstat(rootPath); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("stat %s: %w", rootPath, err)
		}
		err := filepath.WalkDir(rootPath, func(filePath string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				return nil
			}
			source, err := repoFileSource(repoPath, filePath, name)
			if err != nil {
				return err
			}
			sources = append(sources, source)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("collect %s: %w", root, err)
		}
	}
	return sources, nil
}

// repoFileSource is the archive source of the file at filePath, met by the
// walk of RepoFiles: the file's own bytes (os.Stat follows a link), under the
// entry name that name gives its path relative to repoPath. The checks run in
// this order, and the first that fails ends the walk: the file can be
// examined, it is a regular file, it lies below repoPath, name accepts it.
//
// Errors: see RepoFiles, without the "collect <root>: " prefix.
// Concurrency: as RepoFiles; it only reads.
//
// Time: O(n) | Space: O(n), where n is the length of filePath.
func repoFileSource(repoPath, filePath string, name func(rel string) (string, error)) (dr.ArchiveSource, error) {
	info, err := os.Stat(filePath)
	if err != nil {
		return dr.ArchiveSource{}, fmt.Errorf("stat %s: %w", filePath, err)
	}
	if !info.Mode().IsRegular() {
		return dr.ArchiveSource{}, fmt.Errorf("cannot archive %s: not a regular file", filePath)
	}
	rel, err := filepath.Rel(repoPath, filePath)
	if err != nil {
		return dr.ArchiveSource{}, fmt.Errorf("relative path of %s: %w", filePath, err)
	}
	entry, err := name(filepath.ToSlash(rel))
	if err != nil {
		return dr.ArchiveSource{}, fmt.Errorf("cannot archive %s: %w", filePath, err)
	}
	return dr.ArchiveSource{Name: entry, Path: filePath}, nil
}

// WriteArchive writes the archive of sources and trailer (see
// dr.BackupFiles) to a unique temporary file in the directory of outputPath,
// named <base of outputPath>.<random digits>.tmp and private to the user
// (0600, which the archive keeps), fsyncs it, closes it and only then renames
// it over outputPath; the directory, created with 0755 when missing, is then
// flushed too.
//
// Guarantees: outputPath holds the complete archive or what it held before:
// the old file is replaced by the rename, never opened for writing, so even a
// hard link to it keeps the old bytes. Any failure removes the temporary file.
// Errors: "create output directory: <cause>", "create backup temp file:
// <cause>", the errors of writeArchive, "sync backup archive: <cause>",
// "close backup archive: <cause>", "move backup archive into place:
// <cause>", each with its cause wrapped. A failure to flush the directory
// after the rename is ignored (see syncDir).
// Concurrency: safe for distinct output paths.
// Why fsync before the rename: without it a crash after the rename could
// expose a complete looking archive whose data never reached the disk.
//
// Time: O(B) | Space: O(1), where B is the number of bytes archived (copies
// stream through fixed buffers).
func (f Files) WriteArchive(ctx context.Context, outputPath string, sources []dr.ArchiveSource, modTime time.Time, trailer func([]dr.BackupFile) (string, []byte, error)) (err error) {
	dir := filepath.Dir(outputPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create output directory: %w", err)
	}
	createTemp := f.createTemp
	if createTemp == nil {
		createTemp = func(dir, pattern string) (archiveFile, error) { return os.CreateTemp(dir, pattern) }
	}
	tmp, err := createTemp(dir, filepath.Base(outputPath)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create backup temp file: %w", err)
	}
	tmpPath := tmp.Name()
	closed := false
	defer func() {
		if err == nil {
			return
		}
		if !closed {
			_ = tmp.Close()
		}
		_ = os.Remove(tmpPath)
	}()

	if err = writeArchive(ctx, tmp, sources, modTime, trailer); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return fmt.Errorf("sync backup archive: %w", err)
	}
	closed = true
	if err = tmp.Close(); err != nil {
		return fmt.Errorf("close backup archive: %w", err)
	}
	if err = os.Rename(tmpPath, outputPath); err != nil {
		return fmt.Errorf("move backup archive into place: %w", err)
	}
	syncDir(dir)
	return nil
}

// writeArchive streams sources into a gzip-compressed tar on w and appends
// the entry trailer returns last, so that it can describe exactly the bytes
// archived and no file is read twice. The tar writer, the gzip writer and the
// buffer are closed or flushed in that order and their errors returned: they
// write the final blocks and the gzip footer, and ignoring a failure there
// used to report a truncated archive as a successful backup.
//
// Errors: those of addFileEntry; trailer's error as it is; "write tar header
// <name>: <cause>" and "write tar body <name>: <cause>" for the trailer's
// entry; "finish tar stream: <cause>", "finish gzip stream: <cause>", "write
// backup archive: <cause>". A failure of w can surface in any of these, since
// the buffer reaches w only when it is full or flushed.
// Concurrency: the call owns w and its writers; trailer runs on the calling
// goroutine, once, after the last source.
//
// Time: O(B) | Space: O(s + t), where B is the number of bytes archived, s
// the number of sources and t the size of the trailer's entry; the buffer is
// a fixed archiveWriteBuffer bytes.
func writeArchive(ctx context.Context, w io.Writer, sources []dr.ArchiveSource, modTime time.Time, trailer func([]dr.BackupFile) (string, []byte, error)) error {
	buffered := bufio.NewWriterSize(w, archiveWriteBuffer)
	gz := gzip.NewWriter(buffered)
	tw := tar.NewWriter(gz)

	files := make([]dr.BackupFile, 0, len(sources))
	for _, source := range sources {
		file, err := addFileEntry(ctx, tw, source, modTime)
		if err != nil {
			return err
		}
		files = append(files, file)
	}

	name, data, err := trailer(files)
	if err != nil {
		return err
	}
	if err := addBytesEntry(tw, name, data, modTime); err != nil {
		return err
	}
	if err := tw.Close(); err != nil {
		return fmt.Errorf("finish tar stream: %w", err)
	}
	if err := gz.Close(); err != nil {
		return fmt.Errorf("finish gzip stream: %w", err)
	}
	if err := buffered.Flush(); err != nil {
		return fmt.Errorf("write backup archive: %w", err)
	}
	return nil
}

// addFileEntry archives the file of source under its name, with the size
// the open file has.
//
// Errors: "open <path>: <cause>", "stat <path>: <cause>", "cannot archive
// <path>: not a regular file", and those of copyEntry.
// Concurrency: the call owns tw; the file is opened and closed here.
// Why the open file is examined: a source may have changed since it was
// listed, and the header must promise the size of the file actually opened;
// copyEntry then catches a change during the copy.
//
// Time: O(b) | Space: O(1), where b is the size of the file.
func addFileEntry(ctx context.Context, tw *tar.Writer, source dr.ArchiveSource, modTime time.Time) (dr.BackupFile, error) {
	f, err := os.Open(source.Path)
	if err != nil {
		return dr.BackupFile{}, fmt.Errorf("open %s: %w", source.Path, err)
	}
	defer func() {
		_ = f.Close()
	}()
	info, err := f.Stat()
	if err != nil {
		return dr.BackupFile{}, fmt.Errorf("stat %s: %w", source.Path, err)
	}
	if !info.Mode().IsRegular() {
		return dr.BackupFile{}, fmt.Errorf("cannot archive %s: not a regular file", source.Path)
	}
	return copyEntry(ctx, tw, source.Name, f, info.Size(), modTime)
}

// copyEntry streams exactly size bytes from r into the archive as name and
// hashes them on the way. The header has already promised size bytes, so a
// source that ends early or keeps growing was modified while being archived
// and the backup fails rather than recording a torn copy.
//
// Guarantees: on success, the name, size and sha256 of the bytes archived; on
// error, a zero BackupFile.
// Errors: "write tar header <name>: <cause>"; "archive <name>: <cause>" for
// a failed copy, ctx.Err() among the causes; "archive <name>: source shrank
// while being archived (<n> of <size> bytes)"; "archive <name>: source grew
// while being archived".
// Concurrency: the call owns tw and r.
//
// Time: O(size) | Space: O(1).
func copyEntry(ctx context.Context, tw *tar.Writer, name string, r io.Reader, size int64, modTime time.Time) (dr.BackupFile, error) {
	header := &tar.Header{
		Typeflag: tar.TypeReg,
		Name:     name,
		Mode:     0o644,
		Size:     size,
		ModTime:  modTime,
	}
	if err := tw.WriteHeader(header); err != nil {
		return dr.BackupFile{}, fmt.Errorf("write tar header %s: %w", name, err)
	}
	hasher := sha256.New()
	written, err := io.Copy(io.MultiWriter(tw, hasher), &contextReader{ctx: ctx, r: io.LimitReader(r, size)})
	if err != nil {
		return dr.BackupFile{}, fmt.Errorf("archive %s: %w", name, err)
	}
	if written != size {
		return dr.BackupFile{}, fmt.Errorf("archive %s: source shrank while being archived (%d of %d bytes)", name, written, size)
	}
	var probe [1]byte
	if n, _ := r.Read(probe[:]); n > 0 {
		return dr.BackupFile{}, fmt.Errorf("archive %s: source grew while being archived", name)
	}
	return dr.BackupFile{Name: name, Size: size, SHA256: hex.EncodeToString(hasher.Sum(nil))}, nil
}

// addBytesEntry archives data as the regular file name, with the header
// every entry has (mode 0644, modTime).
//
// Errors: "write tar header <name>: <cause>", "write tar body <name>:
// <cause>".
// Concurrency: the call owns tw.
//
// Time: O(len(data)) | Space: O(1).
func addBytesEntry(tw *tar.Writer, name string, data []byte, modTime time.Time) error {
	header := &tar.Header{
		Typeflag: tar.TypeReg,
		Name:     name,
		Mode:     0o644,
		Size:     int64(len(data)),
		ModTime:  modTime,
	}
	if err := tw.WriteHeader(header); err != nil {
		return fmt.Errorf("write tar header %s: %w", name, err)
	}
	if _, err := tw.Write(data); err != nil {
		return fmt.Errorf("write tar body %s: %w", name, err)
	}
	return nil
}

// syncDir flushes a directory entry (a rename) to stable storage. It is best
// effort, and does nothing on Windows, which cannot fsync directories (NTFS
// journals metadata itself).
//
// Errors: none reported: the archive is already complete at its path, and a
// directory that cannot be opened or flushed leaves only the rename's
// durability to the file system.
// Concurrency: safe from any goroutine.
//
// Time: O(1) | Space: O(1).
func syncDir(dir string) {
	if runtime.GOOS == "windows" {
		return
	}
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}
