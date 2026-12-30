package backupfile

import (
	"archive/tar"
	"bufio"
	"bytes"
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
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// archiveWriteBuffer batches the small writes compress/flate emits (a few
// hundred bytes each for compressible data) into large file writes: one
// buffer of 1 MiB per archive being written, for a system call per MiB
// instead of one per few hundred bytes.
const archiveWriteBuffer = 1 << 20

// RepoFiles returns an archive source for every file under roots of the
// repository at f.RepoPath, holding the bytes the file had when the call read
// it. The roots are taken one after the other: a root that is a file is
// itself the source, a directory is walked in lexical order
// (filepath.WalkDir, so a directory comes before the files that sort after
// its name), and a root that does not exist is skipped; the files of a root
// are listed, then read, once and in the order listed, and only then is the
// next root listed. name maps the slash-separated path of a file relative to
// f.RepoPath to its entry name, or refuses it.
//
// Guarantees: the sources are one copy of the roots, taken in the order of
// roots: every file of a root is read before the next root is listed, so
// what the copy of an earlier root names in a later one (db.yaml, the
// migrations it lists as applied) was there when the later one was listed.
// Nothing of the repository is read again when the archive is written,
// however long the caller takes until then. The copy holds room bytes at
// most: a file that does not fit in what the files before it left stays a
// source on disk (it keeps its Path), read when the archive is written. A
// link to a regular file is read by content under the name of the link;
// anything else that is not a regular file fails the call instead of being
// left out, and so does a file that does not lie below f.RepoPath (a root
// that climbs out of it with ".."): its path relative to the repository
// would name an entry outside the repository's part of the archive.
// Errors: ctx.Err(), as it is, once ctx has ended, noticed before a file is
// read. No sentinel of its own otherwise: the cause is wrapped (the
// operating system's error, or name's for a file it refuses), behind the
// root and the file it is about; a file whose size changed while it was
// read is refused as the archive writer refuses it (hold). Other errors name
// the failed step. A root whose listing fails has none of its files read;
// the roots before it were.
// Concurrency: safe; nothing is written.
// Why in memory: the files are the configuration of a repository (db.yaml,
// schemas, index lists, migrations), kilobytes in all; a copy on disk would
// cost a file created and written for each, and reading them only when the
// archive is written would archive a db.yaml newer than the listing (see
// dr.BackupService). Why bounded all the same: the roots are directories of
// the user, where a file of any size may lie.
// Why root by root, and not every listing first: a migration applied
// between the listing of migrations/ and the read of db.yaml would be named
// in the copy of db.yaml and missing from the listing, and the archive
// would hold a db.yaml that names a migration it lacks.
//
// Time: O(f·log f + c) | Space: O(f + min(c, room)), where f is the number
// of files and directories under the roots (each directory is read and
// sorted whole) and c the total size of the files.
func (f Files) RepoFiles(ctx context.Context, roots []string, name func(rel string) (string, error), room int64) ([]dr.ArchiveSource, error) {
	var sources []dr.ArchiveSource
	for _, root := range roots {
		rootPath := filepath.Join(f.RepoPath, root)
		if _, err := os.Lstat(rootPath); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("stat %s: %w", rootPath, err)
		}
		listed := len(sources)
		err := filepath.WalkDir(rootPath, func(filePath string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				return nil
			}
			source, err := repoFileSource(f.RepoPath, filePath, name)
			if err != nil {
				return err
			}
			sources = append(sources, source)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("collect %s: %w", root, err)
		}
		for i := listed; i < len(sources); i++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := hold(&sources[i], &room); err != nil {
				return nil, err
			}
		}
	}
	return sources, nil
}

// repoFileSource is the archive source of the file at filePath, met by the
// walk of RepoFiles: the file's own bytes (os.Stat follows a link), under the
// entry name that name gives its path relative to repoPath. The checks run in
// this order, and the first that fails ends the walk: the file can be
// examined, it is a regular file, its path can be made relative to repoPath
// (filepath.Rel), that path stays below repoPath, name accepts it.
//
// Errors: see RepoFiles, which puts the root in front.
// Concurrency: as RepoFiles; it only reads.
// Why the relative path is checked, where name checks the entry: a path
// that climbs out of the repository ("../other/file") joins the prefix of
// the repository's entries into a clean name outside it ("other/file"),
// which no rule about entry names refuses. It is refused here, by where
// the file is. The check reads the path alone: a link inside the
// repository still names the file it leads to, wherever that is.
//
// Time: O(n) | Space: O(n), where n is the length of filePath, plus one stat
// system call and what name costs.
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
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return dr.ArchiveSource{}, fmt.Errorf("cannot archive %s: not below the repository", filePath)
	}
	entry, err := name(filepath.ToSlash(rel))
	if err != nil {
		return dr.ArchiveSource{}, fmt.Errorf("cannot archive %s: %w", filePath, err)
	}
	return dr.ArchiveSource{Name: entry, Path: filePath}, nil
}

// openSource opens the file of source for reading and returns it with its
// size, once it is known to be a regular file. The caller closes it.
//
// Errors: the operating system's error, wrapped, when the file cannot be
// opened or examined, and an error that wraps nothing for a file that is
// not regular; each names the failed step and the path. The file is closed
// then.
// Why the open file is examined: a source may have changed since it was
// listed, and what is archived must describe the file actually opened.
//
// Time: O(1) | Space: O(1): two system calls.
func openSource(source dr.ArchiveSource) (*os.File, int64, error) {
	f, err := os.Open(source.Path)
	if err != nil {
		return nil, 0, fmt.Errorf("open %s: %w", source.Path, err)
	}
	info, err := f.Stat()
	switch {
	case err != nil:
		err = fmt.Errorf("stat %s: %w", source.Path, err)
	case !info.Mode().IsRegular():
		err = fmt.Errorf("cannot archive %s: not a regular file", source.Path)
	default:
		return f, info.Size(), nil
	}
	_ = f.Close()
	return nil, 0, err
}

// hold replaces the file of source by its bytes, read once, when they fit in
// room, and takes them from room: the copy of a repository file that
// RepoFiles hands out. A larger file is left as it is, a source on disk.
//
// Guarantees: the bytes are those of one pass over the file, and are the
// whole file as it was opened (readWhole). The files a repository changes
// are replaced by a rename (db.yaml, schema.json, indexes.json), so a pass
// never sees half of one; a file written in place meanwhile (a migration
// under an editor) is refused, not copied in part.
// Errors: those of openSource and of readWhole.
// Concurrency: it only reads; the file is opened and closed here.
//
// Time: O(b) | Space: O(b), where b is the size of the file: one buffer of
// that size and two reads, or neither for a file that does not fit.
func hold(source *dr.ArchiveSource, room *int64) error {
	f, size, err := openSource(*source)
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()
	if size > *room {
		return nil
	}
	data, err := readWhole(source.Name, f, size)
	if err != nil {
		return err
	}
	*source, *room = dr.ArchiveSource{Name: source.Name, Data: data}, *room-size
	return nil
}

// readWhole reads the source name from r, which held size bytes when it was
// opened, and returns them once r is known to end there: the rule copyEntry
// applies to a source it streams from disk, for one that is held in memory.
//
// Errors: the cause, wrapped, when r cannot be read, worded as copyEntry
// words a failed copy; shrank for an r that ends before size bytes, grew for
// one that goes on after them.
// Why the read past the end: it is the only way to see that the file grew,
// and what a source archived from disk already pays.
//
// Time: O(size) | Space: O(size): one buffer and two reads.
func readWhole(name string, r io.Reader, size int64) ([]byte, error) {
	data := make([]byte, size)
	switch n, err := io.ReadFull(r, data); {
	case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF):
		return nil, shrank(name, int64(n), size)
	case err != nil:
		return nil, fmt.Errorf("archive %s: %w", name, err)
	}
	var probe [1]byte
	if n, _ := r.Read(probe[:]); n > 0 {
		return nil, grew(name)
	}
	return data, nil
}

// shrank is the error of the source name that gave only got of the size
// bytes it had when it was opened: it was cut while it was read.
func shrank(name string, got, size int64) error {
	return fmt.Errorf("archive %s: source shrank while being archived (%d of %d bytes)", name, got, size)
}

// grew is the error of the source name that held more bytes than it had
// when it was opened: it was written while it was read.
func grew(name string) error {
	return fmt.Errorf("archive %s: source grew while being archived", name)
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
// Errors: those of writeArchive, as they are. Other errors name the failed
// step and wrap the operating system's error. A failure to flush the
// directory after the rename is ignored: the archive is complete at its path
// by then, and a directory that cannot be flushed leaves only the durability
// of the rename to the file system (platform.SyncDir, the flush the module
// shares, does nothing on Windows).
// Concurrency: safe for distinct output paths.
// Why fsync before the rename: without it a crash after the rename could
// expose a complete looking archive whose data never reached the disk.
//
// Time: O(B) | Space: O(s + t), where B is the number of bytes archived, s
// the number of sources and t the size of the trailer's entry (see
// writeArchive; the copies stream through fixed buffers).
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
	_ = platform.SyncDir(dir)
	return nil
}

// writeArchive streams sources into a gzip-compressed tar on w and appends
// the entry trailer returns last, so that it can describe exactly the bytes
// archived and no file is read twice. The tar writer, the gzip writer and the
// buffer are closed or flushed in that order and their errors returned: they
// write the final blocks and the gzip footer, and ignoring a failure there
// would report a truncated archive as a successful backup.
//
// Errors: those of addEntry; trailer's error as it is. Other errors name the
// failed step and wrap its cause: the trailer's entry, and the end of the tar
// stream, of the gzip stream and of the buffer. A failure of w can surface in
// any of these, since the buffer reaches w only when it is full or flushed.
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
		file, err := addEntry(ctx, tw, source, modTime)
		if err != nil {
			return err
		}
		files = append(files, file)
	}

	name, data, err := trailer(files)
	if err != nil {
		return err
	}
	if err := writeHeader(tw, name, int64(len(data)), modTime); err != nil {
		return err
	}
	if _, err := tw.Write(data); err != nil {
		return fmt.Errorf("write tar body %s: %w", name, err)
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

// addEntry archives source under its name: the bytes it holds, or, for a
// source on disk, the file, with the size the open file has.
//
// Errors: those of openSource for a source on disk, and those of copyEntry.
// Concurrency: the call owns tw; a file is opened and closed here.
// Why the size comes from the open file: the header must promise the size of
// the file actually opened; copyEntry then catches a change during the copy.
//
// Time: O(b) | Space: O(1), where b is the size of the source.
func addEntry(ctx context.Context, tw *tar.Writer, source dr.ArchiveSource, modTime time.Time) (dr.BackupFile, error) {
	if source.Path == "" {
		return copyEntry(ctx, tw, source.Name, bytes.NewReader(source.Data), int64(len(source.Data)), modTime)
	}
	f, size, err := openSource(source)
	if err != nil {
		return dr.BackupFile{}, err
	}
	defer func() {
		_ = f.Close()
	}()
	return copyEntry(ctx, tw, source.Name, f, size, modTime)
}

// copyEntry streams exactly size bytes from r into the archive as name and
// hashes them on the way. The header has already promised size bytes, so a
// source that ends early or keeps growing was modified while being archived
// and the backup fails rather than recording a torn copy.
//
// Guarantees: on success, the name, size and sha256 of the bytes archived; on
// error, a zero BackupFile.
// Errors: writeHeader's; the cause of a failed copy, wrapped, ctx.Err() among
// the causes; an error that wraps nothing for a source that shrank or grew
// while being archived. Each names the entry.
// Concurrency: the call owns tw and r.
//
// Time: O(size) | Space: O(1).
func copyEntry(ctx context.Context, tw *tar.Writer, name string, r io.Reader, size int64, modTime time.Time) (dr.BackupFile, error) {
	if err := writeHeader(tw, name, size, modTime); err != nil {
		return dr.BackupFile{}, err
	}
	hasher := sha256.New()
	written, err := io.Copy(io.MultiWriter(tw, hasher), &contextReader{ctx: ctx, r: io.LimitReader(r, size)})
	if err != nil {
		return dr.BackupFile{}, fmt.Errorf("archive %s: %w", name, err)
	}
	if written != size {
		return dr.BackupFile{}, shrank(name, written, size)
	}
	var probe [1]byte
	if n, _ := r.Read(probe[:]); n > 0 {
		return dr.BackupFile{}, grew(name)
	}
	return dr.BackupFile{Name: name, Size: size, SHA256: hex.EncodeToString(hasher.Sum(nil))}, nil
}

// writeHeader starts the entry name of size bytes: the header every entry of
// an archive has, a regular file with mode 0644 and modTime, the sources and
// the trailer alike. The header is the backup format.
//
// Errors: the tar writer's error, wrapped, behind the step and the name.
// Concurrency: the call owns tw.
//
// Time: O(n) | Space: O(n), where n is the length of name.
func writeHeader(tw *tar.Writer, name string, size int64, modTime time.Time) error {
	header := &tar.Header{
		Typeflag: tar.TypeReg,
		Name:     name,
		Mode:     0o644,
		Size:     size,
		ModTime:  modTime,
	}
	if err := tw.WriteHeader(header); err != nil {
		return fmt.Errorf("write tar header %s: %w", name, err)
	}
	return nil
}
