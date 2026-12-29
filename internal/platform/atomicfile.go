package platform

import (
	"bytes"
	"errors"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

// This file holds the file primitives the driven adapters share: the writer
// of the small files LedgerDB keeps next to a repository (db.yaml, the
// collection files, the maintenance record) and the flush of a directory.
// They live here, not in the git adapter that uses them first, so that the
// backup adapter can use the same ones without importing it.
//
// A flush is the expensive part of these writes: on darwin each one is an
// F_FULLFSYNC, which waits for the device to empty its cache (milliseconds),
// and elsewhere an fsync. A write therefore performs the flushes its caller
// names and no other, each file exactly those its writer always performed,
// and every one of them goes through the two primitives a FileWriter holds,
// where a test counts them.

// WriteStep names a step of FileWriter.WriteFileAtomic, in the order the
// steps run. A caller words a failure by the step that failed, as its file's
// writer always did ("sync collection policy: ...", "replace <name>: ...").
type WriteStep int

// The steps of FileWriter.WriteFileAtomic.
const (
	// WriteCreate creates the temporary file next to the target.
	WriteCreate WriteStep = iota
	// WriteData writes the bytes into it.
	WriteData
	// WriteSync flushes it to stable storage (FlushFile).
	WriteSync
	// WriteClose closes it.
	WriteClose
	// WriteRename renames it over the target.
	WriteRename
)

// Flush names the flushes of one FileWriter.WriteFileAtomic, as a set. The
// zero value is a write that flushes nothing: atomic for every reader, and
// durable when the kernel gets to it.
type Flush uint8

// The flushes of a write.
const (
	// FlushFile flushes the temporary file before it is renamed: the name
	// never points at content that is not on stable storage. Its failure
	// fails the write (WriteSync).
	FlushFile Flush = 1 << iota
	// FlushDir flushes the directory after the rename, which makes the
	// rename itself durable. Best effort: the rename already happened, and
	// a flush that fails cannot undo it, so its error is dropped.
	FlushDir
)

// tempAttempts bounds how many names a writer tries for its temporary file
// before it gives up on a directory where every one of them exists.
const tempAttempts = 100

// linkDepth bounds the symbolic links OverwriteFileAtomic follows from one
// path, as the kernel bounds them: a longer chain is a loop.
const linkDepth = 40

// FileWriter writes small files whole: a temporary file next to the target,
// renamed over it. It holds the two flush primitives its writes use.
//
// Invariants: the zero value is production's and flushes with the
// primitives of the platform ((*os.File).Sync and SyncDir). A write calls a
// primitive only for a flush its caller named (Flush), and flushes in no
// other way, so a test that sets both sees every flush of a write.
// Concurrency: plain function values, copied with the writer; a writer is
// safe for concurrent use when its primitives are.
type FileWriter struct {
	// SyncFile flushes an open file to stable storage, device cache
	// included; nil is (*os.File).Sync.
	SyncFile func(*os.File) error
	// SyncDir makes the entries of a directory durable; nil is SyncDir.
	SyncDir func(dir string) error
}

// WriteFileAtomic replaces the file at path with data without ever exposing
// a torn file: it writes data to a temporary file in the same directory and
// renames it over path, with the flushes flush names and no other. It is
// the writer of the files that always were a new file renamed into place:
// the file it leaves is a new one, with the mode asked for.
//
// Requires: temp is the base name of the temporary file, in which "*"
// stands for a random number, as os.CreateTemp reads a pattern. Each file
// keeps the pattern its writer always had, since the name shows in the
// errors of the file system. flush is what the writer of that file always
// flushed: a flush added here costs every write of the file a device flush.
// Guarantees: path holds data, whole, or keeps the content it had; a reader
// that opens path at any moment, in any process, reads one or the other. The
// file gets the permission bits perm, less the umask of the process; the
// file it replaces lends neither its mode nor its owner, and a symbolic
// link at path is replaced, not followed. The temporary file never stays
// behind when a step fails. The directory is not created. After a power
// loss: with FlushFile the file is the old one or the new one, never an
// empty or a torn one; with FlushDir as well, and when that flush
// succeeded, it is the new one.
// Errors: the operating system's error, unwrapped, with the step that
// failed, so that the caller words it; os.ErrNotExist, behind WriteCreate,
// when the directory does not exist. The step means nothing when the error
// is nil.
// Concurrency: safe from any goroutine and any process: writers of one path
// race and the last rename wins, whole.
// Why a rename: it is the only way POSIX and NTFS offer to replace the
// content of a file in one step.
//
// Time: O(n) | Space: O(1), where n is len(data): one create, one write,
// one rename, and one device flush for each flush named.
func (w FileWriter) WriteFileAtomic(path, temp string, data []byte, perm os.FileMode, flush Flush) (WriteStep, error) {
	return w.replaceFile(path, temp, data, perm, false, flush)
}

// OverwriteFileAtomic is os.WriteFile(path, data, perm) without the torn
// file: for the files that used to be written in place (db.yaml, the schema
// and the indexes of a collection), it keeps everything an in-place write
// gave them but the window in which a reader finds half a file.
//
// Guarantees: a reader sees the old file or the new one, never a partial
// one, and so does whoever reads after the process crashed at any step. As
// with os.WriteFile: a file that exists keeps its mode (perm is for a new
// file only, less the umask); a symbolic link at path stays, and the file
// it names, existing or not, is the one written; a file that exists and
// cannot be opened for writing is an error, found before anything is
// written; what is not a regular file (a device, a pipe) is written in
// place, by os.WriteFile itself. The temporary file (".<name>.<random>.tmp",
// next to the file written) never stays behind when a step fails.
// A rewrite that changes nothing writes nothing: when the file may be
// written and already holds exactly data, it is left as it is. That is the
// common call (an application applies the collections it has at every
// start) and costs two opens and a read where a replacement costs a new
// file and its rename. What it leaves different from the in-place write:
// the modification time of the file does not move, since nothing touched
// it.
// What it does not guarantee: anything about a power loss. Nothing is
// flushed, neither the file nor its directory, so after a power loss the
// file may be the old one, the new one or, on a file system that does not
// order the data of a file before its rename, an empty one: as with the
// in-place write it replaces, which could also leave half of the new one.
// What an in-place write gave and this cannot: the directory of the file
// must be writable, since the new content arrives as a new file; other hard
// links to the old file keep the old content; and the new file belongs to
// the user of this process, whoever owned the old one.
// Errors: those of os.WriteFile, as it worded them: an *fs.PathError that
// names path, whichever file the step touched ("open <path>: permission
// denied", "write <path>: no space left on device"); and, for the steps an
// in-place write does not have, "chmod <path>: ..." and the *os.LinkError
// of the rename.
// Concurrency: as WriteFileAtomic. The check that the file is writable and
// the rename are two steps: a mode changed in between is not seen.
// Why no flush: these writes never flushed, and a flush costs each of them
// a device flush (init, collection apply and every migration write these
// files); the callers' tests pin that none is performed.
//
// Time: O(n) | Space: O(n), where n is len(data), plus one lstat per link
// followed; no flush. The space is the copy of a file of the same size that
// is read to be compared.
func (w FileWriter) OverwriteFileAtomic(path string, data []byte, perm os.FileMode) error {
	keep := false
	switch probe, err := os.OpenFile(path, os.O_WRONLY, 0); {
	case err == nil:
		info, statErr := probe.Stat()
		_ = probe.Close()
		if statErr != nil || !info.Mode().IsRegular() {
			return os.WriteFile(path, data, perm)
		}
		if info.Size() == int64(len(data)) && holds(path, data) {
			return nil
		}
		perm, keep = info.Mode(), true
	case !errors.Is(err, fs.ErrNotExist):
		return err
	}
	target := followLinks(path)
	_, err := w.replaceFile(target, "."+filepath.Base(target)+".*.tmp", data, perm, keep, 0)
	// The caller asked for path to be written: the error names it, not the
	// temporary file the step happened to touch.
	var failed *fs.PathError
	if errors.As(err, &failed) {
		return &fs.PathError{Op: failed.Op, Path: path, Err: failed.Err}
	}
	return err
}

// holds reports whether the file at path holds exactly data. A file that
// cannot be read does not: the caller then writes it.
//
// Requires: the caller found the file to have the size of data; a file that
// grew since is read whole and compares unequal.
//
// Time: O(n) | Space: O(n), where n is the size of the file.
func holds(path string, data []byte) bool {
	found, err := os.ReadFile(path)
	return err == nil && bytes.Equal(found, data)
}

// followLinks returns the file path names once the symbolic links at its
// last element are followed, whether that file exists or not (a link may
// name a file that is yet to be created). A path that is no link, or that
// cannot be read, comes back as it is; so does the last link of a chain
// longer than linkDepth, which then fails where it is opened.
//
// Time: O(k) | Space: O(k), where k is the number of links followed.
func followLinks(path string) string {
	for range linkDepth {
		info, err := os.Lstat(path)
		if err != nil || info.Mode()&fs.ModeSymlink == 0 {
			break
		}
		link, err := os.Readlink(path)
		if err != nil {
			break
		}
		if !filepath.IsAbs(link) {
			link = filepath.Join(filepath.Dir(path), link)
		}
		path = link
	}
	return path
}

// replaceFile is the body of both writers: it creates the temporary file
// temp names next to path, with the mode perm, fills it and renames it over
// path, flushing what flush names. keepMode gives the file exactly perm,
// whatever the umask: the mode of the file it replaces.
//
// Guarantees and errors: those of WriteFileAtomic; a mode that cannot be
// set fails the step WriteCreate. The file is flushed before the rename and
// the directory after it; with a zero flush no primitive is called.
//
// Time: O(n) | Space: O(1), where n is len(data).
func (w FileWriter) replaceFile(path, temp string, data []byte, perm os.FileMode, keepMode bool, flush Flush) (WriteStep, error) {
	tmp, err := createTemp(filepath.Dir(path), temp, perm)
	if err != nil {
		return WriteCreate, err
	}
	step := WriteCreate
	if keepMode {
		err = tmp.Chmod(perm)
	}
	if err == nil {
		step, err = w.fill(tmp, data, flush&FlushFile != 0)
	} else {
		_ = tmp.Close()
	}
	if err == nil {
		step, err = WriteRename, os.Rename(tmp.Name(), path)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
		return step, err
	}
	if flush&FlushDir != 0 {
		_ = w.syncDir(filepath.Dir(path))
	}
	return WriteRename, nil
}

// createTemp creates the temporary file of a write: a new file in dir whose
// name is pattern with its "*" replaced by a random number (appended when
// pattern has none), opened for writing with the permission bits perm.
//
// Guarantees: the file did not exist (O_EXCL), so no other writer shares it.
// Errors: the operating system's error, as it is; os.ErrExist only after
// tempAttempts names were all taken.
// Why not os.CreateTemp: it always creates with mode 0600, and the files
// LedgerDB shares with other users (db.yaml, schema.json) are 0644 less the
// umask, which only the create call itself can apply.
//
// Time: O(1) | Space: O(1), expected: one create.
func createTemp(dir, pattern string, perm os.FileMode) (*os.File, error) {
	prefix, suffix, _ := strings.Cut(pattern, "*")
	var err error
	for range tempAttempts {
		var tmp *os.File
		name := prefix + strconv.FormatUint(uint64(rand.Uint32()), 10) + suffix
		tmp, err = os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
		if !errors.Is(err, fs.ErrExist) {
			return tmp, err
		}
	}
	return nil, err
}

// fill writes data to tmp, flushes it when flush says so and closes it, and
// returns the step that failed with its error.
//
// Guarantees: tmp is closed in every case.
//
// Time: O(n) | Space: O(1), where n is len(data).
func (w FileWriter) fill(tmp *os.File, data []byte, flush bool) (WriteStep, error) {
	step := WriteData
	_, err := tmp.Write(data)
	if err == nil && flush {
		step, err = WriteSync, w.syncFile(tmp)
	}
	if err != nil {
		_ = tmp.Close()
		return step, err
	}
	return WriteClose, tmp.Close()
}

// syncFile flushes f with the primitive of w, the platform's when w holds
// none.
//
// Time: O(1) | Space: O(1): one device flush.
func (w FileWriter) syncFile(f *os.File) error {
	if w.SyncFile != nil {
		return w.SyncFile(f)
	}
	return f.Sync()
}

// syncDir flushes dir with the primitive of w, the platform's when w holds
// none.
//
// Time: O(1) | Space: O(1): one device flush.
func (w FileWriter) syncDir(dir string) error {
	if w.SyncDir != nil {
		return w.SyncDir(dir)
	}
	return SyncDir(dir)
}

// SyncDir makes the entries of dir durable, device cache included: a file
// created, renamed or removed in it survives a power loss once SyncDir
// returns nil. On darwin os.File.Sync issues F_FULLFSYNC, elsewhere fsync.
//
// Guarantees: nothing is done on Windows, which cannot flush a directory
// (NTFS journals its metadata itself); a file system that does not support
// the flush of a directory reports EINVAL, which is not a failure.
// Errors: the error of opening dir, of the flush (but EINVAL) or of closing
// it, as they are.
// Concurrency: safe from any goroutine.
//
// Time: O(1) | Space: O(1): three system calls, none on Windows.
func SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	closeErr := d.Close()
	if err != nil && !errors.Is(err, syscall.EINVAL) {
		return err
	}
	return closeErr
}
