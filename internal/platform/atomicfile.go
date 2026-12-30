package platform

import (
	"bytes"
	"errors"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
)

// This file holds the file primitives the driven adapters share: the two
// writers of the small files LedgerDB keeps next to a repository (db.yaml,
// the collection files, the maintenance record) and the flush of a
// directory. They live here, not in the git adapter that uses them first,
// so that the backup adapter can use the same ones without importing it.
//
// A flush is the expensive part of these writes: one that empties the cache
// of the device waits for it (milliseconds; on darwin F_FULLFSYNC, elsewhere
// every fsync). A write therefore flushes when its caller says and with what
// its caller hands it (Persist), and in no other way: the caller counts the
// device flushes, and a test counts the calls.
//
// None of them takes a context (see the package comment): a write is a
// bounded number of system calls on a small file.

// WriteStep names a step of WriteFileAtomic, in the order the steps run. A
// caller words a failure by the step that failed ("replace <name>: ...",
// "sync collection policy: ...").
type WriteStep int

// The steps of WriteFileAtomic.
const (
	// WriteCreate creates the temporary file next to the target.
	WriteCreate WriteStep = iota
	// WriteData writes the bytes into it.
	WriteData
	// WriteSync flushes it before the rename (Persist.File, Persist.Barrier).
	WriteSync
	// WriteClose closes it.
	WriteClose
	// WriteRename renames it over the target.
	WriteRename
	// WriteDir flushes the directory (Persist.Dir). The file is in place
	// when this step fails.
	WriteDir
)

// Persist is how a write of files is made durable: the three moments at
// which a write may flush, each as the function that flushes, nil when that
// flush is left out. The zero value flushes nothing: the write is atomic for
// every reader, and durable when the kernel gets to it.
//
// The three together are the protocol of a write that survives a power loss
// with one flush of the device: File pushes the bytes of each new file to
// the device, Barrier makes the device keep them before whatever is written
// next, the files are renamed, and Dir flushes the device once, through the
// directory, which makes the bytes and the names durable together. File and
// Barrier without Dir give a write that a power loss may undo but never
// tear. File alone, with a function that empties the cache of the device,
// gives a file that is whole on the device before its name points at it.
//
// Concurrency: plain function values; a Persist is safe to copy and to use
// from any goroutine when its functions are.
type Persist struct {
	// File flushes one temporary file once its bytes are written, before it
	// is closed and before any file of the write is renamed. Its error
	// fails the write and leaves every target as it was.
	File func(*os.File) error
	// Barrier runs once, when File has run for every file of the write and
	// before the first rename, with the path of one of the temporary files:
	// it orders what was flushed before it ahead of what is written after
	// it. Its error fails the write and leaves every target as it was.
	Barrier func(path string) error
	// Dir flushes a directory once every file of the write in it is in
	// place. Its error fails the write, whose files are in place by then.
	Dir func(dir string) error
}

// tempAttempts bounds how many names a writer tries for its temporary file
// before it gives up on a directory where every one of them exists.
const tempAttempts = 100

// linkDepth bounds the symbolic links OverwriteFilesAtomic follows from one
// path, as the kernel bounds them: a longer chain is a loop.
const linkDepth = 40

// WriteFileAtomic replaces the file at path with data without ever exposing
// a torn file: it writes data to a temporary file in the same directory and
// renames it over path, flushing as persist says and in no other way. The
// file it leaves is a new one, with the mode asked for; OverwriteFilesAtomic
// is the writer that keeps what the file there has.
//
// Requires: temp is the base name of the temporary file, in which "*"
// stands for a random number, as os.CreateTemp reads a pattern. Each file
// has a pattern of its own, since the name shows in the errors of the file
// system. persist is what the writer of that file flushes: a flush added
// there costs every write of the file a wait for the device.
// Guarantees: path holds data, whole, or keeps the content it had; a reader
// that opens path at any moment, in any process, reads one or the other. The
// file gets the permission bits perm, less the umask of the process; the
// file it replaces lends neither its mode nor its owner, and a symbolic
// link at path is replaced, not followed. The temporary file never stays
// behind when a step fails. The directory is not created. The flushes run
// in the order of Persist: File on the temporary file, which is then
// closed, Barrier with its path, the rename, Dir with the directory.
// Errors: the error of the operating system, or of the function of persist
// that failed, unwrapped, with the step that failed, so that the caller
// words it; os.ErrNotExist, behind WriteCreate, when the directory does not
// exist. Only WriteDir fails with the file already in place. The step means
// nothing when the error is nil.
// Concurrency: safe from any goroutine and any process: writers of one path
// race and the last rename wins, whole. A reader that has path open does not
// fail the write: where the system refuses to rename over an open file
// (Windows), the rename waits for the reader to let go (RenameShared).
// Why a rename: it is the only way POSIX and NTFS offer to replace the
// content of a file in one step.
//
// Time: O(n) | Space: O(1), where n is len(data): one create, one write,
// one rename, and the flushes of persist; on Windows, the waits of
// RenameShared while a reader holds path.
func WriteFileAtomic(path, temp string, data []byte, perm os.FileMode, persist Persist) (WriteStep, error) {
	dir := filepath.Dir(path)
	name, step, err := stage(dir, temp, data, perm, false, persist.File)
	if err == nil && persist.Barrier != nil {
		step, err = WriteSync, persist.Barrier(name)
	}
	if err == nil {
		step, err = WriteRename, RenameShared(name, path)
	}
	if err != nil {
		if name != "" {
			_ = RemoveShared(name)
		}
		return step, err
	}
	if persist.Dir != nil {
		return WriteDir, persist.Dir(dir)
	}
	return WriteRename, nil
}

// Overwrite is one file of OverwriteFilesAtomic: Data replaces the content
// of the file at Path, which gets the mode Perm when it is new; with Remove
// the file is removed instead, and Data and Perm are not read.
type Overwrite struct {
	Path   string
	Data   []byte
	Perm   os.FileMode
	Remove bool
}

// staged is a file of OverwriteFilesAtomic whose new content waits in a
// temporary file for its rename.
type staged struct {
	// index is the position of the file in the call; path is the path the
	// caller gave, which errors name, and target the file the rename
	// replaces (path, or the file a symbolic link at path leads to).
	index        int
	path, target string
	// temp is the temporary file, next to target.
	temp string
}

// OverwriteFilesAtomic is os.WriteFile for each of files, and os.Remove for
// the ones marked so, without the torn file and with the flushes of persist
// shared by all of them: for the files that keep what the file in their
// place has (db.yaml, the schema and the indexes of a collection), it keeps
// everything an in-place write gives them but the window in which a reader
// finds half a file, and makes several of them durable for the price of one.
//
// Guarantees: a reader sees the old file or the new one, never a partial
// one, and so does whoever reads after the process crashed at any step. As
// with os.WriteFile: a file that exists keeps its mode (Perm is for a new
// file only, less the umask); a symbolic link at a path stays, and the file
// it names, existing or not, is the one written; a file that exists and
// cannot be opened for writing is an error, found before anything is
// replaced; what is not a regular file (a device, a pipe) is written in
// place, by os.WriteFile itself. No temporary file (".<name>.<random>.tmp",
// next to the file written) stays behind when a step fails. A file marked
// Remove that is not there is left out, as one that is already gone.
// A rewrite that changes nothing writes nothing and flushes nothing: a file
// that may be written and already holds exactly its Data is left as it is.
// That is the common call (an application applies the collections it has at
// every start) and costs two opens and a read where a replacement costs a
// new file and its rename. What it leaves different from the in-place
// write: the modification time of the file does not move, since nothing
// touched it. When no file of the call changes, no function of persist
// runs.
// The order, one step after the other (stageFiles, renameStaged,
// removeMarked, syncDirs): every file that changes is written to its
// temporary file and flushed (persist.File), and persist.Barrier runs,
// once; then the files are renamed, in the order given; then the files to
// remove are removed; then persist.Dir runs once for each directory in
// which something changed. So a failure before the first rename leaves
// every file as it was, and the device is flushed once for the whole call,
// not once for each file. A rename and a removal wait for a reader of the
// file to let go where the system makes them (RenameShared, RetrySharing).
// What an in-place write gives and this cannot: the directory of a file must
// be writable, since the new content arrives as a new file; other hard
// links to the old file keep the old content; and the new file belongs to
// the user of this process, whoever owned the old one. The files of one
// call are not replaced together: a crash between two renames leaves the
// first new and the second old.
// Errors: the position in files of the file the error is about (len(files)
// for a directory that could not be flushed), and the error, worded as
// os.WriteFile and os.Remove word theirs: an *fs.PathError that names the
// path given, whichever file the step touched ("open <path>: permission
// denied", "write <path>: no space left on device", "remove <path>: ..."),
// "sync <path>: ..." and "chmod <path>: ..." for the steps an in-place write
// does not have, the *os.LinkError of a rename, and "sync <directory>: ..."
// for persist.Dir. The position means nothing when the error is nil.
// Concurrency: as WriteFileAtomic. The check that a file is writable and its
// rename are two steps: a mode changed in between is not seen.
//
// Time: O(n + f·log f) | Space: O(n + f), where n is the total size of the
// data and f is len(files) (the directories that changed are sorted), plus
// one lstat per link followed. The space is the copy of each file of the
// same size as its data, read to be compared, and the list of what was
// staged.
func OverwriteFilesAtomic(files []Overwrite, persist Persist) (int, error) {
	ready, at, err := stageFiles(files, persist)
	if err != nil {
		return at, err
	}
	changed, at, err := renameStaged(ready)
	if err == nil {
		changed, at, err = removeMarked(files, changed)
	}
	if err != nil {
		return at, err
	}
	return syncDirs(changed, persist.Dir, len(files))
}

// stageFiles is the first step of OverwriteFilesAtomic: it writes every file
// of files that changes to a temporary file next to it, flushed with
// persist.File, and then runs persist.Barrier once, with the last of them.
// A file marked Remove, and one that holds its data already, take no part;
// what is not a regular file is written here, in place.
//
// Guarantees: on error no temporary file is left, and no file of the call
// was replaced (but the ones written in place before the failure).
// Errors: the position of the file and the error, as OverwriteFilesAtomic
// words them.
//
// Time: O(n) | Space: O(n + f), where n is the total size of the data and f
// is len(files).
func stageFiles(files []Overwrite, persist Persist) ([]staged, int, error) {
	var ready []staged
	for i, file := range files {
		if file.Remove {
			continue
		}
		at, err := probe(file)
		if err == nil && at.inPlace {
			err = os.WriteFile(file.Path, file.Data, file.Perm)
		}
		if err != nil {
			discard(ready)
			return nil, i, err
		}
		if at.inPlace || at.same {
			continue
		}
		target := followLinks(file.Path)
		temp, _, err := stage(filepath.Dir(target), "."+filepath.Base(target)+".*.tmp", file.Data, at.perm, at.keepMode, persist.File)
		if err != nil {
			if temp != "" {
				_ = RemoveShared(temp)
			}
			discard(ready)
			return nil, i, named(err, file.Path)
		}
		ready = append(ready, staged{index: i, path: file.Path, target: target, temp: temp})
	}
	if len(ready) > 0 && persist.Barrier != nil {
		last := ready[len(ready)-1]
		if err := persist.Barrier(last.temp); err != nil {
			discard(ready)
			return nil, last.index, named(err, last.path)
		}
	}
	return ready, 0, nil
}

// discard removes the temporary files of ready: what a step that fails
// leaves of the files it did not get to. A file that cannot be removed
// stays; the step already has its error.
//
// Time: O(s) | Space: O(1), where s is len(ready).
func discard(ready []staged) {
	for _, file := range ready {
		_ = RemoveShared(file.temp)
	}
}

// renameStaged is the second step of OverwriteFilesAtomic: it renames every
// temporary file of ready over its target, in order, and returns the
// directories in which it replaced a file.
//
// Guarantees: a rename that fails ends the step: the files before it are
// replaced, and the temporary files of it and of the ones after it removed.
// Errors: the position of the file and the *os.LinkError of its rename.
//
// Time: O(s) | Space: O(s), where s is len(ready).
func renameStaged(ready []staged) (changed []string, at int, err error) {
	for n, file := range ready {
		if err := RenameShared(file.temp, file.target); err != nil {
			discard(ready[n:])
			return nil, file.index, err
		}
		changed = append(changed, filepath.Dir(file.target))
	}
	return changed, 0, nil
}

// removeMarked is the third step of OverwriteFilesAtomic: it removes the
// files of files marked Remove and adds the directories it removed one
// from to changed. A file that is not there is left out.
//
// Errors: the position of the file and the error of os.Remove.
// Why not RemoveShared: that one does not say whether the file was there,
// and a directory nothing was removed from is not flushed.
//
// Time: O(f) | Space: O(f), where f is len(files).
func removeMarked(files []Overwrite, changed []string) ([]string, int, error) {
	for i, file := range files {
		if !file.Remove {
			continue
		}
		switch err := RetrySharing(func() error { return os.Remove(file.Path) }); {
		case err == nil:
			changed = append(changed, filepath.Dir(file.Path))
		case !errors.Is(err, fs.ErrNotExist):
			return nil, i, err
		}
	}
	return changed, 0, nil
}

// syncDirs is the last step of OverwriteFilesAtomic: it runs flush once for
// each directory of changed, in name order, and nothing without a flush.
//
// Errors: failed, the position OverwriteFilesAtomic gives a directory, and
// the error of flush as "sync <directory>: ...".
//
// Time: O(c·log c) | Space: O(1), where c is len(changed), sorted in place.
func syncDirs(changed []string, flush func(dir string) error, failed int) (int, error) {
	if flush == nil {
		return 0, nil
	}
	slices.Sort(changed)
	for _, dir := range slices.Compact(changed) {
		if err := flush(dir); err != nil {
			return failed, named(err, dir)
		}
	}
	return 0, nil
}

// found is what probe learns of the file an Overwrite replaces: what is
// left to do for it, and with which mode.
type found struct {
	// perm is the mode the new file is created with: that of the file
	// there, which keepMode says is to be given exactly, whatever the umask,
	// or the Perm of the Overwrite for a file that does not exist.
	perm     os.FileMode
	keepMode bool
	// same: the file holds the data already, and nothing is left to do.
	same bool
	// inPlace: what is there is not a regular file, and is written where it
	// is, as os.WriteFile writes it.
	inPlace bool
}

// probe looks at the file an Overwrite replaces, as os.WriteFile would open
// it, and says what is left to do for it (found). It writes nothing.
//
// Guarantees: a file that exists and may not be opened for writing is an
// error, also when it holds the data.
// Errors: those of opening the file for writing, as they are.
//
// Time: O(n) | Space: O(n), where n is len(file.Data), read only for a file
// of exactly that size.
func probe(file Overwrite) (found, error) {
	opened, err := os.OpenFile(file.Path, os.O_WRONLY, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return found{perm: file.Perm}, nil
	}
	if err != nil {
		return found{}, err
	}
	info, statErr := opened.Stat()
	_ = opened.Close()
	if statErr != nil || !info.Mode().IsRegular() {
		return found{inPlace: true}, nil
	}
	if info.Size() == int64(len(file.Data)) && holds(file.Path, file.Data) {
		return found{same: true}, nil
	}
	return found{perm: info.Mode(), keepMode: true}, nil
}

// named returns err as an error about path: an *fs.PathError keeps its
// operation and its cause and names path in place of the temporary file the
// step touched, and any other error (that of a flush function) becomes the
// cause of "sync <path>". The caller asked for path to be written: the
// error names it.
//
// Time: O(d) | Space: O(1), where d is the depth of err's chain.
func named(err error, path string) error {
	var failed *fs.PathError
	if errors.As(err, &failed) {
		return &fs.PathError{Op: failed.Op, Path: path, Err: failed.Err}
	}
	return &fs.PathError{Op: "sync", Path: path, Err: err}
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

// stage writes data to a new temporary file in dir, named by the pattern
// temp, flushes it with flush when there is one and closes it: the first
// half of both writers. keepMode gives the file exactly perm, whatever the
// umask: the mode of the file it will replace.
//
// Guarantees: the file is closed in every case. Its name comes back also
// with an error, for the caller to remove it, and is empty only when the
// file could not be created.
// Errors: the error of the operating system or of flush, as it is, with the
// step that failed; a mode that cannot be set fails WriteCreate.
//
// Time: O(n) | Space: O(1), where n is len(data).
func stage(dir, temp string, data []byte, perm os.FileMode, keepMode bool, flush func(*os.File) error) (string, WriteStep, error) {
	tmp, err := createTemp(dir, temp, perm)
	if err != nil {
		return "", WriteCreate, err
	}
	step := WriteCreate
	if keepMode {
		err = tmp.Chmod(perm)
	}
	if err == nil {
		step = WriteData
		_, err = tmp.Write(data)
	}
	if err == nil && flush != nil {
		step, err = WriteSync, flush(tmp)
	}
	if err != nil {
		_ = tmp.Close()
		return tmp.Name(), step, err
	}
	return tmp.Name(), WriteClose, tmp.Close()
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
