package gitrepo

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/go-git/go-git/v5/plumbing"
)

// The flushes of a sync, all through the flush primitives of the runtime
// (Runtime.durability, Runtime.flushFile), which a test replaces to count
// them:
//
//   - a replay is a write of its store and follows its durability, with the
//     protocol of a document write (durability.go): under full and ordered
//     every loose object it wrote is written out, with its directories,
//     before the ref update that publishes them orders all of it with one
//     barrier and, under full, flushes the device once; under relaxed
//     nothing is flushed (flushReplayed, and the update of main in
//     integration.MoveMain);
//   - the packs a fetch wrote are flushed to the device, file by file, at
//     every durability, as they always were: they are no write of the
//     store, and the tracking ref go-git moves next to them names them at
//     once (flushNewPacks).

// flushReplayed writes out the loose objects a replay wrote, then the
// directories that hold them, before main is moved to reference them, so a
// crash cannot leave main pointing at objects that never reached the disk.
// A hash without a loose file (the object is in a pack) is skipped. With
// synced false (relaxed durability) it does nothing.
//
// Guarantees: the objects are handed to the device but its cache is not
// flushed here: the update of main that follows orders them before the ref
// with its barrier and, under full durability, flushes the device once,
// which makes objects and ref durable together, as in a document write.
// Errors: "sync <path>: ..." when an object cannot be written out; the
// error of opening it, unless the file does not exist. The directory
// writeouts are best effort, their errors dropped: the files themselves are
// written out, and a directory that cannot be must not fail the sync.
// Concurrency: no lock; the files are only read.
// Why nothing on Windows: objects are read-only files and Windows cannot
// flush a read-only handle; NTFS journals the metadata.
//
// Time: O(o) | Space: O(o), where o is len(hashes): one open and one
// writeout per object, one writeout per directory.
func (rt *Runtime) flushReplayed(gitDir string, hashes []plumbing.Hash, synced bool) error {
	if !synced || runtime.GOOS == "windows" {
		return nil
	}
	dirs := make(map[string]struct{})
	for _, hash := range hashes {
		name := hash.String()
		objectPath := filepath.Join(gitDir, "objects", name[:2], name[2:])
		if err := flushPath(objectPath, rt.durability.writeout); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		dirs[filepath.Dir(objectPath)] = struct{}{}
	}
	for dir := range dirs {
		_ = rt.durability.dir(dir)
	}
	if len(dirs) > 0 {
		_ = rt.durability.dir(filepath.Join(gitDir, "objects"))
	}
	return nil
}

// listPackFiles returns the names of the files in objects/pack; none when
// the directory cannot be read (a repository without packs yet). A fetch
// lists them before it transfers anything, so that flushNewPacks knows
// what it added.
//
// Time: O(f) | Space: O(f), where f is the number of files in objects/pack.
func listPackFiles(gitDir string) map[string]struct{} {
	files := make(map[string]struct{})
	entries, err := os.ReadDir(filepath.Join(gitDir, "objects", "pack"))
	if err != nil {
		return files
	}
	for _, entry := range entries {
		files[entry.Name()] = struct{}{}
	}
	return files
}

// flushNewPacks flushes to the device the pack, index and reverse index
// files that appeared in objects/pack since before was listed, then the
// directory, so that main can be fast-forwarded into what a fetch brought.
//
// Errors: "sync <path>: ..." when a file cannot be flushed; the error of
// opening one, unless it vanished (a concurrent repack). The flush of the
// directory is best effort, its error dropped, as in flushReplayed.
// Concurrency: no lock; the files are only read.
// Why nothing on Windows: as flushReplayed.
//
// Time: O(f) | Space: O(f), where f is the number of files in objects/pack.
func (rt *Runtime) flushNewPacks(gitDir string, before map[string]struct{}) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	packDir := filepath.Join(gitDir, "objects", "pack")
	flushed := false
	for name := range listPackFiles(gitDir) {
		if _, ok := before[name]; ok {
			continue
		}
		switch filepath.Ext(name) {
		case ".pack", ".idx", ".rev":
		default:
			continue
		}
		if err := flushPath(filepath.Join(packDir, name), rt.flushFile); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		flushed = true
	}
	if flushed {
		_ = rt.durability.fullDir(packDir)
	}
	return nil
}

// flushPath opens the file name and flushes it with flush, a primitive of
// the runtime: its writeout, or its flush to the device.
//
// Errors: the error of opening it (matching os.ErrNotExist when it is
// gone); "sync <name>: ..." wrapping the flush's error, which reads "sync
// <name>: <cause>" whatever the primitive, as os.File.Sync words it; the
// error of closing it.
// Why the wrapping of a bare cause: the flush of a sync used to be
// os.File.Sync at every durability, and a failed one keeps the text it had.
//
// Time: O(1) | Space: O(1): one open, one flush and one close.
func flushPath(name string, flush func(*os.File) error) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	flushErr := flush(f)
	closeErr := f.Close()
	if flushErr != nil {
		var pathErr *os.PathError
		if !errors.As(flushErr, &pathErr) {
			flushErr = &os.PathError{Op: "sync", Path: name, Err: flushErr}
		}
		return fmt.Errorf("sync %s: %w", name, flushErr)
	}
	return closeErr
}
