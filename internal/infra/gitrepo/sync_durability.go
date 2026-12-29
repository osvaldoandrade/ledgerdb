package gitrepo

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/go-git/go-git/v5/plumbing"
)

// syncLooseObjects flushes the loose objects a sync wrote, then the
// directories that hold them, before main is moved to reference them, so a
// crash cannot leave main pointing at objects that never reached the disk. A
// hash without a loose file (the object is in a pack) is skipped.
//
// Errors: "sync <path>: ..." when an object cannot be flushed; the error of
// opening it, unless the file does not exist. The directory flushes are best
// effort (syncDirFull, its error dropped: the files themselves are flushed,
// and a directory that cannot be flushed must not fail the sync).
// Concurrency: no lock; the files are only read.
// Why nothing on Windows: objects are read-only files and Windows cannot
// flush a read-only handle; NTFS journals the metadata.
//
// Time: O(o) | Space: O(o), where o is len(hashes): one open and one flush
// per object, one flush per directory.
func syncLooseObjects(gitDir string, hashes []plumbing.Hash) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	dirs := make(map[string]struct{})
	for _, hash := range hashes {
		name := hash.String()
		objectPath := filepath.Join(gitDir, "objects", name[:2], name[2:])
		if err := syncFile(objectPath); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		dirs[filepath.Dir(objectPath)] = struct{}{}
	}
	for dir := range dirs {
		_ = syncDirFull(dir)
	}
	if len(dirs) > 0 {
		_ = syncDirFull(filepath.Join(gitDir, "objects"))
	}
	return nil
}

// listPackFiles returns the names of the files in objects/pack; none when
// the directory cannot be read (a repository without packs yet). A fetch
// lists them before it transfers anything, so that syncNewPackFiles knows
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

// syncNewPackFiles flushes the pack, index and reverse index files that
// appeared in objects/pack since before was listed, then the directory, so
// that main can be fast-forwarded into what a fetch brought.
//
// Errors: "sync <path>: ..." when a file cannot be flushed; the error of
// opening one, unless it vanished (a concurrent repack). The directory flush
// is best effort (syncDirFull, its error dropped, as in syncLooseObjects).
// Concurrency: no lock; the files are only read.
// Why nothing on Windows: as syncLooseObjects.
//
// Time: O(f) | Space: O(f), where f is the number of files in objects/pack.
func syncNewPackFiles(gitDir string, before map[string]struct{}) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	packDir := filepath.Join(gitDir, "objects", "pack")
	synced := false
	for name := range listPackFiles(gitDir) {
		if _, ok := before[name]; ok {
			continue
		}
		switch filepath.Ext(name) {
		case ".pack", ".idx", ".rev":
		default:
			continue
		}
		if err := syncFile(filepath.Join(packDir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		synced = true
	}
	if synced {
		_ = syncDirFull(packDir)
	}
	return nil
}

// syncFile flushes the file name to stable storage.
//
// Errors: the error of opening it (matching os.ErrNotExist when it is
// gone); "sync <name>: ..." wrapping the flush's error; the error of closing
// it.
//
// Time: O(1) | Space: O(1): one open, one fsync and one close.
func syncFile(name string) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return fmt.Errorf("sync %s: %w", name, syncErr)
	}
	return closeErr
}
