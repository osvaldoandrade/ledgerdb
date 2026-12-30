package objstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/osfs"
	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/cache"
	"github.com/go-git/go-git/v5/storage/filesystem"
)

// OpenStableRepo opens a repository like git.PlainOpen, except that directory
// listings tolerate entries that vanish while they are listed.
//
// go-billy's ReadDir lstats every entry and fails the whole listing when one
// of them disappears in between, and go-git treats that IsNotExist failure on
// objects/pack as "no pack directory": the handle then indexes no packs at
// all and reports every packed object as not found for the rest of its life.
// go-git itself creates and renames loose-object temp files (tmp_obj_*)
// inside objects/pack, so any concurrent writer can trigger it.
//
// It opens a bare repository and a checkout with a .git directory that way.
// A checkout whose .git is a file (linked worktree, submodule) keeps
// go-git's own resolution, without the tolerant listing.
//
// Requires: repoPath is the path the caller was bound to (the driver
// resolved it); nothing here resolves it.
// Guarantees: repoPath is cleaned as text only (filepath.Clean, no system
// call), so a relative path is opened relative to the working directory and
// the empty path, which Fetch, Push and Sync pass on as the user gave it,
// names the working directory itself ("."), the directory it always named.
// Errors: "open git repo: ..." wrapping git.ErrRepositoryNotExists when
// repoPath does not exist, or else the error of os or go-git.
// Concurrency: the handle belongs to the caller: go-git's storage is not
// safe for concurrent use.
//
// Time: O(g + l) | Space: O(g + l), where g is the size of the git
// configuration, which go-git reads when it opens, and l is len(repoPath).
func OpenStableRepo(repoPath string) (*git.Repository, error) {
	dir := filepath.Clean(repoPath)
	dotGit := filepath.Join(dir, git.GitDirName)
	var dot, worktree billy.Filesystem
	switch info, err := os.Stat(dotGit); {
	case err == nil && info.IsDir():
		dot, worktree = osfs.New(dotGit), osfs.New(dir)
	case err == nil:
		// A .git file (linked worktree, submodule): keep go-git's resolution.
		repo, err := git.PlainOpen(dir)
		if err != nil {
			return nil, fmt.Errorf("open git repo: %w", err)
		}
		return repo, nil
	default:
		dot = osfs.New(dir)
	}
	if _, err := os.Stat(dir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("open git repo: %w", git.ErrRepositoryNotExists)
		}
		return nil, fmt.Errorf("open git repo: %w", err)
	}
	storage := filesystem.NewStorage(StableDirFS{Filesystem: dot}, cache.NewObjectLRUDefault())
	repo, err := git.Open(storage, worktree)
	if err != nil {
		return nil, fmt.Errorf("open git repo: %w", err)
	}
	return repo, nil
}

// StableDirFS is a billy filesystem whose ReadDir skips entries removed
// between listing the directory and reading their metadata, and pack files
// without their index (see stableFileInfos). Every other method is the
// wrapped filesystem's.
//
// Requires: the wrapped filesystem is an osfs rooted at Root(): ReadDir
// lists the operating system's directory itself.
// Concurrency: as the wrapped filesystem.
type StableDirFS struct {
	billy.Filesystem
}

// Capabilities reports the capabilities of the wrapped filesystem: the
// embedded billy.Filesystem interface does not carry the method, and
// without it billy.Capabilities would return its defaults, whatever the
// wrapped filesystem supports.
func (fs StableDirFS) Capabilities() billy.Capability {
	return billy.Capabilities(fs.Filesystem)
}

// ReadDir lists the directory dir, relative to the root, with os.ReadDir,
// and returns the metadata stableFileInfos keeps.
//
// Errors: the error of listing the directory (matching os.ErrNotExist when
// it does not exist); that of reading an entry's metadata, unless the entry
// vanished.
//
// Time: O(f) for a sorted listing | Space: O(f), where f is the number of
// entries (see stableFileInfos).
func (fs StableDirFS) ReadDir(dir string) ([]os.FileInfo, error) {
	entries, err := os.ReadDir(filepath.Join(fs.Root(), filepath.FromSlash(dir)))
	if err != nil {
		return nil, err
	}
	return stableFileInfos(entries)
}

// stableFileInfos returns the metadata of entries. It skips entries removed
// since the listing, and every pack-<hash>.pack whose pack-<hash>.idx is not
// listed with it.
//
// A pack file without its index is one git is still publishing (git renames
// the index last), one being deleted, or one left behind when its deletion
// removed the index but not the pack file: Windows refuses to delete a file
// that another process has open. git and packread ignore such a pack. go-git
// lists packs by their .pack file and loads the index of every pack it lists
// before its first packed read, so one pack without an index made every
// packed read through the handle fail with "packfile not found".
//
// os.ReadDir sorts entries by name, so a pack's .idx comes before its .pack,
// with only files of the same pack in between: the check costs a string
// comparison. Entries in another order are searched.
//
// Errors: that of reading an entry's metadata, unless the entry vanished.
//
// Time: O(f) for sorted entries, O(f²) at worst | Space: O(f), where f is
// len(entries).
func stableFileInfos(entries []os.DirEntry) ([]os.FileInfo, error) {
	infos := make([]os.FileInfo, 0, len(entries))
	idxBase := "" // pack-<hash> of the last index listed
	for _, entry := range entries {
		if name := entry.Name(); strings.HasPrefix(name, "pack-") {
			if base, ok := strings.CutSuffix(name, ".idx"); ok {
				idxBase = base
			} else if base, ok := strings.CutSuffix(name, ".pack"); ok && base != idxBase && !hasEntry(entries, base+".idx") {
				continue
			}
		}
		info, err := entry.Info()
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		infos = append(infos, info)
	}
	return infos, nil
}

// hasEntry reports whether entries holds a file called name: the search
// stableFileInfos falls back to when entries are not sorted.
//
// Time: O(f) | Space: O(1), where f is len(entries).
func hasEntry(entries []os.DirEntry, name string) bool {
	for _, entry := range entries {
		if entry.Name() == name {
			return true
		}
	}
	return false
}
