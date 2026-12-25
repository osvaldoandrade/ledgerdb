package gitrepo

import (
	"context"
	"fmt"
	"path"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
)

// txVisitFunc receives a changed tx file (path relative to the walk root).
// Returning stop=true ends the walk without error.
type txVisitFunc func(relPath string, hash plumbing.Hash) (stop bool, err error)

// changedTxWalker visits, in tree order, the tx files of a head tree that are
// missing from or different in a base tree. Unchanged subtrees are skipped by
// hash, so an incremental walk costs O(changes x depth). A nil base visits
// every tx file.
//
// The walk can resume right after a previously visited path. Because trees
// are content-addressed, resuming on the same (base, head) pair is exact even
// when the repository handle was released in between, which lets callers
// stream a large diff in batches without holding the repository lock while
// each batch is processed.
//
// Concurrency: a walker belongs to one walk on one goroutine, which holds the
// handle of repo while it walks (index sync reads its state batches so).
type changedTxWalker struct {
	ctx   context.Context
	repo  *git.Repository
	visit txVisitFunc
}

// walk visits the changes below dir. resume holds the remaining components of
// the last path visited by a previous walk (nil to start from the beginning).
//
// Requires: base and head are trees at the same path dir (base nil when that
// path does not exist on the base side); resume names a path of head.
// Guarantees: visit sees each tx file of head below dir whose entry is not in
// base with the same hash and mode, in the order of head's entries, the
// path joined below dir; an entry that is a directory in head and a file in
// base is walked as if base had none; a resumed walk starts right after the
// resume path. It reports whether visit stopped the walk.
// Errors: ctx.Err() itself, checked before each entry; "resume state walk:
// <path> not found" when resume does not name an entry of head; walkSubtree's;
// visit's, as it is. Each error stops the walk.
//
// Time: O(k·e) | Space: O(e·depth), where k is the number of changed
// directories walked, e the number of entries of the largest of them, and
// depth that of the deepest changed path: each level keeps a map of its
// base entries.
func (w *changedTxWalker) walk(base, head *object.Tree, dir string, resume []string) (bool, error) {
	start := 0
	if len(resume) > 0 {
		// Found by name, not binary search: LedgerDB trees are written with
		// go-git's name sort, which differs from git's canonical order in
		// corner cases.
		start = -1
		for i := range head.Entries {
			if head.Entries[i].Name == resume[0] {
				start = i
				break
			}
		}
		if start < 0 {
			return true, fmt.Errorf("resume state walk: %s not found", path.Join(dir, resume[0]))
		}
	}
	var baseEntries map[string]object.TreeEntry
	if base != nil {
		baseEntries = make(map[string]object.TreeEntry, len(base.Entries))
		for _, entry := range base.Entries {
			baseEntries[entry.Name] = entry
		}
	}

	for i := start; i < len(head.Entries); i++ {
		if err := w.ctx.Err(); err != nil {
			return true, err
		}
		entry := head.Entries[i]
		resuming := i == start && len(resume) > 0
		prev, inBase := baseEntries[entry.Name]
		if inBase && prev.Hash == entry.Hash && prev.Mode == entry.Mode {
			continue
		}
		entryPath := path.Join(dir, entry.Name)

		if entry.Mode == filemode.Dir {
			var rest []string
			if resuming {
				rest = resume[1:]
			}
			stop, err := w.walkSubtree(entry, prev, inBase, entryPath, rest)
			if stop || err != nil {
				return stop, err
			}
			continue
		}
		if resuming {
			// Visited by the previous batch.
			continue
		}
		if !entry.Mode.IsFile() || !isTxPath(entryPath) {
			continue
		}
		stop, err := w.visit(entryPath, entry.Hash)
		if stop || err != nil {
			return stop, err
		}
	}
	return false, nil
}

// walkSubtree descends into the changed directory entry of head, at
// entryPath, against prev, its counterpart in base when inBase, and walks it
// from resume.
//
// Errors: "read tree <path>: <cause>" and "read base tree <path>: <cause>"
// for a tree that cannot be read; walk's.
//
// Time: O(k·e) | Space: O(e·depth), as walk, below entryPath.
func (w *changedTxWalker) walkSubtree(entry, prev object.TreeEntry, inBase bool, entryPath string, resume []string) (bool, error) {
	sub, err := w.repo.TreeObject(entry.Hash)
	if err != nil {
		return true, fmt.Errorf("read tree %s: %w", entryPath, err)
	}
	var subBase *object.Tree
	if inBase && prev.Mode == filemode.Dir {
		subBase, err = w.repo.TreeObject(prev.Hash)
		if err != nil {
			return true, fmt.Errorf("read base tree %s: %w", entryPath, err)
		}
	}
	return w.walk(subBase, sub, entryPath, resume)
}
