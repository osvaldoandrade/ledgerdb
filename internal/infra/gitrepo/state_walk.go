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
type changedTxWalker struct {
	ctx   context.Context
	repo  *git.Repository
	visit txVisitFunc
}

// walk visits the changes below dir. resume holds the remaining components of
// the last path visited by a previous walk (nil to start from the beginning).
func (w *changedTxWalker) walk(base, head *object.Tree, dir string, resume []string) (bool, error) {
	start := 0
	if len(resume) > 0 {
		start = entryIndex(head, resume[0])
		if start < 0 {
			return true, fmt.Errorf("resume state walk: %s not found", path.Join(dir, resume[0]))
		}
	}
	baseEntries := treeEntriesByName(base)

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

func treeEntriesByName(tree *object.Tree) map[string]object.TreeEntry {
	if tree == nil {
		return nil
	}
	entries := make(map[string]object.TreeEntry, len(tree.Entries))
	for _, entry := range tree.Entries {
		entries[entry.Name] = entry
	}
	return entries
}

// entryIndex finds an entry by exact name. LedgerDB trees are written with
// go-git's name sort, which differs from git's canonical order in corner
// cases, so the position is looked up instead of binary searched.
func entryIndex(tree *object.Tree, name string) int {
	for i, entry := range tree.Entries {
		if entry.Name == name {
			return i
		}
	}
	return -1
}
