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
// Returning stop=true ends the walk without error and without taking the
// file: the next walk of the same walker visits it again, first.
type txVisitFunc func(relPath string, hash plumbing.Hash) (stop bool, err error)

// changedTxWalker visits, in tree order, the tx files of a head tree that are
// missing from or different in a base tree. Unchanged subtrees are skipped by
// hash, so an incremental walk costs the entries of the directories that
// changed (see walk). A nil base visits every tx file.
//
// A walker keeps its place between two walks: the directories on the path
// to the file it stopped at, each decoded once, with its base entries and
// the entry to look at next. A caller that streams a large diff in batches
// therefore releases the repository handle while each batch is processed
// and goes on where it stopped, without descending from the root and
// indexing the base directories again for every batch, which would cost a
// flat collection of N documents O(N²/B) entries for batches of B.
//
// Invariants: stack holds the open directories, the root first; a level is
// popped once every entry of it was looked at. The zero value is a walk
// that is over; newChangedTxWalker starts one.
// Concurrency: a walker belongs to one stream on one goroutine. It keeps
// only decoded entries, which belong to no handle, and reads trees through
// the repository each walk is given, whose handle that walk holds: trees
// are content-addressed, so going on through another handle of the same
// repository is exact.
type changedTxWalker struct {
	stack []walkLevel
}

// walkLevel is one open directory of a walk.
type walkLevel struct {
	// dir is the path of the directory, relative to the walk root.
	dir string
	// entries are the entries of the directory in the head tree, in tree
	// order, and next the index of the one the walk looks at next.
	entries []object.TreeEntry
	next    int
	// base maps the names of the same directory in the base tree to their
	// entries; nil when the base has no such directory.
	base map[string]object.TreeEntry
}

// newChangedTxWalker returns a walker at the start of the changes of head
// against base, a nil base standing for an empty tree.
//
// Time: O(e) | Space: O(e), where e is the number of entries of the two
// root trees.
func newChangedTxWalker(base, head *object.Tree) changedTxWalker {
	return changedTxWalker{stack: []walkLevel{newWalkLevel("", base, head)}}
}

// newWalkLevel opens the directory at dir, whose trees are head and, when
// the base has it, base.
//
// Why a map and not a merge of two sorted lists: LedgerDB trees are written
// with go-git's name sort, which differs from git's canonical order in
// corner cases, so the two sides need not be in one order.
//
// Time: O(e) | Space: O(e), where e is the number of entries of base.
func newWalkLevel(dir string, base, head *object.Tree) walkLevel {
	level := walkLevel{dir: dir, entries: head.Entries}
	if base != nil {
		level.base = make(map[string]object.TreeEntry, len(base.Entries))
		for _, entry := range base.Entries {
			level.base[entry.Name] = entry
		}
	}
	return level
}

// walk visits the changes from where the walker stands, reading the
// directories it enters through repo.
//
// Requires: the caller holds the handle of repo, a handle of the repository
// the walker was started on.
// Guarantees: visit sees each tx file of head whose entry is not in base
// with the same hash and mode, in the order of head's entries, each once
// over all the walks of the walker, but the file a visit stopped at, which
// the next walk visits again; an entry that is a directory in head and a
// file in base is walked as if base had none. It reports whether visit
// stopped the walk; false means that the walk is over.
// Errors: ctx.Err() itself, checked before each entry; openSubtree's;
// visit's, as it is. Each error stops the walk, which cannot go on after
// one.
//
// Time: O(k·e) | Space: O(e·depth), where k is the number of changed
// directories walked, e the number of entries of the largest of them, and
// depth that of the deepest changed path: each open level keeps a map of
// its base entries.
func (w *changedTxWalker) walk(ctx context.Context, repo *git.Repository, visit txVisitFunc) (bool, error) {
	for len(w.stack) > 0 {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		top := &w.stack[len(w.stack)-1]
		if top.next == len(top.entries) {
			*top = walkLevel{} // let go of the directory with its level
			w.stack = w.stack[:len(w.stack)-1]
			continue
		}
		entry := top.entries[top.next]
		prev, inBase := top.base[entry.Name]
		if inBase && prev.Hash == entry.Hash && prev.Mode == entry.Mode {
			top.next++
			continue
		}
		entryPath := path.Join(top.dir, entry.Name)
		switch {
		case entry.Mode == filemode.Dir:
			level, err := openSubtree(repo, entry, prev, inBase, entryPath)
			if err != nil {
				return true, err
			}
			top.next++
			w.stack = append(w.stack, level)
		case entry.Mode.IsFile() && isTxPath(entryPath):
			if stop, err := visit(entryPath, entry.Hash); stop || err != nil {
				return stop, err
			}
			top.next++
		default:
			top.next++
		}
	}
	return false, nil
}

// openSubtree opens the changed directory entry of head, at entryPath,
// against prev, its counterpart in base when inBase.
//
// Errors: one that names the path and the side and wraps the cause, for a
// tree that cannot be read.
//
// Time: O(e) | Space: O(e), where e is the number of entries of the two
// trees.
func openSubtree(repo *git.Repository, entry, prev object.TreeEntry, inBase bool, entryPath string) (walkLevel, error) {
	sub, err := repo.TreeObject(entry.Hash)
	if err != nil {
		return walkLevel{}, fmt.Errorf("read tree %s: %w", entryPath, err)
	}
	var subBase *object.Tree
	if inBase && prev.Mode == filemode.Dir {
		subBase, err = repo.TreeObject(prev.Hash)
		if err != nil {
			return walkLevel{}, fmt.Errorf("read base tree %s: %w", entryPath, err)
		}
	}
	return newWalkLevel(entryPath, subBase, sub), nil
}
