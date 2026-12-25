package gitrepo

import (
	"fmt"
	"sort"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
)

// treeEdit sets the entry at Path (slash separated, relative to the root
// tree) to Hash with Mode. Missing intermediate directories are created and a
// file standing where a directory is needed is replaced.
type treeEdit struct {
	Path string
	Hash plumbing.Hash
	Mode filemode.FileMode
}

// editNode is one directory touched by a set of edits.
//
// Invariants: a node is either a file (leaf set, no children) or a directory
// (children, no leaf), never both: insert refuses an edit that would make it
// both. The root is a directory.
type editNode struct {
	children map[string]*editNode
	leaf     *treeEdit
}

// applyTreeEdits applies edits to the tree baseHash (ZeroHash = empty tree)
// and returns the new root tree. Every touched tree is loaded and written
// exactly once: edits are grouped by path prefix, so the stream and state
// updates of a transaction share the rewrite of the root tree instead of
// rewriting it once per file (which also left the intermediate trees behind
// as garbage loose objects).
//
// Guarantees: entries the edits do not touch keep their mode and hash; the
// result is the same whatever the order of edits, except that a later edit
// of the same path wins; no edits returns baseHash itself.
// Errors: the errors of insert; those of writeEditedTree.
// Requires: s can read every tree below baseHash on the edited paths.
//
// Time: O(E·d + T·log e) | Space: O(E·d + T), where E is len(edits), d the
// depth of their paths, T the number of entries of the trees on those paths
// and e the largest of them.
func applyTreeEdits(s storer.EncodedObjectStorer, baseHash plumbing.Hash, edits []treeEdit) (plumbing.Hash, error) {
	if len(edits) == 0 {
		return baseHash, nil
	}
	root := &editNode{}
	for i := range edits {
		if err := root.insert(&edits[i]); err != nil {
			return plumbing.ZeroHash, err
		}
	}
	return writeEditedTree(s, baseHash, root)
}

// insert adds edit to the tree of nodes below n, creating the directories on
// its path.
//
// Errors: those of splitTreePath; "conflicting tree edits at <path>" when
// the edit puts a file where another edit needs a directory, or the reverse.
//
// Time: O(d) | Space: O(d), where d is the depth of edit.Path.
func (n *editNode) insert(edit *treeEdit) error {
	parts, err := splitTreePath(edit.Path)
	if err != nil {
		return err
	}
	node := n
	for i, name := range parts {
		if node.children == nil {
			node.children = make(map[string]*editNode)
		}
		child, ok := node.children[name]
		if !ok {
			child = &editNode{}
			node.children[name] = child
		}
		last := i == len(parts)-1
		if (last && child.children != nil) || (!last && child.leaf != nil) {
			return fmt.Errorf("conflicting tree edits at %s", strings.Join(parts[:i+1], "/"))
		}
		if last {
			child.leaf = edit
		}
		node = child
	}
	return nil
}

// splitTreePath splits a slash-separated path into its names, ignoring
// slashes at either end.
//
// Errors: "invalid tree path <p>" when a name is empty, ".", ".." or holds a
// NUL byte.
//
// Time: O(l) | Space: O(l), where l is len(p).
func splitTreePath(p string) ([]string, error) {
	parts := strings.Split(strings.Trim(p, "/"), "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." || strings.IndexByte(part, 0) >= 0 {
			return nil, fmt.Errorf("invalid tree path %q", p)
		}
	}
	return parts, nil
}

// writeEditedTree writes the tree that node makes of baseHash (ZeroHash =
// empty) and returns its hash, writing the edited subtrees first, depth
// first.
//
// Guarantees: a base entry an edit names is replaced: by the edit's file, or
// by a directory built on the base entry when that is a directory, and on an
// empty tree when it is a file. The entries are sorted in git's order, so the
// map's random order never changes the result.
// Errors: "load tree: ..." wrapping go-git's error, behind "<name>: " for
// each directory on the way to the tree that failed; the errors of
// writeTree.
//
// Time: O(T·log e) | Space: O(T), where T is the number of entries of the
// trees below node and e the largest of them; recursion depth is the depth
// of the edits.
func writeEditedTree(s storer.EncodedObjectStorer, baseHash plumbing.Hash, node *editNode) (plumbing.Hash, error) {
	var entries []object.TreeEntry
	replaced := make(map[string]object.TreeEntry, len(node.children))
	if !baseHash.IsZero() {
		base, err := object.GetTree(s, baseHash)
		if err != nil {
			return plumbing.ZeroHash, fmt.Errorf("load tree: %w", err)
		}
		entries = make([]object.TreeEntry, 0, len(base.Entries)+len(node.children))
		for _, entry := range base.Entries {
			if _, edited := node.children[entry.Name]; edited {
				replaced[entry.Name] = entry
				continue
			}
			entries = append(entries, entry)
		}
	}

	for name, child := range node.children {
		if child.leaf != nil {
			entries = append(entries, object.TreeEntry{Name: name, Mode: child.leaf.Mode, Hash: child.leaf.Hash})
			continue
		}
		childBase := plumbing.ZeroHash
		if entry, ok := replaced[name]; ok && entry.Mode == filemode.Dir {
			childBase = entry.Hash
		}
		childHash, err := writeEditedTree(s, childBase, child)
		if err != nil {
			return plumbing.ZeroHash, fmt.Errorf("%s: %w", name, err)
		}
		entries = append(entries, object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: childHash})
	}

	sort.Sort(object.TreeEntrySorter(entries))
	return writeTree(s, &object.Tree{Entries: entries})
}
