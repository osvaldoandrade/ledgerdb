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

func splitTreePath(p string) ([]string, error) {
	parts := strings.Split(strings.Trim(p, "/"), "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." || strings.IndexByte(part, 0) >= 0 {
			return nil, fmt.Errorf("invalid tree path %q", p)
		}
	}
	return parts, nil
}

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
