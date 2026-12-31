package gitrepo

import (
	"fmt"
	"sort"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// treeEdit sets the entry at Path (slash separated, relative to the root
// tree) to Hash with Mode, or removes it when Mode is zero (filemode.Empty,
// which no entry of a tree has). Missing intermediate directories are
// created, and a directory an edit leaves without entries is removed.
type treeEdit struct {
	Path string
	Hash plumbing.Hash
	Mode filemode.FileMode
	// Add makes the edit one that only adds: when the base tree already
	// holds an entry at Path, the editor refuses the whole set of edits
	// with domain.ErrHeadChanged and replaces nothing. The transaction file
	// of an append-mode write is the one edit that sets it (writeTxBlobs):
	// such a file is never written twice.
	Add bool
}

// editNode is one directory touched by a set of edits.
//
// Invariants: a node is either the target of an edit (leaf set, no
// children) or a directory (children, no leaf), never both: insert refuses
// an edit that would make it both. The root is a directory.
type editNode struct {
	children map[string]*editNode
	leaf     *treeEdit
}

// treeEditor applies a set of edits to a tree in one pass: every tree on an
// edited path is read once and written once. It is the one tree editor of
// the package: a write places the files of its transaction with it
// (applyTreeEdits), and a sync rewrites the tip of an integration with it
// (integration.edit).
//
// Invariants: objects is set. The zero value of the other fields is the
// editor of a write.
// Concurrency: the editor keeps nothing between two calls; it is as safe as
// its storer and its reader, which belong to one write or one integration.
type treeEditor struct {
	// objects stores the trees the editor writes, and reads the base trees
	// when trees is nil. A storer that records what it stores (the batch of
	// a write, the recorder of an integration) is how the caller learns
	// which objects it must put on disk before a ref names them.
	objects storer.EncodedObjectStorer
	// trees, when set, is the reader of an integration: the base trees come
	// from its cache, where the replay that compared them left them
	// decoded, and the trees written go into it, so the next commit of the
	// replay does not decode them again. Nil reads each base tree from
	// objects, once per write.
	trees *treeReader
	// keepFiles is what a file standing where an edit needs a directory
	// means. False replaces the file by the directory: a write owns the
	// paths of its document. True refuses the edit: a replay must not
	// destroy a file origin's main holds for a directory a local commit
	// made.
	keepFiles bool
}

// applyTreeEdits applies edits to the tree baseHash (ZeroHash = empty tree)
// and returns the new root tree, as a write does: with the editor that
// reads its base trees from s and replaces a file standing where a
// directory is needed. Every touched tree is loaded and written exactly
// once: edits are grouped by path prefix, so the stream and state updates
// of a transaction share the rewrite of the root tree instead of rewriting
// it once per file (which would also leave the intermediate trees behind
// as garbage).
//
// Guarantees: entries the edits do not touch keep their mode and hash; the
// result is the same whatever the order of edits, except that a later edit
// of the same path wins; no edits returns baseHash itself.
// Errors: those of treeEditor.apply, worded as a write reports them:
// domain.ErrHeadChanged, behind the names of the directories on its path,
// for an edit that only adds and finds its path taken (treeEdit.Add).
// Requires: s can read every tree below baseHash on the edited paths.
//
// Time: O(E·d + T·log e) | Space: O(E·d + T), where E is len(edits), d the
// depth of their paths, T the number of entries of the trees on those paths
// and e the largest of them.
func applyTreeEdits(s storer.EncodedObjectStorer, baseHash plumbing.Hash, edits []treeEdit) (plumbing.Hash, error) {
	return treeEditor{objects: s}.apply(baseHash, edits)
}

// apply writes the tree that is baseHash (ZeroHash = empty tree) with edits
// applied and returns its hash. When the edits leave nothing at all, the
// result is the empty tree, stored.
//
// Guarantees: as applyTreeEdits; a removal of a path the base does not hold
// changes nothing.
// Errors: those of insert; one without a sentinel for two edits of which
// one goes below the path of the other, worded for a write or, with the
// reader of an integration, for a replay; those of write.
//
// Time: O(E·d + T·log e) | Space: O(E·d + T), with the variables of
// applyTreeEdits.
func (e treeEditor) apply(baseHash plumbing.Hash, edits []treeEdit) (plumbing.Hash, error) {
	if len(edits) == 0 {
		return baseHash, nil
	}
	root := &editNode{}
	for i := range edits {
		at, err := root.insert(&edits[i])
		switch {
		case err != nil:
			return plumbing.ZeroHash, err
		case at != "" && e.trees != nil:
			return plumbing.ZeroHash, fmt.Errorf("conflicting edits below %q", at)
		case at != "":
			return plumbing.ZeroHash, fmt.Errorf("conflicting tree edits at %s", at)
		}
	}
	hash, err := e.write(baseHash, root)
	if err != nil || !hash.IsZero() {
		return hash, err
	}
	return objstore.WriteTree(e.objects, &object.Tree{})
}

// insert adds edit to the tree of nodes below n, creating the directories on
// its path. conflict, when not empty, is the path where edit and an edit
// inserted before it meet as a file and a directory: the shorter of the two
// paths, which the other goes below; the edit is not inserted then.
//
// Errors: those of splitTreePath.
//
// Time: O(d) | Space: O(d), where d is the depth of edit.Path.
func (n *editNode) insert(edit *treeEdit) (conflict string, err error) {
	parts, err := splitTreePath(edit.Path)
	if err != nil {
		return "", err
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
			return strings.Join(parts[:i+1], "/"), nil
		}
		if last {
			child.leaf = edit
		}
		node = child
	}
	return "", nil
}

// splitTreePath splits a slash-separated path into its names, ignoring
// slashes at either end.
//
// Errors: one without a sentinel, which quotes p, when a name is empty, ".",
// ".." or holds a NUL byte.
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

// load returns the base tree baseHash: from the reader of an integration
// when the editor has one, from objects otherwise.
//
// Errors: those of treeReader.tree for an integration; go-git's error,
// wrapped, for a write.
//
// Time: O(n) | Space: O(n), where n is the number of entries of the tree;
// O(1) for a tree the reader holds.
func (e treeEditor) load(baseHash plumbing.Hash) (*object.Tree, error) {
	if e.trees != nil {
		return e.trees.tree(baseHash)
	}
	tree, err := object.GetTree(e.objects, baseHash)
	if err != nil {
		return nil, fmt.Errorf("load tree: %w", err)
	}
	return tree, nil
}

// write writes the tree that node makes of baseHash (ZeroHash = empty) and
// returns its hash, writing the edited subtrees first, depth first. A
// directory left without entries is not written: its hash is ZeroHash, and
// its parent drops the entry.
//
// Guarantees: a base entry an edit names is replaced: by the edit's file,
// by nothing for a removal, or by a directory built on the base entry when
// that is a directory, and on an empty tree when it is a file the editor may
// replace; but an edit that only adds (treeEdit.Add) replaces nothing, and
// fails. The entries are sorted in git's order, so the map's random order
// never changes the result.
// Errors: those of load; domain.ErrHeadChanged for an edit that only adds
// and whose path the base holds; one without a sentinel for a file in the
// way that the editor keeps; for a write each directory on the way to the
// failure prefixes its name, for a replay the error comes up as it is; the
// errors of objstore.WriteTree.
// Why the adding edit is checked here, and with the error of a stream that
// moved: the base entries are in hand in this loop, so the check costs one
// lookup in the map this pass built and reads nothing; and the write that
// meets it is told what every write is told that was built on a stream
// that is no longer what it read: build it again.
//
// Time: O(T·log e) | Space: O(T), where T is the number of entries of the
// trees below node and e the largest of them; recursion depth is the depth
// of the edits.
func (e treeEditor) write(baseHash plumbing.Hash, node *editNode) (plumbing.Hash, error) {
	var entries []object.TreeEntry
	replaced := make(map[string]object.TreeEntry, len(node.children))
	if !baseHash.IsZero() {
		base, err := e.load(baseHash)
		if err != nil {
			return plumbing.ZeroHash, err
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
			if _, held := replaced[name]; held && child.leaf.Add {
				return plumbing.ZeroHash, domain.ErrHeadChanged
			}
			if child.leaf.Mode != filemode.Empty {
				entries = append(entries, object.TreeEntry{Name: name, Mode: child.leaf.Mode, Hash: child.leaf.Hash})
			}
			continue
		}
		childBase := plumbing.ZeroHash
		if entry, ok := replaced[name]; ok {
			switch {
			case entry.Mode == filemode.Dir:
				childBase = entry.Hash
			case e.keepFiles:
				return plumbing.ZeroHash, fmt.Errorf("tree path %q is a file", name)
			}
		}
		childHash, err := e.write(childBase, child)
		if err != nil {
			if e.trees == nil {
				err = fmt.Errorf("%s: %w", name, err)
			}
			return plumbing.ZeroHash, err
		}
		if !childHash.IsZero() {
			entries = append(entries, object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: childHash})
		}
	}
	if len(entries) == 0 {
		return plumbing.ZeroHash, nil
	}

	sort.Sort(object.TreeEntrySorter(entries))
	hash, err := objstore.WriteTree(e.objects, &object.Tree{Entries: entries})
	if err == nil && e.trees != nil {
		// A tree of its own for the reader: the one written above stays on
		// the stack of a write, which has no reader and must not pay for one.
		e.trees.keep(hash, &object.Tree{Entries: entries})
	}
	return hash, err
}
