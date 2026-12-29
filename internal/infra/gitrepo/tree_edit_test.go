package gitrepo

import (
	"fmt"
	"path"
	"sort"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/storage/memory"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// legacyUpdateTree is the per-file tree rewrite PutTx used before
// applyTreeEdits (one full root-to-leaf rewrite per edited file). It is kept
// here as the reference the single-pass editor must match.
//
// It returns the id of the new root tree, every rewritten tree on the path
// written through s; a zero baseHash stands for an empty tree.
// Errors: "load tree: ..." when baseHash cannot be read; those of
// legacyUpdateTreeRecursive and writeTree.
//
// Time: O(d·e·log e) | Space: O(d·e), with d and e as in
// legacyUpdateTreeRecursive.
func legacyUpdateTree(s storer.EncodedObjectStorer, baseHash plumbing.Hash, filePath string, fileHash plumbing.Hash, mode filemode.FileMode) (plumbing.Hash, error) {
	var baseTree *object.Tree
	if !baseHash.IsZero() {
		var err error
		baseTree, err = object.GetTree(s, baseHash)
		if err != nil {
			return plumbing.ZeroHash, fmt.Errorf("load tree: %w", err)
		}
	} else {
		baseTree = &object.Tree{}
	}

	parts := strings.Split(strings.Trim(filePath, "/"), "/")
	updatedTree, err := legacyUpdateTreeRecursive(s, baseTree, parts, fileHash, mode)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	return writeTree(s, updatedTree)
}

// legacyUpdateTreeRecursive returns tree with the file at parts (one path
// component each) set to fileHash and mode; every subtree it rewrites on the
// way is written through s, the returned tree itself is not. A file where a
// directory is needed is replaced by the directory.
//
// Errors: "load tree <name>: ..." when a subtree cannot be read; those of
// writeTree.
//
// Time: O(d·e·log e) | Space: O(d·e), where d is len(parts), the depth of
// the recursion, and e the number of entries of the largest tree on the
// path (each level copies and sorts its entries).
func legacyUpdateTreeRecursive(s storer.EncodedObjectStorer, tree *object.Tree, parts []string, fileHash plumbing.Hash, mode filemode.FileMode) (*object.Tree, error) {
	if len(parts) == 0 {
		return tree, nil
	}

	name := parts[0]
	entries := make([]object.TreeEntry, 0, len(tree.Entries)+1)
	var existing *object.TreeEntry
	for _, entry := range tree.Entries {
		if entry.Name == name {
			e := entry
			existing = &e
			continue
		}
		entries = append(entries, entry)
	}

	if len(parts) == 1 {
		entries = append(entries, object.TreeEntry{Name: name, Mode: mode, Hash: fileHash})
	} else {
		var childTree *object.Tree
		if existing != nil && existing.Mode == filemode.Dir {
			var err error
			childTree, err = object.GetTree(s, existing.Hash)
			if err != nil {
				return nil, fmt.Errorf("load tree %s: %w", name, err)
			}
		} else {
			childTree = &object.Tree{}
		}

		updatedChild, err := legacyUpdateTreeRecursive(s, childTree, parts[1:], fileHash, mode)
		if err != nil {
			return nil, err
		}

		childHash, err := writeTree(s, updatedChild)
		if err != nil {
			return nil, err
		}

		entries = append(entries, object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: childHash})
	}

	sort.Sort(object.TreeEntrySorter(entries))
	return &object.Tree{Entries: entries}, nil
}

// legacyApply applies edits one after the other with legacyUpdateTree,
// starting from the tree base (zero for none), and returns the last root:
// the result the single-pass editor must reproduce. Fails the test with
// t.Fatalf when an edit fails.
//
// Time: O(k·d·e·log e) | Space: O(d·e), where k is len(edits), and d and e
// are as in legacyUpdateTreeRecursive.
func legacyApply(t *testing.T, s storer.EncodedObjectStorer, base plumbing.Hash, edits []treeEdit) plumbing.Hash {
	t.Helper()
	hash := base
	for _, edit := range edits {
		var err error
		hash, err = legacyUpdateTree(s, hash, edit.Path, edit.Hash, edit.Mode)
		if err != nil {
			t.Fatalf("legacy update %s: %v", edit.Path, err)
		}
	}
	return hash
}

// blobFor stores content as a blob through s with writeBlob and returns its
// id; it fails the test with t.Fatalf when s refuses it. content is a string
// in the tables of edits here, and the encoded bytes of a transaction in
// the synthetic repositories of index_source_stream_test.go: the type
// parameter takes both, and bytes reach writeBlob without a copy.
//
// Time: O(c) | Space: O(c), where c is len(content).
func blobFor[T string | []byte](tb testing.TB, s storer.EncodedObjectStorer, content T) plumbing.Hash {
	tb.Helper()
	hash, err := writeBlob(s, []byte(content))
	if err != nil {
		tb.Fatalf("writeBlob: %v", err)
	}
	return hash
}

// txEdits builds the four edits of one transaction, like PutTx does.
//
// They are, in PutTx's order: the transaction file txFile of the stream and
// the stream's HEAD naming it, then the state entry's current.txpb (the
// same blob) and its HEAD. The blobs are stored through s. Fails the test
// when a blob cannot be stored.
//
// Time: O(x) | Space: O(x), where x is len(payload).
func txEdits(t *testing.T, s storer.EncodedObjectStorer, layout domain.StreamLayout, collection, docID, txFile, payload string) []treeEdit {
	t.Helper()
	stream := domain.StreamPath(layout, collection, docID)
	state := domain.StatePath(layout, collection, docID)
	relTx := path.Join(domain.TxDirName, txFile)
	relState := path.Join(domain.TxDirName, domain.TxCompactFile)
	tx := blobFor(t, s, payload)
	return []treeEdit{
		{Path: path.Join(stream, relTx), Hash: tx, Mode: filemode.Regular},
		{Path: path.Join(stream, domain.StreamHeadFile), Hash: blobFor(t, s, relTx+"\n"), Mode: filemode.Regular},
		{Path: path.Join(state, relState), Hash: tx, Mode: filemode.Regular},
		{Path: path.Join(state, domain.StreamHeadFile), Hash: blobFor(t, s, relState+"\n"), Mode: filemode.Regular},
	}
}

// TestApplyTreeEditsMatchesLegacyAlgorithm checks the single-pass tree
// editor against the per-file rewrite it replaced, in both layouts and for
// every shape a write takes (a first write, a sibling, a new collection, an
// append, an amend over the same file, a file replaced by a directory,
// names whose git order differs between files and directories): both
// give the same root tree at every step. The root tree is part of every
// commit: a difference would change what LedgerDB writes.
func TestApplyTreeEditsMatchesLegacyAlgorithm(t *testing.T) {
	t.Parallel()
	for _, layout := range []domain.StreamLayout{domain.StreamLayoutFlat, domain.StreamLayoutSharded} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()
			s := memory.NewStorage()
			legacy, single := plumbing.ZeroHash, plumbing.ZeroHash
			apply := func(step string, edits []treeEdit) {
				t.Helper()
				legacy = legacyApply(t, s, legacy, edits)
				var err error
				single, err = applyTreeEdits(s, single, edits)
				if err != nil {
					t.Fatalf("%s: applyTreeEdits: %v", step, err)
				}
				if single != legacy {
					t.Fatalf("%s: single-pass tree %s != legacy tree %s", step, single, legacy)
				}
			}

			// First write into an empty repository.
			apply("first", txEdits(t, s, layout, "users", "alice", "1_put.txpb", "a1"))
			// Second document in the same collection (shared ancestors).
			apply("sibling", txEdits(t, s, layout, "users", "bob", "2_put.txpb", "b1"))
			// Another collection.
			apply("collection", txEdits(t, s, layout, "orders", "o-1", "3_put.txpb", "o1"))
			// Appending to an existing stream (adds a tx file, rewrites HEAD
			// and replaces the state blob).
			apply("append", txEdits(t, s, layout, "users", "alice", "4_patch.txpb", "a2"))
			// Amend style: the same tx file name is overwritten.
			apply("amend", txEdits(t, s, layout, "users", "bob", domain.TxCompactFile, "b2"))
			apply("amend-again", txEdits(t, s, layout, "users", "bob", domain.TxCompactFile, "b3"))
			// A file standing where a directory is needed is replaced.
			apply("file-to-dir", []treeEdit{{Path: "documents/blocker", Hash: blobFor(t, s, "x"), Mode: filemode.Regular}})
			apply("dir-over-file", []treeEdit{{Path: "documents/blocker/child", Hash: blobFor(t, s, "y"), Mode: filemode.Regular}})
			// Names whose order differs between files and directories
			// ("a.b" sorts before "a/" but after "a" as a file).
			apply("sort-order", []treeEdit{
				{Path: "documents/users/a.b", Hash: blobFor(t, s, "f"), Mode: filemode.Regular},
				{Path: "documents/users/a/x", Hash: blobFor(t, s, "g"), Mode: filemode.Regular},
				{Path: "documents/users/a-c", Hash: blobFor(t, s, "h"), Mode: filemode.Regular},
			})
		})
	}
}

// TestApplyTreeEditsWritesEachTreeOnce checks that the single-pass editor
// writes each tree on the edited paths once: 13 trees for the four edits of
// a sharded write, fewer than the per-file rewrite, which writes the shared
// ancestors again for every file. Fewer tree objects per write is the point
// of the editor.
func TestApplyTreeEditsWritesEachTreeOnce(t *testing.T) {
	t.Parallel()
	s := memory.NewStorage()
	edits := txEdits(t, s, domain.StreamLayoutSharded, "users", "alice", "1_put.txpb", "payload")
	counter := &countingStorer{EncodedObjectStorer: s}
	if _, err := applyTreeEdits(counter, plumbing.ZeroHash, edits); err != nil {
		t.Fatalf("applyTreeEdits: %v", err)
	}
	// root + documents/users/<aa>/<bb>/DOC_<hash>/tx (6) + state/users/<aa>/<bb>/DOC_<hash>/tx (6)
	if counter.trees != 13 {
		t.Fatalf("expected 13 tree writes, got %d", counter.trees)
	}
	legacyCounter := &countingStorer{EncodedObjectStorer: s}
	legacyApply(t, legacyCounter, plumbing.ZeroHash, edits)
	if legacyCounter.trees <= counter.trees {
		t.Fatalf("legacy wrote %d trees, expected more than %d", legacyCounter.trees, counter.trees)
	}
}

// TestApplyTreeEditsRejectsInvalidEdits checks that applyTreeEdits refuses
// edits that would make an invalid or ambiguous tree: an empty path
// component, a "..", and one path used as both a file and a directory in
// one batch, in either order. git fsck rejects trees with such entries.
func TestApplyTreeEditsRejectsInvalidEdits(t *testing.T) {
	t.Parallel()
	s := memory.NewStorage()
	blob := blobFor(t, s, "x")
	cases := map[string][]treeEdit{
		"empty component": {{Path: "documents//x", Hash: blob, Mode: filemode.Regular}},
		"dot dot":         {{Path: "documents/../x", Hash: blob, Mode: filemode.Regular}},
		"file then dir": {
			{Path: "a/b", Hash: blob, Mode: filemode.Regular},
			{Path: "a/b/c", Hash: blob, Mode: filemode.Regular},
		},
		"dir then file": {
			{Path: "a/b/c", Hash: blob, Mode: filemode.Regular},
			{Path: "a/b", Hash: blob, Mode: filemode.Regular},
		},
	}
	for name, edits := range cases {
		if _, err := applyTreeEdits(s, plumbing.ZeroHash, edits); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

// countingStorer is an object storer that counts the trees written through
// it, to measure how many an editor writes; every other method is the
// wrapped storer's. Not safe for concurrent use.
type countingStorer struct {
	storer.EncodedObjectStorer
	trees int
}

// SetEncodedObject counts obj when it is a tree, and stores it.
//
// Time: O(1) | Space: O(1), on top of the wrapped storer's write.
func (c *countingStorer) SetEncodedObject(obj plumbing.EncodedObject) (plumbing.Hash, error) {
	if obj.Type() == plumbing.TreeObject {
		c.trees++
	}
	return c.EncodedObjectStorer.SetEncodedObject(obj)
}
