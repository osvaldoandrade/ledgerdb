package gitrepo

import (
	"fmt"
	"path"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/storage/memory"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// legacyUpdateTree is the per-file tree rewrite PutTx used before
// applyTreeEdits (one full root-to-leaf rewrite per edited file). It is kept
// here as the reference the single-pass editor must match.
//
// It returns the id of the new root tree, every rewritten tree on the path
// written through s; a zero baseHash stands for an empty tree.
// Errors: "load tree: ..." when baseHash cannot be read; those of
// legacyUpdateTreeRecursive and objstore.WriteTree.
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
	return objstore.WriteTree(s, updatedTree)
}

// legacyUpdateTreeRecursive returns tree with the file at parts (one path
// component each) set to fileHash and mode; every subtree it rewrites on the
// way is written through s, the returned tree itself is not. A file where a
// directory is needed is replaced by the directory.
//
// Errors: "load tree <name>: ..." when a subtree cannot be read; those of
// objstore.WriteTree.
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

		childHash, err := objstore.WriteTree(s, updatedChild)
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

// blobFor stores content as a blob through s with objstore.WriteBlob and returns its
// id; it fails the test with t.Fatalf when s refuses it. content is a string
// in the tables of edits here, and the encoded bytes of a transaction in
// the synthetic repositories of index_source_stream_test.go: the type
// parameter takes both, and bytes reach objstore.WriteBlob without a copy.
//
// Time: O(c) | Space: O(c), where c is len(content).
func blobFor[T string | []byte](tb testing.TB, s storer.EncodedObjectStorer, content T) plumbing.Hash {
	tb.Helper()
	hash, err := objstore.WriteBlob(s, []byte(content))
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

// treeListing returns the files of the tree hash as "<path> <content>"
// lines, sorted by path, read through s; a test compares two trees, or a
// tree and what it must hold, by it.
//
// Time: O(T) | Space: O(T), where T is the size of the tree and its blobs.
func treeListing(t *testing.T, s storer.EncodedObjectStorer, hash plumbing.Hash) []string {
	t.Helper()
	tree, err := object.GetTree(s, hash)
	if err != nil {
		t.Fatalf("read tree %s: %v", hash, err)
	}
	var lines []string
	for _, entry := range tree.Entries {
		if entry.Mode == filemode.Dir {
			for _, line := range treeListing(t, s, entry.Hash) {
				lines = append(lines, entry.Name+"/"+line)
			}
			continue
		}
		blob, err := object.GetBlob(s, entry.Hash)
		if err != nil {
			t.Fatalf("read blob %s: %v", entry.Name, err)
		}
		reader, err := blob.Reader()
		if err != nil {
			t.Fatal(err)
		}
		content := make([]byte, blob.Size)
		if _, err := reader.Read(content); err != nil && blob.Size > 0 {
			t.Fatal(err)
		}
		_ = reader.Close()
		lines = append(lines, entry.Name+" "+string(content))
	}
	sort.Strings(lines)
	return lines
}

// TestTreeEditorRemovesAndKeepsItsPolicy checks what the one tree editor
// does beyond placing the files of a write, for the sync that shares it: an
// edit without mode removes its path, with every directory the removal
// leaves empty, and the empty tree stands for a tree with nothing left; a
// file standing where an edit needs a directory is replaced for a write and
// refused for a replay, which must not destroy a file of origin's; and the
// editor of a replay reads its base trees from the reader of the
// integration, hands it the trees it writes, and records them.
func TestTreeEditorRemovesAndKeepsItsPolicy(t *testing.T) {
	t.Parallel()
	s := memory.NewStorage()
	file := func(path, content string) treeEdit {
		return treeEdit{Path: path, Hash: blobFor(t, s, content), Mode: filemode.Regular}
	}
	base, err := applyTreeEdits(s, plumbing.ZeroHash, []treeEdit{
		file("documents/users/DOC_a/HEAD", "a"),
		file("documents/users/DOC_a/tx/1.txpb", "a1"),
		file("documents/users/DOC_b/HEAD", "b"),
		file("state/users/DOC_a/HEAD", "sa"),
		file("NOTES.txt", "notes"),
	})
	if err != nil {
		t.Fatal(err)
	}
	const emptyTree = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	replay := func() (treeEditor, *recorder, *treeReader) {
		wrote := &recorder{EncodedObjectStorer: s}
		trees := newTreeReader(s)
		return treeEditor{objects: wrote, trees: trees, keepFiles: true}, wrote, trees
	}

	cases := []struct {
		name  string
		edits []treeEdit
		want  []string
	}{
		{
			name:  "a directory is removed whole, and the directories it leaves empty with it",
			edits: []treeEdit{{Path: "state/users/DOC_a"}},
			want:  []string{"NOTES.txt notes", "documents/users/DOC_a/HEAD a", "documents/users/DOC_a/tx/1.txpb a1", "documents/users/DOC_b/HEAD b"},
		},
		{
			name:  "a file is removed and its siblings stay",
			edits: []treeEdit{{Path: "documents/users/DOC_a/tx/1.txpb"}, {Path: "NOTES.txt"}},
			want:  []string{"documents/users/DOC_a/HEAD a", "documents/users/DOC_b/HEAD b", "state/users/DOC_a/HEAD sa"},
		},
		{
			name:  "a path the tree does not hold is removed for nothing",
			edits: []treeEdit{{Path: "documents/orders/DOC_z"}, {Path: "missing.txt"}},
			want:  []string{"NOTES.txt notes", "documents/users/DOC_a/HEAD a", "documents/users/DOC_a/tx/1.txpb a1", "documents/users/DOC_b/HEAD b", "state/users/DOC_a/HEAD sa"},
		},
		{
			name:  "set and remove in one pass",
			edits: []treeEdit{{Path: "documents/users/DOC_b"}, file("documents/users/DOC_c/HEAD", "c"), file("NOTES.txt", "new")},
			want:  []string{"NOTES.txt new", "documents/users/DOC_a/HEAD a", "documents/users/DOC_a/tx/1.txpb a1", "documents/users/DOC_c/HEAD c", "state/users/DOC_a/HEAD sa"},
		},
		{
			name:  "everything removed: the empty tree",
			edits: []treeEdit{{Path: "documents"}, {Path: "state"}, {Path: "NOTES.txt"}},
			want:  nil,
		},
	}
	for _, tc := range cases {
		// Both users of the editor give the same tree.
		write, err := applyTreeEdits(s, base, tc.edits)
		if err != nil {
			t.Fatalf("%s: as a write: %v", tc.name, err)
		}
		editor, wrote, trees := replay()
		got, err := editor.apply(base, tc.edits)
		if err != nil || got != write {
			t.Fatalf("%s: as a replay: %s, %v; a write gives %s", tc.name, got, err, write)
		}
		if listing := treeListing(t, s, got); !slices.Equal(listing, tc.want) {
			t.Errorf("%s: tree = %q\n want %q", tc.name, listing, tc.want)
		}
		if tc.want == nil && got.String() != emptyTree {
			t.Errorf("%s: an empty result is %s, want git's empty tree %s", tc.name, got, emptyTree)
		}
		// The replay recorded every tree it stored, and its reader holds the
		// root without reading it back.
		if got != base && (len(wrote.written) == 0 || wrote.written[len(wrote.written)-1] != got) {
			t.Errorf("%s: the root %s is not the last object recorded (%v)", tc.name, got, wrote.written)
		}
		if _, cached := trees.trees[got]; got != base && tc.want != nil && !cached {
			t.Errorf("%s: the reader does not hold the root the editor wrote", tc.name)
		}
	}

	// A file standing where a directory is needed.
	inTheWay := []treeEdit{file("NOTES.txt/inside", "x")}
	replaced, err := applyTreeEdits(s, base, inTheWay)
	if err != nil || !slices.Contains(treeListing(t, s, replaced), "NOTES.txt/inside x") {
		t.Fatalf("a write over a file in the way: %v, %v; want the file replaced by the directory", treeListing(t, s, replaced), err)
	}
	editor, wrote, _ := replay()
	if _, err := editor.apply(base, inTheWay); err == nil || err.Error() != `tree path "NOTES.txt" is a file` {
		t.Fatalf("a replay over a file in the way: %v; want it refused", err)
	}
	if len(wrote.written) != 0 {
		t.Fatalf("a refused edit stored %v", wrote.written)
	}

	// Two edits of which one goes below the other: each user words it as it
	// always did, before any tree is read.
	below := []treeEdit{file("state/users", "x"), file("state/users/DOC_a/HEAD", "y")}
	if _, err := applyTreeEdits(s, base, below); err == nil || err.Error() != "conflicting tree edits at state/users" {
		t.Fatalf("conflicting edits of a write: %v", err)
	}
	if _, err := editor.apply(base, below); err == nil || err.Error() != `conflicting edits below "state/users"` {
		t.Fatalf("conflicting edits of a replay: %v", err)
	}
	if _, err := editor.apply(base, []treeEdit{{Path: "a/../b"}}); err == nil || err.Error() != `invalid tree path "a/../b"` {
		t.Fatalf("an invalid path of a replay: %v", err)
	}

	// A base tree that cannot be read: a write names the directories on the
	// way, a replay the tree.
	gone := plumbing.NewHash("1111111111111111111111111111111111111111")
	broken, err := objstore.WriteTree(s, &object.Tree{Entries: []object.TreeEntry{{Name: "documents", Mode: filemode.Dir, Hash: gone}}})
	if err != nil {
		t.Fatal(err)
	}
	edit := []treeEdit{file("documents/users/DOC_a/HEAD", "a")}
	if _, err := applyTreeEdits(s, broken, edit); err == nil || err.Error() != "documents: load tree: object not found" {
		t.Fatalf("a write over a tree that does not read: %v", err)
	}
	if _, err := editor.apply(broken, edit); err == nil || err.Error() != "read tree "+gone.String()+": object not found" {
		t.Fatalf("a replay over a tree that does not read: %v", err)
	}
}
