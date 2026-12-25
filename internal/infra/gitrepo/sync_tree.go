package gitrepo

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"path"
	"slices"
	"sort"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// ---------------------------------------------------------------------------
// Tree reading

// treeReader reads the trees, entries and files of the commits a replay
// compares, and decodes each tree once per integration: replay reads the
// same directories for every commit and every conflict check.
//
// Invariants: trees maps a tree hash to its decoded tree; a decoded tree is
// never modified.
// Concurrency: not safe for concurrent use; owned by one integration, which
// holds the handle the storer belongs to.
// Why no context: each call reads a few objects of the local repository; the
// replay checks the context between commits.
type treeReader struct {
	storer storer.EncodedObjectStorer
	trees  map[plumbing.Hash]*object.Tree
}

// newTreeReader returns a reader of the objects of s with an empty cache.
//
// Time: O(1) | Space: O(1).
func newTreeReader(s storer.EncodedObjectStorer) *treeReader {
	return &treeReader{storer: s, trees: make(map[plumbing.Hash]*object.Tree)}
}

// tree returns the tree named hash, decoded on its first read. The zero hash
// is an empty tree: the parent tree of a commit without parent, and a
// directory one side lacks.
//
// Errors: "read tree <hash>: ..." wrapping go-git's error.
//
// Time: O(n) on the first read of a tree, O(1) after | Space: O(n), where n
// is the number of entries of the tree.
func (r *treeReader) tree(hash plumbing.Hash) (*object.Tree, error) {
	if hash.IsZero() {
		return &object.Tree{}, nil
	}
	if tree, ok := r.trees[hash]; ok {
		return tree, nil
	}
	tree, err := object.GetTree(r.storer, hash)
	if err != nil {
		return nil, fmt.Errorf("read tree %s: %w", hash, err)
	}
	r.trees[hash] = tree
	return tree, nil
}

// findEntry returns the first entry of tree called name.
//
// Why not a binary search: git sorts a directory's name as if it ended in
// "/", so the position of a name depends on its mode, and a tree another
// tool wrote may not be sorted at all; a scan needs no order.
//
// Time: O(n) | Space: O(1), where n is the number of entries of the tree.
func findEntry(tree *object.Tree, name string) (object.TreeEntry, bool) {
	for _, entry := range tree.Entries {
		if entry.Name == name {
			return entry, true
		}
	}
	return object.TreeEntry{}, false
}

// entry returns the entry at the slash-separated path p below the tree root.
// ok is false when a component is missing, or one before the last is not a
// directory.
//
// Errors: those of tree.
//
// Time: O(s) | Space: O(c), where s is the entries of the directories along
// p and c the number of components of p.
func (r *treeReader) entry(root plumbing.Hash, p string) (object.TreeEntry, bool, error) {
	current := root
	parts := strings.Split(p, "/")
	for i, name := range parts {
		tree, err := r.tree(current)
		if err != nil {
			return object.TreeEntry{}, false, err
		}
		entry, ok := findEntry(tree, name)
		if !ok {
			return object.TreeEntry{}, false, nil
		}
		if i == len(parts)-1 {
			return entry, true, nil
		}
		if entry.Mode != filemode.Dir {
			return object.TreeEntry{}, false, nil
		}
		current = entry.Hash
	}
	return object.TreeEntry{}, false, nil
}

// version returns the entries the paths of unit have in the tree root.
//
// Errors: those of entry.
//
// Time: O(s) | Space: O(1), where s is the entries of the directories along
// the unit's paths.
func (r *treeReader) version(root plumbing.Hash, unit syncUnit) (unitVersion, error) {
	paths := unit.paths()
	version := make(unitVersion, len(paths))
	for i, p := range paths {
		entry, ok, err := r.entry(root, p)
		if err != nil {
			return nil, err
		}
		if ok {
			version[i] = versionEntry{present: true, mode: entry.Mode, hash: entry.Hash}
		}
	}
	return version, nil
}

// file returns the content of the blob at the path p below root. ok is false
// when there is no file there: nothing, or a directory.
//
// Errors: those of entry; "read <path>: ..." wrapping go-git's error when
// the blob cannot be read.
//
// Time: O(s + b) | Space: O(b), where s is the entries of the directories
// along p and b the size of the blob.
func (r *treeReader) file(root plumbing.Hash, p string) ([]byte, bool, error) {
	entry, ok, err := r.entry(root, p)
	if err != nil || !ok || entry.Mode == filemode.Dir {
		return nil, false, err
	}
	blob, err := object.GetBlob(r.storer, entry.Hash)
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", p, err)
	}
	reader, err := blob.Reader()
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", p, err)
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", p, err)
	}
	return data, true, nil
}

// streamTx is a decoded stream head transaction.
type streamTx struct {
	// hash is the hexadecimal SHA-256 of the transaction's bytes: the value
	// the ParentHash of the next transaction of the stream holds.
	hash string
	tx   domain.Transaction
}

// headTx reads the transaction HEAD names in the stream directory streamDir
// below root. ok is false when there is no HEAD, or an empty one.
//
// Errors: those of file; "stream tx missing at <path>" when HEAD names a
// file that does not exist; "decode <path>: ..." wrapping the TxV3
// decoder's error.
//
// Time: O(s + x) | Space: O(x), where s is the entries of the directories
// along the stream's path and x the size of the transaction.
func (r *treeReader) headTx(root plumbing.Hash, streamDir string) (streamTx, bool, error) {
	head, ok, err := r.file(root, streamDir+"/"+domain.StreamHeadFile)
	if err != nil || !ok {
		return streamTx{}, false, err
	}
	rel := strings.TrimSpace(string(head))
	if rel == "" {
		return streamTx{}, false, nil
	}
	txPath := path.Join(streamDir, rel)
	data, ok, err := r.file(root, txPath)
	if err != nil {
		return streamTx{}, false, err
	}
	if !ok {
		return streamTx{}, false, fmt.Errorf("stream tx missing at %s", txPath)
	}
	tx, err := txv3.Decode(data)
	if err != nil {
		return streamTx{}, false, fmt.Errorf("decode %s: %w", txPath, err)
	}
	sum := sha256.Sum256(data)
	return streamTx{hash: hex.EncodeToString(sum[:]), tx: tx}, true, nil
}

// anyHeadTx decodes the state head, or else the stream head, of the document
// at key below root, to name a conflict. Any failure counts as no head.
//
// Time: O(s + x) | Space: O(x), as headTx.
func (r *treeReader) anyHeadTx(root plumbing.Hash, key string) (domain.Transaction, bool) {
	for _, dir := range [...]string{domain.StateRoot + "/" + key, domain.DocumentsRoot + "/" + key} {
		if head, ok, err := r.headTx(root, dir); err == nil && ok {
			return head.tx, true
		}
	}
	return domain.Transaction{}, false
}

// docState is the final state of a document in one tree.
//
// Invariants: when present is false nothing else is set (the tree has no
// such document); a deleted document has no snapshot; tx is the transaction
// the state was read from.
type docState struct {
	present  bool
	deleted  bool
	snapshot []byte
	tx       domain.Transaction
}

// sameContent reports whether d and other hold the same document: both
// present and deleted, or both present and live with the same snapshot
// bytes. Canonical JSON gives equal documents equal bytes.
//
// Time: O(x) | Space: O(1), where x is the size of the snapshots.
func (d docState) sameContent(other docState) bool {
	if !d.present || !other.present || d.deleted != other.deleted {
		return false
	}
	return d.deleted || bytes.Equal(d.snapshot, other.snapshot)
}

// finalDocState reads the latest state of the document at key below root:
// the state/ entry (it always holds a materialized snapshot), or else the
// stream head when that transaction is self-contained. The zero state means
// the tree has no such document.
//
// Errors: those of headTx; errStateUnavailable, wrapped (newDocState), when
// the head found needs patches replayed.
//
// Time: O(s + x) | Space: O(x), as headTx.
func (r *treeReader) finalDocState(root plumbing.Hash, key string) (docState, error) {
	for _, dir := range [...]string{domain.StateRoot + "/" + key, domain.DocumentsRoot + "/" + key} {
		head, ok, err := r.headTx(root, dir)
		if err != nil {
			return docState{}, err
		}
		if ok {
			return newDocState(head.tx)
		}
	}
	return docState{}, nil
}

// newDocState returns the state a head transaction leaves: deleted for a
// delete, its snapshot for a put or a merge that carries one.
//
// Errors: errStateUnavailable, wrapped with "<collection>/<doc id>", for a
// patch, and for a put or a merge without snapshot.
//
// Time: O(1) | Space: O(1): the snapshot is shared, not copied.
func newDocState(tx domain.Transaction) (docState, error) {
	switch tx.Op {
	case domain.TxOpDelete:
		return docState{present: true, deleted: true, tx: tx}, nil
	case domain.TxOpPut, domain.TxOpMerge:
		if len(tx.Snapshot) > 0 {
			return docState{present: true, snapshot: tx.Snapshot, tx: tx}, nil
		}
	}
	return docState{}, fmt.Errorf("%w: %s/%s", errStateUnavailable, tx.Collection, tx.DocID)
}

// changedUnits lists the units that differ between the trees from and to,
// each once, in path order (diffDir).
//
// Errors: those of tree.
//
// Time: O(s·log s) | Space: O(s), where s is the entries of the directories
// whose hashes differ between the two trees.
func (r *treeReader) changedUnits(from, to plumbing.Hash) ([]syncUnit, error) {
	c := unitCollector{seen: make(map[string]struct{})}
	if err := r.diffDir(&c, "", "", from, to); err != nil {
		return nil, err
	}
	return c.units, nil
}

// unitCollector gathers the units diffDir finds, each once: a stream changed
// under both documents/ and state/ is one unit.
//
// Invariants: seen holds the keys of units.
type unitCollector struct {
	units []syncUnit
	seen  map[string]struct{}
}

// add records unit unless a unit with its key is already there.
//
// Time: O(1) | Space: O(1) amortized.
func (c *unitCollector) add(unit syncUnit) {
	if _, ok := c.seen[unit.key]; ok {
		return
	}
	c.seen[unit.key] = struct{}{}
	c.units = append(c.units, unit)
}

// diffDir adds to c the units that differ between the directories from and
// to, found at dir, recursively. root is "" at the top of the tree, and
// documents or state below them. At the top, only documents/ and state/ are
// descended into, and any other entry that differs is a foreign unit. Below
// them, a DOC_ entry is a stream unit keyed relative to root, a directory is
// descended into, and a file that differs is a foreign unit.
//
// Errors: those of tree.
// Concurrency: as treeReader.
// Why only differing hashes: a subtree with the same hash on both sides is
// the same content, whatever its size.
//
// Time: O(s·log s) | Space: O(s), where s is the entries of the directories
// visited, the ones whose hashes differ; the recursion is as deep as the
// layout.
func (r *treeReader) diffDir(c *unitCollector, root, dir string, from, to plumbing.Hash) error {
	if from == to {
		return nil
	}
	fromTree, err := r.tree(from)
	if err != nil {
		return err
	}
	toTree, err := r.tree(to)
	if err != nil {
		return err
	}
	for _, p := range pairEntries(fromTree, toTree) {
		a, b := p.entry[0], p.entry[1]
		if p.ok[0] && p.ok[1] && a.Hash == b.Hash && a.Mode == b.Mode {
			continue
		}
		full := path.Join(dir, p.name)
		// Neither side holds a file under the name: a directory to descend.
		recurse := (!p.ok[0] || a.Mode == filemode.Dir) && (!p.ok[1] || b.Mode == filemode.Dir)
		switch {
		case root == "" && recurse && (p.name == domain.DocumentsRoot || p.name == domain.StateRoot):
			err = r.diffDir(c, p.name, full, a.Hash, b.Hash)
		case root == "":
			c.add(syncUnit{key: full, foreign: true})
		case strings.HasPrefix(p.name, domain.StreamDirPrefix):
			c.add(syncUnit{key: strings.TrimPrefix(full, root+"/")})
		case recurse:
			err = r.diffDir(c, root, full, a.Hash, b.Hash)
		default:
			c.add(syncUnit{key: full, foreign: true})
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// entryPair is the entry one name has in each of the two trees diffDir
// compares: index 0 is the tree it compares from, index 1 the tree it
// compares to.
//
// Invariants: ok[i] is false, and entry[i] the zero entry (zero hash), when
// tree i has no entry of that name.
type entryPair struct {
	name  string
	entry [2]object.TreeEntry
	ok    [2]bool
}

// pairEntries pairs the entries of the trees from and to by name, sorted by
// name, one pair per name either tree has. A name a malformed tree holds
// twice keeps its first entry, as findEntry would.
//
// Why a map: diffDir visits every name of a directory that changed, and a
// flat collection directory holds every document of the collection; one pass
// over each tree keeps that O(n·log n), where a scan of both trees per name
// (findEntry) would be quadratic.
//
// Time: O(n·log n) | Space: O(n), where n is the number of entries of both
// trees.
func pairEntries(from, to *object.Tree) []entryPair {
	n := len(from.Entries) + len(to.Entries)
	index := make(map[string]int, n)
	pairs := make([]entryPair, 0, n)
	for side, tree := range [...]*object.Tree{from, to} {
		for _, e := range tree.Entries {
			i, ok := index[e.Name]
			if !ok {
				i = len(pairs)
				index[e.Name] = i
				pairs = append(pairs, entryPair{name: e.Name})
			}
			if p := &pairs[i]; !p.ok[side] {
				p.entry[side], p.ok[side] = e, true
			}
		}
	}
	slices.SortFunc(pairs, func(x, y entryPair) int { return strings.Compare(x.name, y.name) })
	return pairs
}

// ---------------------------------------------------------------------------
// Tree writing

// pathEdit sets (entry != nil) or removes (entry == nil) one tree path. Only
// the entry's Mode and Hash are used: its name is the path's last component.
type pathEdit struct {
	path  string
	entry *object.TreeEntry
}

// pathEditNode is a directory, or the target of an edit, in the trie
// treeWriter.apply builds from the paths of the edits. A node with both an
// edit and children is the error rewrite reports.
type pathEditNode struct {
	children map[string]*pathEditNode
	edit     *pathEdit
}

// treeWriter applies path edits to a tree, rewriting every touched tree
// exactly once, and records each object it stores in *written for the flush
// before main moves (syncLooseObjects).
//
// Concurrency: not safe for concurrent use; owned by one integration, like
// its treeReader.
type treeWriter struct {
	trees   *treeReader
	storer  storer.EncodedObjectStorer
	written *[]plumbing.Hash
}

// apply writes the tree that is base with edits applied and returns its
// hash. A directory left empty is removed; when nothing is left at all, the
// result is the empty tree.
//
// Errors: "invalid tree path <path>" for an edit path with an empty, "." or
// ".." component; those of rewrite and storeTree.
//
// Time: O(e·c + s·log s) | Space: O(e·c + s), where e is the number of
// edits, c the components of an edit path and s the entries of the
// directories along the edited paths.
func (w treeWriter) apply(base plumbing.Hash, edits []pathEdit) (plumbing.Hash, error) {
	root := &pathEditNode{children: make(map[string]*pathEditNode)}
	for i := range edits {
		node := root
		for _, part := range strings.Split(strings.Trim(edits[i].path, "/"), "/") {
			if part == "" || part == "." || part == ".." {
				return plumbing.ZeroHash, fmt.Errorf("invalid tree path %q", edits[i].path)
			}
			child := node.children[part]
			if child == nil {
				child = &pathEditNode{children: make(map[string]*pathEditNode)}
				node.children[part] = child
			}
			node = child
		}
		node.edit = &edits[i]
	}
	hash, empty, err := w.rewrite(base, root)
	if err != nil || !empty {
		return hash, err
	}
	return w.storeTree(nil)
}

// rewrite writes the directory base with the edits below node applied, and
// returns its hash; empty reports a directory left without entries, which is
// not written.
//
// Errors: "conflicting edits below <path>" when an edit sets or removes a
// path other edits go below; "tree path <name> is a file" when edits go
// below a file; those of reading and storing trees.
//
// Time: O(s·log s) | Space: O(s), where s is the entries of the directories
// along the edited paths below node; the recursion is as deep as the
// longest path.
func (w treeWriter) rewrite(base plumbing.Hash, node *pathEditNode) (plumbing.Hash, bool, error) {
	tree, err := w.trees.tree(base)
	if err != nil {
		return plumbing.ZeroHash, false, err
	}
	entries := make(map[string]object.TreeEntry, len(tree.Entries)+len(node.children))
	for _, entry := range tree.Entries {
		entries[entry.Name] = entry
	}
	for name, child := range node.children {
		if child.edit != nil {
			if len(child.children) > 0 {
				return plumbing.ZeroHash, false, fmt.Errorf("conflicting edits below %q", child.edit.path)
			}
			if child.edit.entry == nil {
				delete(entries, name)
			} else {
				entries[name] = object.TreeEntry{Name: name, Mode: child.edit.entry.Mode, Hash: child.edit.entry.Hash}
			}
			continue
		}
		var sub plumbing.Hash
		if existing, ok := entries[name]; ok {
			if existing.Mode != filemode.Dir {
				return plumbing.ZeroHash, false, fmt.Errorf("tree path %q is a file", name)
			}
			sub = existing.Hash
		}
		hash, empty, err := w.rewrite(sub, child)
		if err != nil {
			return plumbing.ZeroHash, false, err
		}
		if empty {
			delete(entries, name)
		} else {
			entries[name] = object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: hash}
		}
	}
	if len(entries) == 0 {
		return plumbing.ZeroHash, true, nil
	}
	list := make([]object.TreeEntry, 0, len(entries))
	for _, entry := range entries {
		list = append(list, entry)
	}
	hash, err := w.storeTree(list)
	return hash, false, err
}

// storeTree sorts entries in git's order and stores them as a tree.
//
// Errors: "encode tree: ..." wrapping go-git's error; those of store.
//
// Time: O(n·log n) | Space: O(n), where n is len(entries).
func (w treeWriter) storeTree(entries []object.TreeEntry) (plumbing.Hash, error) {
	sort.Sort(object.TreeEntrySorter(entries))
	obj := w.storer.NewEncodedObject()
	if err := (&object.Tree{Entries: entries}).Encode(obj); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("encode tree: %w", err)
	}
	return w.store(obj)
}

// storeBlob stores data as a blob.
//
// Errors: "write blob: ..." wrapping go-git's error; those of store.
//
// Time: O(b) | Space: O(b), where b is len(data).
func (w treeWriter) storeBlob(data []byte) (plumbing.Hash, error) {
	obj := w.storer.NewEncodedObject()
	obj.SetType(plumbing.BlobObject)
	writer, err := obj.Writer()
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	if _, err := writer.Write(data); err != nil {
		_ = writer.Close()
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	if err := writer.Close(); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write blob: %w", err)
	}
	return w.store(obj)
}

// store writes obj into the repository and records its hash in *w.written.
//
// Errors: "write object: ..." wrapping go-git's error.
//
// Time: O(b) | Space: O(1), where b is the size of the object, which go-git
// compresses into a loose object file.
func (w treeWriter) store(obj plumbing.EncodedObject) (plumbing.Hash, error) {
	hash, err := w.storer.SetEncodedObject(obj)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write object: %w", err)
	}
	*w.written = append(*w.written, hash)
	return hash, nil
}
