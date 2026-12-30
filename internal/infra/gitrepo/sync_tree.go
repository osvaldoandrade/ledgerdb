package gitrepo

import (
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// ---------------------------------------------------------------------------
// Tree reading

// maxCachedTreeEntries bounds the decoded trees a treeReader keeps, counted
// in entries: about 8 MiB of trees. A replay of many commits over a flat
// collection reads a new version of the collection's directory for every
// commit, each as large as the collection; without a bound the cache held
// all of them until the integration ended.
const maxCachedTreeEntries = 1 << 16

// treeReader reads the trees, entries and files of the commits a replay
// compares, and decodes each tree once while it stays in its cache: a
// replay reads the same directories for every commit and every conflict
// check.
//
// Invariants: trees maps a tree hash to its decoded tree, and entries is the
// sum of their entry counts, at most maxCachedTreeEntries unless one tree
// alone is larger; a decoded tree is never modified.
// Concurrency: not safe for concurrent use; owned by one integration, which
// holds the handle the storer belongs to.
// Why no context: each call reads a few objects of the local repository; the
// replay checks the context between commits.
type treeReader struct {
	storer  storer.EncodedObjectStorer
	trees   map[plumbing.Hash]*object.Tree
	entries int
	// none is the tree the zero hash stands for, shared by every read of it.
	none object.Tree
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
// Time: O(n) on the first read of a tree, O(1) while it is cached | Space:
// O(n), where n is the number of entries of the tree.
func (r *treeReader) tree(hash plumbing.Hash) (*object.Tree, error) {
	if hash.IsZero() {
		return &r.none, nil
	}
	if tree, ok := r.trees[hash]; ok {
		return tree, nil
	}
	tree, err := object.GetTree(r.storer, hash)
	if err != nil {
		return nil, fmt.Errorf("read tree %s: %w", hash, err)
	}
	r.keep(hash, tree)
	return tree, nil
}

// keep caches tree, the decoded tree named hash. When the cache would pass
// maxCachedTreeEntries it is emptied first: the trees of the commits already
// replayed are the bulk of it, and the few still needed are decoded again.
//
// Requires: tree's entries are those of the stored tree, in its order, and
// are not modified afterwards.
// Why everything goes: which trees the next commit reads is not known, an
// order of use would cost a list per read, and a full cache means thousands
// of trees were read since it was last emptied.
//
// Time: O(1) amortized | Space: O(1) beyond the tree.
func (r *treeReader) keep(hash plumbing.Hash, tree *object.Tree) {
	if _, ok := r.trees[hash]; ok {
		return
	}
	if r.entries+len(tree.Entries) > maxCachedTreeEntries {
		clear(r.trees)
		r.entries = 0
	}
	r.trees[hash] = tree
	r.entries += len(tree.Entries)
}

// findEntry returns the first entry of tree called name.
//
// Why not a binary search: git sorts a directory's name as if it ended in
// "/", so the position of a name depends on its mode, and a tree another
// tool wrote may not be sorted at all; a scan needs no order.
// Why not childEntry, the lookup of the scans: that one asks go-git, which
// searches a sorted tree and stops early in one that is not, so it misses
// an entry out of its place; and it allocates for each lookup, where a
// replay looks each path of each commit up once, in trees it read for
// that. A sync reads trees origin made, with whatever tool, and must find
// every entry they hold. TestTreeReaderFindsEntriesWhateverTheOrder pins
// both: the first of two entries of one name, and an entry after a greater
// one.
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
// Time: O(s) | Space: O(1), where s is the entries of the directories along
// p.
func (r *treeReader) entry(root plumbing.Hash, p string) (object.TreeEntry, bool, error) {
	for current := root; ; {
		name, rest, more := strings.Cut(p, "/")
		tree, err := r.tree(current)
		if err != nil {
			return object.TreeEntry{}, false, err
		}
		entry, ok := findEntry(tree, name)
		if !ok || !more {
			return entry, ok, nil
		}
		if entry.Mode != filemode.Dir {
			return object.TreeEntry{}, false, nil
		}
		current, p = entry.Hash, rest
	}
}

// unitPaths returns the tree paths unit is made of, in the order a
// unitVersion follows, and how many they are: documents/<key> then
// state/<key> for a document, the key alone for a path outside the layout.
//
// Time: O(k) | Space: O(k), where k is len(unit.Key): two strings for a
// document, none for a foreign path.
func unitPaths(unit remoteapp.Unit) (paths [2]string, n int) {
	if unit.Foreign {
		return [2]string{unit.Key}, 1
	}
	return [2]string{domain.DocumentsRoot + "/" + unit.Key, domain.StateRoot + "/" + unit.Key}, 2
}

// unitVersion is a unit as one tree holds it: one entry per path of
// unitPaths, in that order (the second stays zero for a foreign path). It
// is comparable: two versions are the same content when they are equal.
type unitVersion [2]versionEntry

// versionEntry is one path of a unit in one tree: absent, or present with a
// mode and an object hash.
type versionEntry struct {
	present bool
	mode    filemode.FileMode
	hash    plumbing.Hash
}

// version returns the entries the first n of paths have in the tree root.
//
// Requires: paths and n are unitPaths' for one unit.
// Errors: those of entry.
//
// Time: O(s) | Space: O(1), where s is the entries of the directories along
// the paths.
func (r *treeReader) version(root plumbing.Hash, paths [2]string, n int) (unitVersion, error) {
	var version unitVersion
	for i, p := range paths[:n] {
		entry, ok, err := r.entry(root, p)
		if err != nil {
			return unitVersion{}, err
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
// the blob cannot be read, or holds fewer bytes than it declares
// (blobBytes, the one read of a blob's content).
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
	data, err := blobBytes(blob)
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", p, err)
	}
	return data, true, nil
}

// headTx reads the transaction HEAD names in dir, the directory of a stream
// or of a state entry below root: its tree path and its bytes, undecoded.
// ok is false when there is no HEAD, or an empty one.
//
// Errors: those of file; "stream tx missing at <path>" when HEAD names a
// file that does not exist.
//
// Time: O(s + x) | Space: O(x), where s is the entries of the directories
// along the path and x the size of the transaction.
func (r *treeReader) headTx(root plumbing.Hash, dir string) (chain.TxBlob, bool, error) {
	head, ok, err := r.file(root, dir+"/"+domain.StreamHeadFile)
	if err != nil || !ok {
		return chain.TxBlob{}, false, err
	}
	rel := strings.TrimSpace(string(head))
	if rel == "" {
		return chain.TxBlob{}, false, nil
	}
	txPath := path.Join(dir, rel)
	data, ok, err := r.file(root, txPath)
	if err != nil {
		return chain.TxBlob{}, false, err
	}
	if !ok {
		return chain.TxBlob{}, false, fmt.Errorf("stream tx missing at %s", txPath)
	}
	return chain.TxBlob{Path: txPath, Bytes: data}, true, nil
}

// changedUnits lists the units that differ between the trees from and to,
// each once, in path order (diffDir).
//
// Errors: those of tree.
//
// Time: O(s·log s) | Space: O(s), where s is the entries of the directories
// whose hashes differ between the two trees.
func (r *treeReader) changedUnits(from, to plumbing.Hash) ([]remoteapp.Unit, error) {
	c := unitCollector{seen: make(map[string]struct{})}
	if err := r.diffDir(&c, "", "", 0, from, to); err != nil {
		return nil, err
	}
	return c.units, nil
}

// unitCollector gathers the units diffDir finds, each once: a stream changed
// under both documents/ and state/ is one unit.
//
// Invariants: seen holds the keys of units.
type unitCollector struct {
	units []remoteapp.Unit
	seen  map[string]struct{}
}

// add records unit unless a unit with its key is already there.
//
// Time: O(1) | Space: O(1) amortized.
func (c *unitCollector) add(unit remoteapp.Unit) {
	if _, ok := c.seen[unit.Key]; ok {
		return
	}
	c.seen[unit.Key] = struct{}{}
	c.units = append(c.units, unit)
}

// diffDir adds to c the units that differ between the directories from and
// to, found at dir, recursively. root is "" at the top of the tree, and
// documents or state below them, where depth counts the directories between
// root and dir. At the top, only documents/ and state/ are descended into,
// and any other entry that differs is a foreign unit. Below them, an entry
// the domain reads as the directory of a document at that depth
// (domain.IsStreamDir: never a collection, which sits right under the root
// whatever its name) is a stream unit keyed relative to root, any other
// directory is descended into, and a file that differs is a foreign unit.
//
// Errors: those of tree.
// Concurrency: as treeReader.
// Why only differing hashes: a subtree with the same hash on both sides is
// the same content, whatever its size.
//
// Time: O(s·log s) | Space: O(s), where s is the entries of the directories
// visited, the ones whose hashes differ; the recursion is as deep as the
// layout.
func (r *treeReader) diffDir(c *unitCollector, root, dir string, depth int, from, to plumbing.Hash) error {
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
			err = r.diffDir(c, p.name, full, 0, a.Hash, b.Hash)
		case root == "":
			c.add(remoteapp.Unit{Key: full, Foreign: true})
		case domain.IsStreamDir(p.name, depth):
			c.add(remoteapp.Unit{Key: strings.TrimPrefix(full, root+"/")})
		case recurse:
			err = r.diffDir(c, root, full, depth+1, a.Hash, b.Hash)
		default:
			c.add(remoteapp.Unit{Key: full, Foreign: true})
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

// recorder is the object storer of an integration: it stores through the
// storer of the repository and records the hash of every object it stored,
// in order, so the integration can put them on disk before main names them
// (flushReplayed). The tree editor and the blobs of a resolution write
// through it.
//
// Concurrency: not safe for concurrent use; owned by one integration.
type recorder struct {
	storer.EncodedObjectStorer
	written []plumbing.Hash
}

// SetEncodedObject stores obj and records its hash.
//
// Errors: "write object: ..." wrapping go-git's error.
//
// Time: O(b) | Space: O(1) amortized, where b is the size of the object,
// which go-git compresses into a loose object file.
func (r *recorder) SetEncodedObject(obj plumbing.EncodedObject) (plumbing.Hash, error) {
	hash, err := r.EncodedObjectStorer.SetEncodedObject(obj)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("write object: %w", err)
	}
	r.written = append(r.written, hash)
	return hash, nil
}
