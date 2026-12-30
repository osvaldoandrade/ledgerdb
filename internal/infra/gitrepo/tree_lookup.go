package gitrepo

import (
	"bytes"
	"encoding/hex"
	"io"
	"math"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/packread"
)

// The direct lookup of a path in the trees of a commit: each tree on the
// way is searched as git stores it, for the one entry the path names, and
// nothing of it is decoded. go-git's lookup (object.Tree.File, Tree) decodes
// every entry of every tree it passes, two strings and a slot of a slice
// for each, which was nine tenths of what the read of a document allocated;
// a flat collection has an entry for each of its documents.
//
// The lookup answers what go-git's answers, or says that it cannot: a path
// go-git might refuse (plainTreePath), an object that is not where the
// direct reader looks or is not of the type the path needs, bytes that are
// no tree. The caller then asks go-git, which stays the reference and
// words every failure. What the direct lookup finds it finds in the bytes
// before the entry it wanted: a tree damaged after that entry, which go-git
// would refuse whole, still answers.

// plainTreePath reports whether go-git's lookup takes the slash-separated
// path p as it is: it refuses, as "not found", a path with a component that
// is empty, "." or "..", that git could take for its own directory (.git,
// git~1, and what NTFS or HFS+ read as those), that holds a control
// character or a backslash, or that starts with a drive name.
//
// Guarantees: true only for a path go-git accepts; false also for some it
// accepts (a component that starts with a dot, or holds both a dot and a
// byte outside ASCII), which then cost a lookup through go-git, never
// another answer.
//
// Time: O(l) | Space: O(1), where l is len(p).
func plainTreePath(p string) bool {
	if len(p) > 1 && p[1] == ':' {
		return false
	}
	for start, dot, wide := 0, false, byte(0); ; {
		end := start
		for ; end < len(p) && p[end] != '/'; end++ {
			c := p[end]
			if c < 0x20 || c == 0x7f || c == '\\' {
				return false
			}
			dot, wide = dot || c == '.', wide|c
		}
		name := p[start:end]
		switch {
		case name == "" || name[0] == '.' || (dot && wide >= 0x80):
			return false
		case len(name) >= 5 && name[3] == '~' && name[4] == '1' && strings.EqualFold(name[:3], "git"):
			return false
		case end == len(p):
			return true
		}
		start, dot, wide = end+1, false, 0
	}
}

// treeEntryAt searches data, the content of a tree object as git stores it
// ("<octal mode> <name>\0<20-byte id>" for each entry), for the entry called
// name, and returns the id of its object.
//
// Guarantees: found is what go-git's lookup of name in the decoded tree
// answers (object.Tree.FindEntry): the first entry of that name, unless an
// entry that sorts after it comes first; git sorts a directory as if its
// name ended in "/", so the order of two entries depends on their modes.
// sound is false when the bytes it passed are no tree (a mode that is not
// octal or passes 32 bits, a name that is empty or does not end, an id cut
// short), which are the bytes go-git refuses to decode: the caller
// then lets go-git say what is wrong. The bytes after the entry it stops at
// are not looked at.
//
// Time: O(e) | Space: O(1), where e is the number of bytes of data up to
// the entry it stops at, half the tree on average.
func treeEntryAt(data []byte, name string) (id plumbing.Hash, found, sound bool) {
	for len(data) > 0 {
		mode, digits := uint64(0), 0
		for ; digits < len(data) && data[digits] != ' '; digits++ {
			digit := data[digits] - '0'
			// go-git parses 32 bits of octal, with any number of zeros
			// before them.
			if mode = mode<<3 | uint64(digit); digit > 7 || mode > math.MaxUint32 {
				return id, false, false
			}
		}
		if digits == 0 || digits == len(data) {
			return id, false, false
		}
		rest := data[digits+1:]
		end := bytes.IndexByte(rest, 0)
		if end <= 0 || len(rest)-end-1 < len(id) {
			return id, false, false
		}
		// The first byte the entry's sort name and name + "/" differ at
		// decides: equal names are the entry, and a greater sort name means
		// that name, were it there, would have come before.
		entry, same := rest[:end], 0
		for same < end && same < len(name) && entry[same] == name[same] {
			same++
		}
		ours, theirs := byte('/'), byte('/')
		if same < len(name) {
			theirs = name[same]
		}
		switch isDir := mode&0o170000 == 0o040000; {
		case same < end:
			ours = entry[same]
		case same == len(name):
			copy(id[:], rest[end+1:])
			return id, true, true
		case !isDir:
			ours = 0 // the entry's sort name ends here: it sorts before
		}
		if ours > theirs {
			return id, false, true
		}
		data = rest[end+1+len(id):]
	}
	return id, false, true
}

// stored returns the content of the object h, which must be of type want,
// through the direct reader: the bytes of the object cache for a packed
// object, which the caller must not modify, unless own asks for a copy; a
// copy always for a loose one.
//
// Guarantees: ok is false, and nothing is returned, whenever the direct
// reader does not hold the answer: it is off (go-git reads everything), the
// object is not found where it looks, is of another type, or does not read.
// The caller then asks go-git.
// Requires: the caller holds the handle of s; s may be nil (a repository
// that does not use filesystem storage).
//
// Time: O(p·log n + d) | Space: O(d), as reindexingStorage.EncodedObject; an
// object the cache holds costs O(1), and O(d) more when it is copied.
func (s *reindexingStorage) stored(h plumbing.Hash, want plumbing.ObjectType, own bool) ([]byte, bool) {
	if s == nil || s.packs == nil {
		return nil, false
	}
	obj, err := s.directObject(h)
	if err != nil || obj.Type() != want {
		return nil, false
	}
	packed, ok := obj.(*packread.Object)
	if ok && !own {
		return packed.Bytes(), true
	}
	data := make([]byte, obj.Size())
	if ok {
		copy(data, packed.Bytes())
		return data, true
	}
	reader, err := obj.Reader()
	if err != nil {
		return nil, false
	}
	_, err = io.ReadFull(reader, data)
	_ = reader.Close()
	return data, err == nil
}

// treeOf returns the root tree of the commit h, read from the first line of
// the commit as git stores it ("tree <40 hex digits>").
//
// Guarantees: ok is false when the commit is not stored where the direct
// reader looks, or does not start with that line: go-git then decodes it.
// Requires: the caller holds the handle of s.
//
// Time: O(1) | Space: O(1) for a commit the cache holds; see stored.
func (s *reindexingStorage) treeOf(h plumbing.Hash) (tree plumbing.Hash, ok bool) {
	const prefix, digits = "tree ", 2 * len(tree)
	data, ok := s.stored(h, plumbing.CommitObject, false)
	if !ok || len(data) <= len(prefix)+digits || string(data[:len(prefix)]) != prefix || data[len(prefix)+digits] != '\n' {
		return tree, false
	}
	_, err := hex.Decode(tree[:], data[len(prefix):len(prefix)+digits])
	return tree, err == nil
}

// entryAt returns the id of the entry at the slash-separated path p below
// the tree root: the lookup of object.Tree.FindEntry, with one entry read
// of each tree on the way.
//
// Requires: plainTreePath(p); the caller holds the handle of s.
// Guarantees: with ok, found is go-git's answer for p. ok is false when a
// tree on the way is not the direct reader's to read (stored) or is no tree
// (treeEntryAt).
//
// Time: O(E) | Space: O(1), where E is the bytes of the trees on p up to the
// entries it follows, plus the read of each tree the cache does not hold
// (stored).
func (s *reindexingStorage) entryAt(root plumbing.Hash, p string) (id plumbing.Hash, found, ok bool) {
	for dir := root; ; dir = id {
		name, rest, more := strings.Cut(p, "/")
		data, ok := s.stored(dir, plumbing.TreeObject, false)
		if !ok {
			return id, false, false
		}
		if id, found, ok = treeEntryAt(data, name); !ok || !found || !more {
			return id, found, ok
		}
		p = rest
	}
}

// headTx is Store.LoadHeadTx on the stored trees of commit: the transaction
// the HEAD file of the stream or state entry at streamPath names, with its
// path. It reads one entry of each tree on the way to the stream, its HEAD,
// one entry of its tx/ directory and the transaction.
//
// Requires: plainTreePath(streamPath); the caller holds the handle of s.
// Guarantees: with ok, the blob and the error are those of LoadHeadTx; the
// bytes are the caller's own. ok is false when the direct lookup does not
// hold the answer (see the comment at the top of the file): LoadHeadTx then
// reads through go-git.
// Errors, with ok: domain.ErrDocNotFound, bare, when the stream or its HEAD
// file does not exist, or HEAD is blank; errHeadTxNotFound when HEAD names
// no transaction file of the stream.
//
// Time: O(E + x) | Space: O(x), where E is the bytes of the trees on the
// path, up to the entries followed, and x the size of the transaction; plus
// the read of what the object cache does not hold (stored).
func (s *reindexingStorage) headTx(commit plumbing.Hash, streamPath string) (blob chain.TxBlob, ok bool, err error) {
	root, ok := s.treeOf(commit)
	if !ok {
		return blob, false, nil
	}
	stream, found, ok := s.entryAt(root, streamPath)
	if !ok || !found {
		return blob, ok, domain.ErrDocNotFound
	}
	entries, ok := s.stored(stream, plumbing.TreeObject, false)
	if !ok {
		return blob, false, nil
	}
	head, found, ok := treeEntryAt(entries, domain.StreamHeadFile)
	if !ok || !found {
		return blob, ok, domain.ErrDocNotFound
	}
	content, ok := s.stored(head, plumbing.BlobObject, false)
	if !ok {
		return blob, false, nil
	}
	rel := bytes.TrimSpace(content)
	if len(rel) == 0 {
		return blob, true, domain.ErrDocNotFound
	}
	if !isHeadTxName(rel) {
		return blob, true, errHeadTxNotFound
	}
	// The path the blob comes back with, and in it the name of the file,
	// as a string: the conversion of rel is paid once.
	blob.Path = streamPath + "/" + string(rel)
	name := blob.Path[len(streamPath)+len("/"+headTxDir):]
	if !plainTreePath(name) {
		return chain.TxBlob{}, false, nil
	}
	dir, found, ok := treeEntryAt(entries, domain.TxDirName)
	if !ok || !found {
		return chain.TxBlob{}, ok, errHeadTxNotFound
	}
	txs, ok := s.stored(dir, plumbing.TreeObject, false)
	if !ok {
		return chain.TxBlob{}, false, nil
	}
	tx, found, ok := treeEntryAt(txs, name)
	if !ok || !found {
		return chain.TxBlob{}, ok, errHeadTxNotFound
	}
	if blob.Bytes, ok = s.stored(tx, plumbing.BlobObject, true); !ok {
		return chain.TxBlob{}, false, nil
	}
	return blob, true, nil
}

// subtree returns the tree at the slash-separated path p below root: what
// root.Tree(p) returns, without decoding the trees on the way when the
// direct lookup can follow them.
//
// Errors: those of object.Tree.Tree: object.ErrDirectoryNotFound, bare,
// when there is no tree at p; go-git's error for a tree that does not read.
// Requires: root was read through the handle h, which the caller holds.
//
// Time: O(E + t) | Space: O(t), where E is the bytes of the trees on p up
// to the entries followed and t the size of the tree returned; go-git's
// lookup, which decodes every tree on p, when the direct one cannot answer.
func (h *repoHandle) subtree(root *object.Tree, p string) (*object.Tree, error) {
	if !plainTreePath(p) {
		return root.Tree(p)
	}
	id, found, ok := h.storage.entryAt(root.Hash, p)
	switch {
	case !ok:
		return root.Tree(p)
	case !found:
		return nil, object.ErrDirectoryNotFound
	}
	tree, err := object.GetTree(h.repo.Storer, id)
	if err == plumbing.ErrObjectNotFound { //nolint:errorlint // go-git's Tree compares the same way: a wrapped one is another failure
		return nil, object.ErrDirectoryNotFound
	}
	return tree, err
}
