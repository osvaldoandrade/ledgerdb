package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"path"
)

// The top-level directories of the git tree and the separator of the
// document hash. They are the format on disk: every document of every
// repository is found through them.
const (
	// DocumentsRoot holds the stream of every document: its transactions and
	// the HEAD file that names the newest one.
	DocumentsRoot = "documents"
	// StateRoot holds the current state of every document, at its stream's
	// path under this root: a HEAD file and tx/current.txpb, the one
	// transaction that gives the latest state (a snapshot, or the tombstone
	// of a deleted document).
	StateRoot = "state"
	// HDSSeparator joins the collection and the key in the input of HDSHash.
	HDSSeparator = "/"
)

// HDSHash returns the hash that addresses a document: the lower-case hex
// SHA-256 of collection + "/" + key, taken over the raw bytes.
//
// Invariants: nothing is trimmed, folded to one case, normalised or escaped,
// so ("a/b", "c") and ("a", "b/c") hash alike; IsValidCollectionName, which
// refuses a "/" in a collection, is what keeps two documents apart.
// Guarantees: 64 hex digits, the same for the same input in every release,
// because the hash names the directory of every document.
// Concurrency: pure; safe from any goroutine.
// Why one expression: the compiler then joins the parts straight into the
// bytes it hashes, one copy instead of two.
//
// Time: O(c+k) | Space: O(c+k), where c is len(collection) and k is len(key).
func HDSHash(collection, key string) string {
	sum := sha256.Sum256([]byte(collection + HDSSeparator + key))
	return hex.EncodeToString(sum[:])
}

// StreamPath returns the directory of a document's stream in the git tree:
// documents/<collection>/DOC_<hash> in the flat layout and
// documents/<collection>/<hash[0:2]>/<hash[2:4]>/DOC_<hash> in the sharded
// one, where hash is HDSHash(collection, key). The path rules are docPath's.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(c+k) | Space: O(c+k), where c is len(collection) and k is len(key).
func StreamPath(layout StreamLayout, collection, key string) string {
	return docPath(DocumentsRoot, layout, collection, key)
}

// HDSPath returns the flat stream path of a document: StreamPath in the flat
// layout, whatever the repository's layout. No production code calls it; it
// stays because it is exported and its result is pinned.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(c+k) | Space: O(c+k), where c is len(collection) and k is len(key).
func HDSPath(collection, key string) string {
	return StreamPath(StreamLayoutFlat, collection, key)
}

// StatePath returns the directory of a document's current state in the git
// tree: the path StreamPath gives, under state/ instead of documents/.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(c+k) | Space: O(c+k), where c is len(collection) and k is len(key).
func StatePath(layout StreamLayout, collection, key string) string {
	return docPath(StateRoot, layout, collection, key)
}

// docPath builds the directory of a document under root, the rule StreamPath
// and StatePath share.
//
// Guarantees: '/' separators whatever the operating system; the key reaches
// the path only through its hash, so no key can choose a directory.
// Deliberate compatibility: every layout but exactly "flat" gives the sharded
// path, without an error, so an empty, unknown or untrimmed layout means
// sharded; callers apply the manifest defaults first, since a version 1
// manifest without layout is flat. The collection is not validated:
// path.Join cleans it, so "" and "." vanish, ".." climbs out of the root and
// a "/" adds levels. Concatenation would be cheaper but would give other
// paths for such names.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(c+k) | Space: O(c+k), where c is len(collection) and k is len(key).
func docPath(root string, layout StreamLayout, collection, key string) string {
	hash := HDSHash(collection, key)
	if layout == StreamLayoutFlat {
		return path.Join(root, collection, StreamDirPrefix+hash)
	}
	return path.Join(root, collection, hash[0:2], hash[2:4], StreamDirPrefix+hash)
}
