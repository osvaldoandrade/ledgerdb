package domain

import "strings"

// IsStreamDir reports whether name, an entry depth directories below
// documents/ or state/, is the directory of one document: its stream under
// documents/, its current state under state/.
//
// The level rule: an entry right under one of the two roots (depth 0) is a
// collection, whatever its name, since IsValidCollectionName lets a
// collection be called "DOC_orders"; below a collection (depth 1 in the
// flat layout, depth 3 below the two fan-out directories of the sharded
// one) an entry whose name starts with StreamDirPrefix is a document
// directory, and the walk of a tree does not look inside it for others.
//
// Guarantees: the answer depends on the name and the depth alone, not on
// what the entry holds, so two trees are read alike whatever they store
// there. The name is not held to the whole form DOC_<64 hex digits>: a
// reader finds every directory a writer of any release made under that
// prefix.
// Concurrency: pure; safe from any goroutine.
// Why the depth is an argument: the same name is a collection at one level
// and a document at another, and only the walker knows where it stands.
//
// Time: O(1) | Space: O(1): a prefix of four bytes.
func IsStreamDir(name string, depth int) bool {
	return depth > 0 && strings.HasPrefix(name, StreamDirPrefix)
}
