package domain

import "unicode"

// MaxCollectionNameBytes bounds collection names, which become a git tree
// entry and part of the SQLite sidecar table name (collection_<name>). It
// counts bytes, not characters, and the bound is inclusive.
const MaxCollectionNameBytes = 128

// IsValidCollectionName reports whether name can be used as a collection.
//
// A collection name is stored as one path component under documents/ and
// state/ in the git tree, so it must be exactly one portable component:
// "", "." and ".." are rejected, as are names containing '/', '\\', NUL or
// any other control character (tabs and newlines included), whitespace other
// than a plain inner space (look-alike Unicode spaces), leading or trailing
// spaces, and names longer than MaxCollectionNameBytes bytes. Plain inner
// spaces stay valid because earlier releases accepted them and existing
// repositories may hold such collections. Everything else stays valid,
// including names such as "app_documents", "Users" or "orders-2024".
//
// Deliberate compatibility: "everything else" includes names Windows cannot
// create as a directory (CON, a colon, a star, a trailing dot), ".git",
// bytes that are not UTF-8 and invisible format characters (a zero width
// space, a right-to-left override). Repositories may already hold such
// collections, so tightening the rule would lock them out.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(1), where n is len(name).
func IsValidCollectionName(name string) bool {
	if name == "" || name == "." || name == ".." || len(name) > MaxCollectionNameBytes {
		return false
	}
	if name[0] == ' ' || name[len(name)-1] == ' ' {
		return false
	}
	for _, r := range name {
		if r == '/' || r == '\\' || unicode.IsControl(r) || (unicode.IsSpace(r) && r != ' ') {
			return false
		}
	}
	return true
}
