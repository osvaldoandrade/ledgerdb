package domain

import "unicode"

// MaxCollectionNameBytes bounds collection names, which become a git tree
// entry and part of the SQLite sidecar table name (collection_<name>).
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
