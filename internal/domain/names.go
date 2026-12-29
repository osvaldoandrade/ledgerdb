package domain

import (
	"strings"
	"unicode"
)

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
// collections, so tightening the rule would lock them out. The names git
// keeps for its own directory are the exception a new document cannot take
// (IsGitDirName); they stay valid here, so that naming one in a read still
// answers what it answered.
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

// CheckCollectionName is the name rule every use case that takes a
// collection starts with, on the name as the use case will use it: a blank
// name is refused with the caller's own error, any other must be a valid
// collection name.
//
// Requires: name is already without the white space around it
// (strings.TrimSpace), which each use case removes first.
// Errors: blank itself for an empty name, so that each use case keeps the
// sentinel and the text it always reported there (the document use cases
// ErrCollectionRequired, the collection use cases their own);
// ErrInvalidCollectionName itself for a name IsValidCollectionName refuses.
// Concurrency: pure; safe from any goroutine.
// Why the caller trims: with the trim inside, the rule is two calls and the
// compiler no longer puts it in its caller; every read of a document passes
// here, and measured over a store in memory that call cost a get 5 ns to
// 10 in 870.
//
// Time: O(n) | Space: O(1), where n is len(name).
func CheckCollectionName(name string, blank error) error {
	if name == "" {
		return blank
	}
	if !IsValidCollectionName(name) {
		return ErrInvalidCollectionName
	}
	return nil
}

// IsGitDirName reports whether git takes name, as one component of a tree
// path, for its own directory: ".git", or one of the spellings a file
// system that ignores letter case, HFS+ or NTFS resolves to it. A
// collection of such a name must not get documents: git refuses to read a
// tree path with such a component, and so does the library the git adapter
// reads trees with, so a document written under it is in the repository and
// can never be read, patched or deleted again, `integrity verify` and
// `stats` then fail on the whole repository, `git fsck` reports the tree
// (hasDotgit) and a host that checks the objects it receives refuses the
// push.
//
// The rule is git's own (verify_path, with its HFS+ and NTFS protections
// on): the name is
//   - ".git" or "git~1", NTFS's short name for it, in any ASCII letter case,
//     followed by nothing, or by periods and spaces only, which NTFS drops
//     from the end of a name, up to the end or to a ':', after which NTFS
//     reads an alternate data stream; or
//   - ".git" in any ASCII letter case with, anywhere in or around it, the
//     code points HFS+ ignores in a name (gitDirIgnored).
//
// Concurrency: pure; safe from any goroutine.
// Why the two forms do not combine (".git." with an ignored code point is
// no git directory name): git tests each file system's rule by itself, and
// a name is refused here only when git refuses it, so no collection that
// reads today is turned away.
// Why the test of the first byte: either form starts with a period, with a
// g in either letter case or with a byte that is not ASCII (an ignored code
// point), so nearly every name is answered by its first byte, without the
// two scans.
//
// Time: O(n) | Space: O(1), where n is len(name).
func IsGitDirName(name string) bool {
	if len(name) < 4 {
		return false
	}
	c := name[0]
	return (c == '.' || c|0x20 == 'g' || c >= 0x80) && (isNTFSGitDir(name) || isHFSGitDir(name))
}

// isNTFSGitDir is the NTFS form of IsGitDirName: ".git" or "git~1" in any
// ASCII letter case, then only periods and spaces up to the end of name or
// to a ':'.
//
// Time: O(n) | Space: O(1), where n is len(name).
func isNTFSGitDir(name string) bool {
	rest := ""
	switch {
	case len(name) >= 4 && strings.EqualFold(name[:4], ".git"):
		rest = name[4:]
	case len(name) >= 5 && strings.EqualFold(name[:5], "git~1"):
		rest = name[5:]
	default:
		return false
	}
	for i := 0; i < len(rest); i++ {
		switch rest[i] {
		case ':':
			return true
		case '.', ' ':
		default:
			return false
		}
	}
	return true
}

// gitDirIgnored reports whether r is one of the code points HFS+ ignores
// when it compares names, so that a name which holds them among the letters
// of ".git" is ".git" to it: the zero width non-joiner and joiner, the
// directional marks, embeddings and overrides, the deprecated format
// characters and the byte order mark (git's next_hfs_char).
func gitDirIgnored(r rune) bool {
	return r >= 0x200c && r <= 0x200f || r >= 0x202a && r <= 0x202e || r >= 0x206a && r <= 0x206f || r == 0xfeff
}

// isHFSGitDir is the HFS+ form of IsGitDirName: name, without the code
// points HFS+ ignores, is ".git" in any ASCII letter case.
//
// Guarantees: a byte that is not UTF-8 is no ignored code point, so a name
// that holds one is no match.
// Why ASCII bytes are compared, not folded runes: HFS+ folds more than
// ASCII, but git, whose rule this is, compares ".git" by ASCII letter case
// only.
//
// Time: O(n) | Space: O(1), where n is len(name).
func isHFSGitDir(name string) bool {
	const want = ".git"
	at := 0 // the letters of want matched so far
	for _, r := range name {
		if gitDirIgnored(r) {
			continue
		}
		if at == len(want) || r >= 0x80 || lowerASCII(byte(r)) != want[at] {
			return false
		}
		at++
	}
	return at == len(want)
}

// lowerASCII returns c in lower case when it is an ASCII capital letter,
// and c itself otherwise.
func lowerASCII(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}
