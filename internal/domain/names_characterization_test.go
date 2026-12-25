package domain

import (
	"strings"
	"testing"
)

// TestMaxCollectionNameBytesValue pins the length limit of a collection name.
// The name is a git tree entry and part of a SQLite table name, and
// repositories hold names accepted under this limit, so a refactor that
// lowered it would lock existing collections out and one that raised it would
// let in names an older release refuses.
func TestMaxCollectionNameBytesValue(t *testing.T) {
	if got, want := MaxCollectionNameBytes, 128; got != want {
		t.Fatalf("MaxCollectionNameBytes = %d, want %d", got, want)
	}
}

// TestIsValidCollectionNameTable pins the rule for collection names, with
// every case the doc comment of IsValidCollectionName lists and the edges it
// leaves open.
//
// Rejected: "", "." and "..", a "/" or "\", NUL and every other control
// character (tab, line break, escape, DEL, the C1 range), every white space
// but the plain space, a plain space at either end, and more than 128 bytes
// (bytes, not characters).
//
// Accepted: everything else. That includes plain spaces inside the name and
// several kinds of name one might expect the rule to refuse. The doc comment
// asks for "one portable component", yet names Windows cannot create as a
// directory (CON, a colon, a star, a trailing dot) pass, as do ".git", bytes
// that are not UTF-8, and invisible format characters such as the zero width
// space or the right-to-left override, which make two names look the same.
// These may be bugs; they are pinned because repositories may already hold
// such collections, so a refactor that tightened the rule would lock them
// out, and one that loosened it would let a name escape its directory.
func TestIsValidCollectionNameTable(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want bool
	}{
		// Names the doc comment gives as valid.
		{"underscore", "app_documents", true},
		{"upper case", "Users", true},
		{"hyphen and digits", "orders-2024", true},
		{"plain inner space", "my users", true},

		// Rejected by the doc comment.
		{"empty", "", false},
		{"dot", ".", false},
		{"dot dot", "..", false},
		{"slash", "a/b", false},
		{"only a slash", "/", false},
		{"backslash", `a\b`, false},
		{"NUL", "a\x00b", false},
		{"tab", "a\tb", false},
		{"line feed", "a\nb", false},
		{"trailing line feed", "users\n", false},
		{"carriage return", "a\rb", false},
		{"vertical tab", "a\vb", false},
		{"form feed", "a\fb", false},
		{"escape", "a\x1bb", false},
		{"unit separator", "a\x1fb", false},
		{"DEL", "a\x7fb", false},
		{"C1 next line", "a\u0085b", false},
		{"C1 application program command", "a\u009fb", false},
		{"no-break space", "a\u00a0b", false},
		{"ogham space mark", "a\u1680b", false},
		{"em space", "a\u2003b", false},
		{"line separator", "a\u2028b", false},
		{"paragraph separator", "a\u2029b", false},
		{"ideographic space", "a\u3000b", false},
		{"leading space", " users", false},
		{"trailing space", "users ", false},
		{"only a space", " ", false},
		{"129 bytes", strings.Repeat("x", 129), false},
		{"129 bytes in 43 characters", strings.Repeat("\u65e5", 43), false},
		{"130 bytes in 65 characters", strings.Repeat("\u00e9", 65), false},

		// The limit counts bytes and is inclusive.
		{"one byte", "a", true},
		{"128 bytes", strings.Repeat("x", 128), true},
		{"128 bytes in 64 characters", strings.Repeat("\u00e9", 64), true},
		{"126 bytes in 42 characters", strings.Repeat("\u65e5", 42), true},

		// Spaces inside the name, in any number.
		{"two inner spaces in a row", "a  b", true},
		{"several inner spaces", "a b c", true},
		{"dots around a space", ". .", true},

		// Dots that are not "." or "..".
		{"three dots", "...", true},
		{"leading dots", "..hidden", true},
		{"trailing dot", "trailing.", true},
		{"dots inside", "a..b", true},
		{"dot git", ".git", true},

		// Punctuation, the characters and names Windows reserves included.
		{"leading hyphen", "-users", true},
		{"tilde", "~", true},
		{"percent", "%", true},
		{"colon", "a:b", true},
		{"star", "a*b", true},
		{"question mark", "a?b", true},
		{"less than", "a<b", true},
		{"greater than", "a>b", true},
		{"pipe", "a|b", true},
		{"double quote", `a"b`, true},
		{"single quote", "a'b", true},
		{"semicolon", "a;b", true},
		{"Windows device name", "CON", true},

		// Unicode: letters, bytes that are not UTF-8, invisible characters.
		{"accented letter", "caf\u00e9", true},
		{"combining accent", "cafe\u0301", true},
		{"CJK", "\u65e5\u672c\u8a9e", true},
		{"emoji", "emoji\U0001F600", true},
		{"a byte that is not UTF-8", "\xff", true},
		{"a byte that is not UTF-8 inside", "a\xffb", true},
		{"zero width space", "a\u200bb", true},
		{"word joiner", "a\u2060b", true},
		{"soft hyphen", "a\u00adb", true},
		{"byte order mark", "\ufeffusers", true},
		{"right-to-left override", "a\u202eb", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsValidCollectionName(tc.in); got != tc.want {
				t.Fatalf("IsValidCollectionName(%+q) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}
