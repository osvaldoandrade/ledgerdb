package domain

import (
	"errors"
	"strings"
	"testing"
)

// TestIsValidCollectionNameAcceptsExistingNames checks that the kinds of
// name collections already have stay valid: underscores, hyphens, digits,
// dots that are not "." or "..", upper case, letters that are not ASCII,
// inner spaces and a name of exactly MaxCollectionNameBytes bytes. A rule
// that refused one of them would lock existing collections out.
func TestIsValidCollectionNameAcceptsExistingNames(t *testing.T) {
	valid := []string{
		"app_documents",
		"approved-destinations",
		"Users",
		"orders-2024",
		"a",
		"links",
		"v1.2",
		"a..b",
		"..hidden",
		"trailing.",
		"café",
		"日本語",
		"emoji😀",
		"UPPER_lower-123",
		"my users",
		strings.Repeat("x", MaxCollectionNameBytes),
	}
	for _, name := range valid {
		if !IsValidCollectionName(name) {
			t.Errorf("expected %q to be valid", name)
		}
	}
}

// TestIsValidCollectionNameRejectsUnsafeNames checks that a name which is
// not one safe path component is refused: empty, "." and "..", a separator
// or a traversal, control characters, look-alike Unicode spaces, a space at
// either end, and more than MaxCollectionNameBytes bytes, counted in bytes.
// The name becomes a directory under documents/ and state/, so one of these
// could leave the collection's directory or pass for another collection.
func TestIsValidCollectionNameRejectsUnsafeNames(t *testing.T) {
	invalid := map[string]string{
		"empty":                "",
		"dot":                  ".",
		"dot dot":              "..",
		"slash":                "a/b",
		"leading slash":        "/users",
		"traversal":            "../users",
		"backslash":            `a\b`,
		"NUL":                  "a\x00b",
		"newline":              "users\n",
		"tab":                  "a\tb",
		"carriage return":      "a\rb",
		"DEL":                  "a\x7fb",
		"C1 control":           "a\u0085b",
		"leading space":        " users",
		"trailing space":       "users ",
		"no-break space":       "a\u00a0b",
		"ideographic space":    "a\u3000b",
		"line separator":       "a\u2028b",
		"too long":             strings.Repeat("x", MaxCollectionNameBytes+1),
		"too long (multibyte)": strings.Repeat("é", MaxCollectionNameBytes/2+1),
	}
	for label, name := range invalid {
		if IsValidCollectionName(name) {
			t.Errorf("%s: expected %q to be invalid", label, name)
		}
	}
}

// TestCheckCollectionName checks the name rule the document and the
// collection use cases share, on a name already trimmed: a valid name
// passes; an empty one is the caller's own sentinel, itself; an invalid one
// is ErrInvalidCollectionName, itself, white space left around a name
// included, since the rule does not trim.
func TestCheckCollectionName(t *testing.T) {
	blank := errors.New("the caller's sentinel for a blank name")
	for _, tc := range []struct {
		in   string
		want error
	}{
		{"users", nil},
		{"my users", nil},
		{".git", nil}, // valid as a name; a put refuses it (IsGitDirName)
		{"", blank},
		{" ", ErrInvalidCollectionName},
		{" users", ErrInvalidCollectionName},
		{"users\n", ErrInvalidCollectionName},
		{"a/b", ErrInvalidCollectionName},
		{"..", ErrInvalidCollectionName},
		{"a\tb", ErrInvalidCollectionName},
		{strings.Repeat("x", MaxCollectionNameBytes+1), ErrInvalidCollectionName},
	} {
		if err := CheckCollectionName(tc.in, blank); err != tc.want {
			t.Errorf("CheckCollectionName(%q) = %v, want %v", tc.in, err, tc.want)
		}
	}
}

// gitDirNames are spellings git takes for its own directory, and
// notGitDirNames names close to them that it does not: the two tables of
// TestIsGitDirName, which TestIsGitDirNameIsTheRuleOfTheTreeReader holds
// against the library that reads the trees. Every one of them is a valid
// collection name.
var (
	gitDirNames = []string{
		".git", ".GIT", ".Git", ".gIt",
		"git~1", "GIT~1", "Git~1",
		".git.", ".git..", ".git . .", ".git. .", ".GIT .",
		".git:x", ".git:", ".git.:stream", ".git :$INDEX_ALLOCATION",
		"git~1.", "git~1 .", "git~1:x", "GIT~1...:x",
		".g\u200cit", "\ufeff.git", ".git\u200d", ".G\u202eIT", "\u200e.\u200fg\u206ai\u206ft\u200c",
	}
	notGitDirNames = []string{
		"git", "GIT", ".gi", ".gitx", ".github", ".gitignore", ".git.x", ".git x", ".git-", ".git_",
		"x.git", "a.git", "..git", ". .git", "repo.git",
		"git~2", "git~10", "git~1x", "agit~1", "git~", "gi~1",
		".g\u200cit.", ".g\u200cit:x", "g\u200cit~1", // the HFS+ and the NTFS rule do not combine
		".g\u200bit", ".gi\u00adt", ".\u0261it", // a zero width space, a soft hyphen and a script g are not ignored
		".g\xffit", ".git\xff",
		"users", "Users", "my users", "\u65e5\u672c\u8a9e",
	}
)

// TestIsGitDirName checks the two tables: the names git takes for its own
// directory (".git" and NTFS's short name for it in any letter case,
// followed by the periods, spaces and stream suffix NTFS drops, and ".git"
// with the code points HFS+ ignores), and the names close to them that it
// does not, which must stay writable.
func TestIsGitDirName(t *testing.T) {
	for _, name := range gitDirNames {
		if !IsGitDirName(name) {
			t.Errorf("IsGitDirName(%q) = false, want true", name)
		}
	}
	for _, name := range notGitDirNames {
		if IsGitDirName(name) {
			t.Errorf("IsGitDirName(%q) = true, want false", name)
		}
	}
	for _, name := range append(append([]string{}, gitDirNames...), notGitDirNames...) {
		if !IsValidCollectionName(name) {
			t.Errorf("unexpected fixture: %q is no valid collection name", name)
		}
	}
}
