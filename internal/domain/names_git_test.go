package domain

import (
	"errors"
	"testing"

	"github.com/go-git/go-git/v5/plumbing/object"
)

// treeReaderRefuses reports whether the library the git adapter reads trees
// with refuses a path whose collection component is name, before it looks
// at any tree: its own rule for the names git keeps for its directory. An
// empty tree answers "not found" for every path it accepts.
func treeReaderRefuses(t *testing.T, name string) bool {
	t.Helper()
	_, err := (&object.Tree{}).FindEntry(DocumentsRoot + "/" + name + "/aa")
	switch {
	case errors.Is(err, object.ErrDirectoryNotFound), errors.Is(err, object.ErrEntryNotFound):
		return false
	case err == nil:
		t.Fatalf("an empty tree found %q", name)
	}
	return true
}

// TestIsGitDirNameIsTheRuleOfTheTreeReader holds IsGitDirName against the
// reader of the trees: a collection name is a git directory name exactly
// when that reader refuses the path of its documents, for the two tables of
// TestIsGitDirName and for every name built from a stem, the code points
// HFS+ ignores at each of its positions and the suffixes NTFS drops. A put
// refuses these names because a document stored under one can never be read
// back; were the two rules to drift apart (an upgrade of the library), a
// put would refuse a collection that reads, or store one that does not, and
// this test says which.
func TestIsGitDirNameIsTheRuleOfTheTreeReader(t *testing.T) {
	names := append(append([]string{}, gitDirNames...), notGitDirNames...)
	stems := []string{".git", ".GIT", ".gIt", "git~1", "GIT~1", ".gi", ".gitx", "git~2", "git", "xgit~1"}
	ignored := []string{"", "\u200c", "\u200f", "\u202e", "\u206a", "\ufeff", "\u200b", "\u00ad"}
	suffixes := []string{"", ".", "..", " .", ". .", ":", ":x", ".:x", "x", ".x", " x", "-"}
	for _, stem := range stems {
		for at := 0; at <= len(stem); at++ {
			for _, mark := range ignored {
				for _, suffix := range suffixes {
					names = append(names, stem[:at]+mark+stem[at:]+suffix)
				}
			}
		}
	}
	checked := 0
	for _, name := range names {
		if !IsValidCollectionName(name) {
			continue // no use case takes it
		}
		checked++
		if got, want := IsGitDirName(name), treeReaderRefuses(t, name); got != want {
			t.Errorf("IsGitDirName(%q) = %v, but the tree reader refuses it: %v", name, got, want)
		}
	}
	if checked < 1000 {
		t.Fatalf("only %d names were checked", checked)
	}
}
