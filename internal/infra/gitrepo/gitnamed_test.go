package gitrepo

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// TestAsNamedGitDir pins the rule that keeps git's view of a repository as
// it was when maintenance named the git directory: which configurations,
// and which environment, made that git give the repository its working
// directory as work tree, so that a git which discovers the repository must
// be told to (--work-tree=.), and which made it take the repository for
// bare, or leave the work tree to the configuration, as discovery does on
// its own. The rule is git's (setup_explicit_git_dir): only a configuration
// that declares its format version has its core.bare read at that point,
// and go-git writes none, which is why a repository of `ledgerdb init` was
// never bare to maintenance. The tests that start git check the rule
// against git itself; this one covers the configurations they do not build.
func TestAsNamedGitDir(t *testing.T) {
	t.Parallel()
	workTree := []string{"--work-tree=."}
	for _, tc := range []struct {
		name   string
		config string
		env    []string
		want   []string
	}{
		{"go-git: core.bare and no format version", "[core]\n\tbare = true\n\tlogAllRefUpdates = true\n", nil, workTree},
		{"git: format version and core.bare", "[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = true\n", nil, nil},
		{"keys and section in another letter case", "[CORE]\n\tRepositoryFormatVersion = 1\n\tBARE = Yes\n", nil, nil},
		{"the version after core.bare, in a second core section", "[core]\n\tbare = on\n[gc]\n\tauto = 0\n[core]\n\trepositoryformatversion = 0\n", nil, nil},
		{"format version, not bare", "[core]\n\trepositoryformatversion = 0\n\tbare = false\n", nil, workTree},
		{"format version, not bare, its own work tree", "[core]\n\trepositoryformatversion = 0\n\tbare = false\n\tworktree = ../tree\n", nil, nil},
		{"format version, core.bare not said", "[core]\n\trepositoryformatversion = 0\n", nil, workTree},
		{"a version below zero declares nothing", "[core]\n\trepositoryformatversion = -1\n\tbare = true\n", nil, workTree},
		{"core.bare in another section is not core.bare", "[core]\n\trepositoryformatversion = 0\n[other]\n\tbare = true\n", nil, workTree},
		{"the last core.bare counts", "[core]\n\trepositoryformatversion = 0\n\tbare = true\n\tbare = false\n", nil, workTree},
		{"an empty configuration", "", nil, workTree},
		{"not a configuration", "[core\n", nil, workTree},
		{"no implicit work tree, as in a hook of a bare repository", "[core]\n\tbare = true\n", []string{"PATH=/bin", "GIT_IMPLICIT_WORK_TREE=0"}, nil},
		{"implicit work tree said twice, the last one counts", "[core]\n\tbare = true\n", []string{"GIT_IMPLICIT_WORK_TREE=0", "GIT_IMPLICIT_WORK_TREE=true"}, workTree},
		{"implicit work tree set to nothing is false", "[core]\n\tbare = true\n", []string{"GIT_IMPLICIT_WORK_TREE="}, nil},
	} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "config"), []byte(tc.config), 0o644); err != nil {
			t.Fatal(err)
		}
		if got := asNamedGitDir(dir, dir, tc.env); !slices.Equal(got, tc.want) {
			t.Errorf("%s: asNamedGitDir = %q, want %q", tc.name, got, tc.want)
		}
		// The .git of a checkout is found and named alike.
		if got := asNamedGitDir(filepath.Dir(dir), dir, tc.env); got != nil {
			t.Errorf("%s, as the .git of a checkout: asNamedGitDir = %q, want nothing", tc.name, got)
		}
	}
	if got := asNamedGitDir(t.TempDir(), "", nil); got != nil {
		t.Errorf("a git directory that is not the repository path: %q, want nothing", got)
	}
	missing := filepath.Join(t.TempDir(), "missing")
	if got := asNamedGitDir(missing, missing, nil); !slices.Equal(got, workTree) {
		t.Errorf("no configuration file: asNamedGitDir = %q, want %q", got, workTree)
	}
}
