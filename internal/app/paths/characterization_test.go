package paths

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// TestErrRepoPathRequiredText pins the text of the error for a missing
// repository path. Every use case returns it for a blank path, and the CLI
// prints it (`ledgerdb init --repo ""` ends with "repo path is required") and
// picks the exit code by matching the value with errors.Is. A refactor that
// reworded it, or replaced it by an error of another package, would change
// the output and the exit code.
func TestErrRepoPathRequiredText(t *testing.T) {
	if got, want := ErrRepoPathRequired.Error(), "repo path is required"; got != want {
		t.Fatalf("ErrRepoPathRequired = %q, want %q", got, want)
	}
}

// TestNormalizeRepoPathRejectsBlank pins that an empty path, and one made
// only of white space (Unicode spaces included, as strings.TrimSpace defines
// them), gives "" and ErrRepoPathRequired itself, not a wrapper and not the
// working directory. A refactor that let a blank path through would make
// every command run against the current directory instead of failing.
func TestNormalizeRepoPathRejectsBlank(t *testing.T) {
	for _, in := range []string{"", " ", "   ", "\t", "\n", " \t\r\n ", "\u00a0", "\u3000"} {
		got, err := NormalizeRepoPath(in)
		if got != "" {
			t.Errorf("NormalizeRepoPath(%q) = %q, want \"\"", in, got)
		}
		if err != ErrRepoPathRequired {
			t.Errorf("NormalizeRepoPath(%q) error = %v, want ErrRepoPathRequired itself", in, err)
		}
		if !errors.Is(err, ErrRepoPathRequired) {
			t.Errorf("NormalizeRepoPath(%q): errors.Is(err, ErrRepoPathRequired) = false", in)
		}
	}
}

// TestNormalizeRepoPathRelative pins how a relative path is resolved: against
// the working directory of the process, cleaned ("." and ".." resolved, a
// trailing separator dropped), after the surrounding white space is trimmed.
// Spaces inside the path stay. Nothing is expanded: "~" and "$HOME" are plain
// directory names. A refactor that resolved against something else (the
// executable, the home directory), expanded "~", or returned the path
// uncleaned would open another repository for the same command line.
func TestNormalizeRepoPathRelative(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	tests := []struct {
		in   string
		want string
	}{
		{"repo", filepath.Join(wd, "repo")},
		{"./repo", filepath.Join(wd, "repo")},
		{"repo/", filepath.Join(wd, "repo")},
		{"a/../b", filepath.Join(wd, "b")},
		{"a//b/./c", filepath.Join(wd, "a", "b", "c")},
		{".", wd},
		{"..", filepath.Dir(wd)},
		{"  repo  ", filepath.Join(wd, "repo")},
		{"\trepo\r\n", filepath.Join(wd, "repo")},
		{"my repo", filepath.Join(wd, "my repo")},
		{"~", filepath.Join(wd, "~")},
		{"~/repo", filepath.Join(wd, "~", "repo")},
		{"$HOME/repo", filepath.Join(wd, "$HOME", "repo")},
	}
	for _, tc := range tests {
		got, err := NormalizeRepoPath(tc.in)
		if err != nil {
			t.Errorf("NormalizeRepoPath(%q) error = %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("NormalizeRepoPath(%q) = %q, want %q", tc.in, got, tc.want)
		}
		if !filepath.IsAbs(got) {
			t.Errorf("NormalizeRepoPath(%q) = %q, not absolute", tc.in, got)
		}
	}
}

// TestNormalizeRepoPathAbsolute pins what happens to an absolute path: it is
// cleaned and returned, whether or not it exists. A clean path comes back as
// it is, a trailing or doubled separator and "." and ".." elements are
// resolved by text, the surrounding white space is trimmed and inner spaces
// stay. A refactor that required the path to exist, or stopped cleaning,
// would break `ledgerdb init` on a new directory or make two spellings of one
// path look like two repositories.
func TestNormalizeRepoPathAbsolute(t *testing.T) {
	base := filepath.Clean(t.TempDir())
	sep := string(filepath.Separator)
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"a clean path is returned as it is", base, base},
		{"the path does not have to exist", filepath.Join(base, "missing", "repo"), filepath.Join(base, "missing", "repo")},
		{"a trailing separator is dropped", base + sep, base},
		{"dot dot is resolved", base + sep + "a" + sep + ".." + sep + "c", filepath.Join(base, "c")},
		{"a doubled separator is collapsed", base + sep + sep + "a", filepath.Join(base, "a")},
		{"a dot is dropped", base + sep + "." + sep + "a", filepath.Join(base, "a")},
		{"surrounding white space is trimmed", "  " + base + " \r\n", base},
		{"a space inside is kept", filepath.Join(base, "my repo"), filepath.Join(base, "my repo")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NormalizeRepoPath(tc.in)
			if err != nil {
				t.Fatalf("NormalizeRepoPath(%q) error = %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("NormalizeRepoPath(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// TestNormalizeRepoPathPOSIXLiterals pins the same rules with literal paths,
// where the result can be written down: on a POSIX system the path is cleaned
// as text, so "/.." is "/" and no file system is consulted. A refactor that
// swapped filepath.Abs for something that touches the disk would show here.
func TestNormalizeRepoPathPOSIXLiterals(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("these literals are POSIX paths")
	}
	tests := []struct{ in, want string }{
		{"/", "/"},
		{"/..", "/"},
		{"/a/b/../c/", "/a/c"},
		{"/a//b", "/a/b"},
		{"/a/./b", "/a/b"},
		{"  /tmp/x  ", "/tmp/x"},
		{"/tmp/my repo", "/tmp/my repo"},
		{"/tmp/caf\u00e9", "/tmp/caf\u00e9"},
		{"/no/such/dir/repo", "/no/such/dir/repo"},
	}
	for _, tc := range tests {
		got, err := NormalizeRepoPath(tc.in)
		if err != nil {
			t.Errorf("NormalizeRepoPath(%q) error = %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("NormalizeRepoPath(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestNormalizeRepoPathKeepsSymlinks pins that a symbolic link is not
// resolved: the path of the link comes back, not the path of its target. The
// result is used as text further on (the git adapter keys its cache of open
// repositories on it, the SDK puts the default sidecar next to it), so a
// refactor that started to call filepath.EvalSymlinks would change those for
// everyone who reaches a repository through a link.
func TestNormalizeRepoPathKeepsSymlinks(t *testing.T) {
	base := filepath.Clean(t.TempDir())
	target := filepath.Join(base, "target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symbolic links are not available here: %v", err)
	}
	got, err := NormalizeRepoPath(link)
	if err != nil {
		t.Fatalf("NormalizeRepoPath(%q) error = %v", link, err)
	}
	if got != link {
		t.Fatalf("NormalizeRepoPath(%q) = %q, want the link itself", link, got)
	}
}

// TestNormalizeRepoPathWithoutWorkingDirectory pins the one failure besides
// the blank path: a relative path cannot be resolved when the working
// directory cannot be named (here: it was removed), and the error is that
// failure wrapped as "resolve repo path: <cause>", with "" as the path. An
// absolute path needs no working directory and still resolves. A refactor
// that dropped the prefix, flattened the cause into text, or resolved every
// path against the working directory first would change the error a user
// sees in a deleted directory. Where the system can still name a removed
// working directory (macOS does) the failure cannot be produced and that part
// is skipped.
func TestNormalizeRepoPathWithoutWorkingDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not let a process remove its working directory")
	}
	gone := filepath.Join(t.TempDir(), "gone")
	if err := os.Mkdir(gone, 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	t.Chdir(gone)
	if err := os.Remove(gone); err != nil {
		t.Skipf("cannot remove the working directory: %v", err)
	}

	if got, err := NormalizeRepoPath("/a/../b"); got != "/b" || err != nil {
		t.Errorf("absolute path without a working directory = %q, %v; want \"/b\", nil", got, err)
	}

	_, cause := os.Getwd()
	if cause == nil {
		t.Skip("this system still names a removed working directory")
	}
	got, err := NormalizeRepoPath("repo")
	if err == nil {
		t.Fatalf("NormalizeRepoPath(\"repo\") = %q, nil; want an error", got)
	}
	if got != "" {
		t.Errorf("path = %q, want \"\" with the error", got)
	}
	if want := "resolve repo path: " + cause.Error(); err.Error() != want {
		t.Errorf("error = %q, want %q", err, want)
	}
	if errors.Unwrap(err) == nil {
		t.Errorf("the cause is not wrapped: %#v", err)
	}
	if errors.Is(err, ErrRepoPathRequired) {
		t.Errorf("the error matches ErrRepoPathRequired")
	}
}
