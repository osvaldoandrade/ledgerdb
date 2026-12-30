package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The tests of this file pin how a command tree resolves --repo, once, in its
// pre-run (resolveRepoPath, bind). The resolution tests moved here, with the
// resolution itself, from the removed internal/app/paths, whose
// NormalizeRepoPath every use case called: a path resolves exactly as it did
// there, and a blank path now comes back as it was given, for the use case
// bound to it to reject (internal/domain pins that half: RequireRepoPath).

// TestResolveRepoPathKeepsBlank pins that an empty path, and one made only
// of white space (Unicode spaces included, as strings.TrimSpace defines
// them), comes back as it was given, with no error: not resolved, never the
// working directory. A refactor that resolved a blank path would make every
// command run against the current directory instead of failing (init with
// "repo path is required", exit 2; status with "open git repo: empty path",
// exit 1).
func TestResolveRepoPathKeepsBlank(t *testing.T) {
	for _, in := range []string{"", " ", "   ", "\t", "\n", " \t\r\n ", "\u00a0", "\u3000"} {
		got, err := resolveRepoPath(in)
		if got != in || err != nil {
			t.Errorf("resolveRepoPath(%q) = %q, %v; want %q, nil", in, got, err, in)
		}
	}
}

// TestResolveRepoPathRelative pins how a relative path is resolved: against
// the working directory of the process, cleaned ("." and ".." resolved, a
// trailing separator dropped), after the surrounding white space is trimmed.
// Spaces inside the path stay. Nothing is expanded: "~" and "$HOME" are plain
// directory names. A refactor that resolved against something else (the
// executable, the home directory), expanded "~", or returned the path
// uncleaned would open another repository for the same command line.
func TestResolveRepoPathRelative(t *testing.T) {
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
		got, err := resolveRepoPath(tc.in)
		if err != nil {
			t.Errorf("resolveRepoPath(%q) error = %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("resolveRepoPath(%q) = %q, want %q", tc.in, got, tc.want)
		}
		if !filepath.IsAbs(got) {
			t.Errorf("resolveRepoPath(%q) = %q, not absolute", tc.in, got)
		}
	}
}

// TestResolveRepoPathAbsolute pins what happens to an absolute path: it is
// cleaned and returned, whether or not it exists. A clean path comes back as
// it is, a trailing or doubled separator and "." and ".." elements are
// resolved by text, the surrounding white space is trimmed and inner spaces
// stay. A refactor that required the path to exist, or stopped cleaning,
// would break `ledgerdb init` on a new directory or make two spellings of one
// path look like two repositories.
func TestResolveRepoPathAbsolute(t *testing.T) {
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
			got, err := resolveRepoPath(tc.in)
			if err != nil {
				t.Fatalf("resolveRepoPath(%q) error = %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("resolveRepoPath(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// TestResolveRepoPathPOSIXLiterals pins the same rules with literal paths,
// where the result can be written down: on a POSIX system the path is cleaned
// as text, so "/.." is "/" and no file system is consulted. A refactor that
// swapped filepath.Abs for something that touches the disk would show here.
func TestResolveRepoPathPOSIXLiterals(t *testing.T) {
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
		got, err := resolveRepoPath(tc.in)
		if err != nil {
			t.Errorf("resolveRepoPath(%q) error = %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("resolveRepoPath(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestResolveRepoPathKeepsSymlinks pins that a symbolic link is not
// resolved: the path of the link comes back, not the path of its target. The
// result is used as text further on (the git adapter keys its cache of open
// repositories and its locks on it), so a refactor that started to call
// filepath.EvalSymlinks would change those for everyone who reaches a
// repository through a link.
func TestResolveRepoPathKeepsSymlinks(t *testing.T) {
	base := filepath.Clean(t.TempDir())
	target := filepath.Join(base, "target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symbolic links are not available here: %v", err)
	}
	got, err := resolveRepoPath(link)
	if err != nil {
		t.Fatalf("resolveRepoPath(%q) error = %v", link, err)
	}
	if got != link {
		t.Fatalf("resolveRepoPath(%q) = %q, want the link itself", link, got)
	}
}

// TestResolveRepoPathWithoutWorkingDirectory pins the one failure: a
// relative path cannot be resolved when the working directory cannot be
// named (here: it was removed), and the error is that failure wrapped as
// "resolve repo path: <cause>", with "" as the path. An absolute path needs
// no working directory and still resolves. A refactor that dropped the
// prefix, flattened the cause into text, or resolved every path against the
// working directory first would change the error a user sees in a deleted
// directory. Where the system can still name a removed working directory
// (macOS does) the failure cannot be produced and that part is skipped.
func TestResolveRepoPathWithoutWorkingDirectory(t *testing.T) {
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

	if got, err := resolveRepoPath("/a/../b"); got != "/b" || err != nil {
		t.Errorf("absolute path without a working directory = %q, %v; want \"/b\", nil", got, err)
	}

	_, cause := os.Getwd()
	if cause == nil {
		t.Skip("this system still names a removed working directory")
	}
	got, err := resolveRepoPath("repo")
	if err == nil {
		t.Fatalf("resolveRepoPath(\"repo\") = %q, nil; want an error", got)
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
	if errors.Is(err, domain.ErrRepoPathRequired) {
		t.Errorf("the error matches domain.ErrRepoPathRequired")
	}
}

// errRepoProbeStop ends a command at the load of its manifest, once
// repoProbe recorded what the pre-run handed it.
var errRepoProbeStop = errors.New("repo probe: stop")

// repoProbe is a Repository that records the Config and the --repo the
// pre-run of the root hands LoadManifest, and stops the command there.
//
// Invariants: the embedded Repository is nil; a command that called any
// other method would panic.
// Concurrency: one command at a time.
type repoProbe struct {
	Repository // nil: only LoadManifest is called

	cfg   Config // the Config of the last load
	given string // the --repo of the last load, as given
}

// LoadManifest records cfg and given and returns errRepoProbeStop.
func (p *repoProbe) LoadManifest(_ context.Context, cfg Config, given string) (domain.Manifest, error) {
	p.cfg, p.given = cfg, given
	return domain.Manifest{}, errRepoProbeStop
}

// TestPreRunBindsTheResolvedRepository pins what the pre-run of the root
// hands the load of the manifest: a Config bound to --repo resolved once
// (resolveRepoPath: trimmed, absolute, clean; a blank flag as it is), and
// --repo as given, through which db.yaml is read and whose text the advice
// of a damaged one quotes (damaged_manifest.golden pins `--repo .`). A
// refactor that handed the use cases the flag as given would make each of
// them depend on the working directory again; one that quoted the resolved
// path would change the advice.
func TestPreRunBindsTheResolvedRepository(t *testing.T) {
	t.Chdir(t.TempDir())
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	for _, tc := range []struct{ flag, want string }{
		{"repo", filepath.Join(wd, "repo")},
		{" ./a/../repo/ ", filepath.Join(wd, "repo")},
		{".", filepath.Clean(wd)},
		{filepath.Join(wd, "abs"), filepath.Join(wd, "abs")},
		{"", ""},
		{" \t", " \t"},
	} {
		probe := &repoProbe{}
		var stderr bytes.Buffer
		code := runInvocation(context.Background(), invocation{
			Args: []string{"--repo", tc.flag, "status"}, Stdout: io.Discard, Stderr: &stderr, Deps: Deps{Repo: probe, Logging: plainLogging{}},
		}).Code
		if code != ExitInternal || !strings.Contains(stderr.String(), errRepoProbeStop.Error()) {
			t.Fatalf("--repo %q: exit %d, stderr %q; want the probe to stop the command", tc.flag, code, stderr.String())
		}
		if probe.cfg.RepoPath != tc.want || probe.given != tc.flag {
			t.Errorf("--repo %q: LoadManifest got the repository %q and --repo %q; want %q and %q",
				tc.flag, probe.cfg.RepoPath, probe.given, tc.want, tc.flag)
		}
	}
}
