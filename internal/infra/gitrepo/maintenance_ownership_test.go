package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// namedGit runs git as maintenance ran it until it let git find the
// repository: -C <repo> --git-dir=<its git directory>, with the git of rt.
// It returns what git printed, trimmed, and git's error.
func namedGit(rt *Runtime, repo string, args ...string) (string, error) {
	gitDir, err := requireGitDir(repo)
	if err != nil {
		return "", err
	}
	out, err := gitCommand(rt, append([]string{"-C", repo, "--git-dir=" + gitDir}, args...)...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// TestMaintenanceGitRefusesARepositoryAnotherUserOwns checks that the five
// git commands of `maintenance run` let git decide whether the repository
// may be trusted. Git reads the configuration of a repository, which names
// programs it runs, and runs its hooks only when the repository belongs to
// the user or safe.directory lists it, and it makes that check when it
// discovers a repository, not when it is handed a git directory by name,
// as maintenance handed it one. pack-refs, reflog expire, repack, prune and
// fsck then ran on a repository of another user's and ran its
// reference-transaction hook, where every other git of the package was
// refused.
//
// GIT_TEST_ASSUME_DIFFERENT_OWNER makes git take every repository for
// someone else's. With it each command must come back with git's refusal in
// the form every failure of these commands has, "git <cmd>: <cause>:
// <stderr>" (fsck reports it as a check that failed, as it reports every
// exit of git that is not zero), nothing in the repository may have
// changed, and its hook must not have run. Before the variable is set the
// same commands work, and the hook runs: the test would otherwise pass on a
// git that did nothing.
func TestMaintenanceGitRefusesARepositoryAnotherUserOwns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := requireGit(t)
	prepare := func() (*Maintainer, string, string) {
		t.Helper()
		repo := t.TempDir()
		store := rt.NewStore(repo, StoreOptions{})
		if err := store.Init(ctx); err != nil {
			t.Fatalf("Init: %v", err)
		}
		maintTestWriteDocs(t, store, "owned", 0, 3)
		ran := filepath.Join(t.TempDir(), "hook-ran")
		if runtime.GOOS != "windows" {
			hook := "#!/bin/sh\necho ran >> '" + ran + "'\n"
			if err := os.MkdirAll(filepath.Join(repo, "hooks"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(repo, "hooks", "reference-transaction"), []byte(hook), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		return rt.NewMaintainer(repo), repo, ran
	}

	// The user's own repository: every command works, and pack-refs runs
	// the hook.
	own, _, ownRan := prepare()
	if err := own.PackRefs(ctx); err != nil {
		t.Fatalf("PackRefs of the user's own repository: %v", err)
	}
	if _, err := os.Stat(ownRan); err != nil && runtime.GOOS != "windows" {
		t.Fatalf("the hook of the user's own repository did not run: %v", err)
	}

	m, repo, ran := prepare()
	before := maintTestListing(t, repo)
	gitSetenv(rt, "GIT_TEST_ASSUME_DIFFERENT_OWNER=1")
	if out, err := gitCommand(rt, "-C", repo, "rev-parse", "--git-dir").CombinedOutput(); err == nil || !strings.Contains(string(out), "dubious ownership") {
		t.Skipf("this git does not know GIT_TEST_ASSUME_DIFFERENT_OWNER: %v %s", err, out)
	}
	const dubious = "fatal: detected dubious ownership in repository"
	for _, tc := range []struct {
		command string
		run     func() error
	}{
		{"pack-refs", func() error { return m.PackRefs(ctx) }},
		{"reflog", func() error { return m.ExpireReflogs(ctx, "90.days.ago") }},
		{"repack", func() error { _, err := m.Repack(ctx, false, "2.weeks.ago"); return err }},
		{"repack", func() error { _, err := m.Repack(ctx, true, "2.weeks.ago"); return err }},
		{"prune", func() error { return m.PruneLoose(ctx, "2.weeks.ago") }},
	} {
		err := tc.run()
		var exit *exec.ExitError
		if err == nil || !errors.As(err, &exit) || !strings.HasPrefix(err.Error(), "git "+tc.command+": exit status 128: "+dubious) {
			t.Errorf("%s on a repository another user owns: %v; want \"git %s: exit status 128: %s ...\"", tc.command, err, tc.command, dubious)
		}
	}
	report, err := m.CheckConnectivity(ctx)
	if err != nil || report.OK || !strings.Contains(report.Output, dubious) {
		t.Errorf("fsck on a repository another user owns: %+v, %v; want a failed check that quotes git's refusal", report, err)
	}
	if _, err := os.Stat(ran); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a hook of a repository another user owns ran (%v)", err)
	}
	if after := maintTestListing(t, repo); !slices.Equal(after, before) {
		t.Errorf("the repository git refused changed:\n before %q\n after  %q", before, after)
	}
}

// maintTestListing returns the files below dir, each with its size and its
// modification time, in order: what a command that must leave a repository
// alone may not change.
func maintTestListing(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		out = append(out, fmt.Sprintf("%s %d %s", filepath.ToSlash(path), info.Size(), info.ModTime().Format(time.RFC3339Nano)))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestMaintenanceGitSeesTheRepositoryAsItDidByName checks that letting git
// find the repository changed nothing else about the git of maintenance.
// Handed a git directory by name, git took a repository whose
// configuration declares no format version, which is every repository
// go-git created (`ledgerdb init`, a clone, a restore), for a checkout of
// its own directory, and one whose configuration declares it and says
// core.bare, as git's own init and clone write it, for bare; found by
// discovery, both are bare. A bare repository gets other defaults (a full
// repack writes the bitmap of its pack), so what maintenance leaves on
// disk would have changed for the first kind. The test builds one
// repository of each kind and asks git, started the old way and the new
// one, what it takes the repository for; then it runs the full repack of
// maintenance on the repository and the same repack, the old way, on a copy,
// and wants the same kinds of files from both. The first kind is asked
// again as a hook of a bare repository would start ledgerdb, with
// GIT_IMPLICIT_WORK_TREE=0 exported, where the named directory was bare too.
func TestMaintenanceGitSeesTheRepositoryAsItDidByName(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := requireGit(t)
	byLedger := t.TempDir()
	if err := rt.NewStore(byLedger, StoreOptions{}).Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	byGit := filepath.Join(t.TempDir(), "by-git")
	if out, err := gitCommand(rt, "init", "--quiet", "--bare", byGit).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v: %s", err, out)
	}
	config, err := os.ReadFile(filepath.Join(byGit, "config"))
	if err != nil || !strings.Contains(string(config), "repositoryformatversion") {
		t.Fatalf("the configuration git wrote declares no format version: %v %q", err, config)
	}
	version, err := rt.detectGitVersion(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, repack := repackPlan(version, true, "2.weeks.ago")
	kinds := func(dir string) []string {
		entries, err := os.ReadDir(filepath.Join(dir, "objects", "pack"))
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, entry := range entries {
			out = append(out, filepath.Ext(entry.Name()))
		}
		slices.Sort(out)
		return out
	}
	view := func(what, repo string) {
		t.Helper()
		for _, question := range []string{"--is-bare-repository", "--is-inside-work-tree", "--show-toplevel"} {
			named, namedErr := namedGit(rt, repo, "rev-parse", question)
			found, foundErr := rt.NewMaintainer(repo).git(ctx, "rev-parse", question)
			if named != found || (namedErr == nil) != (foundErr == nil) {
				t.Errorf("%s, rev-parse %s: git that finds the repository says %q (%v), git that was given it said %q (%v)",
					what, question, found, foundErr, named, namedErr)
			}
		}
	}
	for what, repo := range map[string]string{"a repository of ledgerdb init": byLedger, "a repository of git init --bare": byGit} {
		maintTestWriteDocs(t, rt.NewStore(repo, StoreOptions{}), "seen", 0, 12)
		view(what, repo)

		twin := filepath.Join(t.TempDir(), "twin")
		if err := os.CopyFS(twin, os.DirFS(repo)); err != nil {
			t.Fatal(err)
		}
		if out, err := namedGit(rt, twin, repack...); err != nil {
			t.Fatalf("%s: the repack of the copy, the old way: %v: %s", what, err, out)
		}
		if _, err := rt.NewMaintainer(repo).Repack(ctx, true, "2.weeks.ago"); err != nil {
			t.Fatalf("%s: Repack: %v", what, err)
		}
		if got, want := kinds(repo), kinds(twin); !slices.Equal(got, want) {
			t.Errorf("%s: a full repack leaves %q in objects/pack, and left %q when git was given the directory", what, got, want)
		}
	}

	gitSetenv(rt, "GIT_IMPLICIT_WORK_TREE=0")
	view("a repository of ledgerdb init, without an implicit work tree", byLedger)
}

// TestMaintenanceGitLooksNoFurtherUp checks the other half of letting git
// find the repository: git must find it in the directory it was started in
// or nowhere. requireGitDir lets a directory through that holds a HEAD and
// an objects directory; git asks for more (a refs directory), and where it
// finds no repository it looks in the directories above, so maintenance of
// a damaged repository inside another one would have packed the refs of the
// outer one. The ceiling stops that. Git compares it, as text, with the
// directory the kernel says it is in, so the directory is reached by its
// path, through a symbolic link that is its last element, and, where the
// volume ignores letter case, by a path typed in another case.
func TestMaintenanceGitLooksNoFurtherUp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := requireGit(t)
	outer := t.TempDir()
	for _, args := range [][]string{
		{"init", "--quiet", outer},
		{"-C", outer, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "--quiet", "--allow-empty", "-m", "outer"},
	} {
		if out, err := gitCommand(rt, args...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	inner := filepath.Join(outer, "Data", "ledger")
	if err := os.MkdirAll(filepath.Join(inner, "objects"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(inner, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// The control: git, left alone there, takes the outer repository.
	if out, err := gitCommand(rt, "-C", inner, "rev-parse", "--git-dir").CombinedOutput(); err != nil {
		t.Fatalf("git on its own does not find the outer repository: %v: %s", err, out)
	}
	ways := map[string]string{"its path": inner}
	if runtime.GOOS != "windows" {
		link := filepath.Join(t.TempDir(), "link")
		if err := os.Symlink(inner, link); err != nil {
			t.Fatal(err)
		}
		ways["a symbolic link"] = link
	}
	other := filepath.Join(outer, "DATA", "Ledger")
	if here, err := os.Stat(inner); err == nil {
		if there, err := os.Stat(other); err == nil && os.SameFile(here, there) {
			ways["a path in another letter case"] = other
		}
	}
	for way, dir := range ways {
		err := rt.NewMaintainer(dir).PackRefs(ctx)
		if err == nil || !strings.Contains(err.Error(), "not a git repository") {
			t.Errorf("pack-refs through %s of a directory git takes for no repository, inside one: %v; want git's \"not a git repository\"", way, err)
		}
	}
	if _, err := os.Stat(filepath.Join(outer, ".git", "packed-refs")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the refs of the outer repository were packed (%v)", err)
	}
}

// TestMaintenanceGitCommandLine pins what maintenance hands the runner: the
// option that keeps git's view of a repository go-git created, before the
// command, and the name of the command, not of the option, in the errors.
func TestMaintenanceGitCommandLine(t *testing.T) {
	t.Parallel()
	rt, record := fakeGit(t, `echo refused >&2; exit 3`)
	repo := t.TempDir()
	if err := os.Mkdir(filepath.Join(repo, "objects"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{"HEAD": "ref: refs/heads/main\n", "config": "[core]\n\tbare = true\n"} {
		if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	err := rt.NewMaintainer(repo).PackRefs(context.Background())
	if err == nil || err.Error() != "git pack-refs: exit status 3: refused" {
		t.Fatalf("PackRefs with a git that fails: %v; want \"git pack-refs: exit status 3: refused\"", err)
	}
	args, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}
	gittest.EqualStrings(t, "arguments of the git of maintenance", strings.Split(strings.TrimSuffix(string(args), "\n"), "\n"),
		[]string{"-C", repo, "--work-tree=.", "pack-refs", "--all"})
}
