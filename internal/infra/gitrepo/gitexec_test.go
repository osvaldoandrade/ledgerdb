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

	"github.com/go-git/go-git/v5/plumbing"
	truncateapp "github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestGitWorksOnItsRepositoryWhateverTheEnvironmentExports checks every
// operation that starts git while the environment of the process points git
// somewhere else, as it does when ledgerdb runs from a git hook or from a
// shell that exported GIT_DIR: backup (bundle), restore, count-objects, gc,
// truncate and a signed write must each work on the repository they were
// given, and leave the repository GIT_DIR names exactly as it was.
//
// Only maintenance used to strip these variables. With an absolute GIT_DIR
// the others worked on the other repository (a backup bundled it, a restore
// fetched into it, a signed commit landed in its object store); with a
// relative one, as hooks set it, they failed.
//
// It exports the variables with t.Setenv, which is what it tests, so it does
// not run in parallel.
func TestGitWorksOnItsRepositoryWhateverTheEnvironmentExports(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	garbage := plumbing.ComputeHash(plumbing.BlobObject, []byte("garbage 0")).String()
	loose := func(repo, id string) bool {
		_, err := os.Stat(filepath.Join(repo, "objects", id[:2], id[2:]))
		return err == nil
	}
	for _, tc := range []struct {
		name string
		env  func(other string) map[string]string
	}{
		{"absolute GIT_DIR", func(other string) map[string]string {
			return map[string]string{
				"GIT_DIR": other, "GIT_OBJECT_DIRECTORY": filepath.Join(other, "objects"),
				"GIT_WORK_TREE": other, "GIT_COMMON_DIR": other,
			}
		}},
		{"relative GIT_DIR, as a hook exports it", func(string) map[string]string {
			return map[string]string{"GIT_DIR": ".git", "GIT_INDEX_FILE": ".git/index"}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := newTestRuntime(t, gitIsolatedEnv...)
			store, target := charRepoWithDocs(t, rt, "a", "b")
			_, other := charRepoWithDocs(t, rt, "elsewhere")
			// One unreachable loose object in each: gc with "now" prunes it.
			maintTestGarbage(t, target, 1)
			maintTestGarbage(t, other, 1)
			otherRefs, otherListing := charRefs(t, other), charListing(t, other)

			// A signed write needs a key: without ssh-keygen that part is
			// left out. The key is configured before the variables are
			// exported: the git the test runs itself would obey them.
			signing := false
			if keygen, err := exec.LookPath("ssh-keygen"); err == nil {
				key := filepath.Join(t.TempDir(), "signing")
				if out, err := exec.Command(keygen, "-q", "-t", "ed25519", "-N", "", "-f", key).CombinedOutput(); err != nil {
					t.Logf("ssh-keygen: %v %s: the signed write is not checked", err, out)
				} else {
					// git config reads '\' as an escape: a Windows path goes in with '/'.
					for _, kv := range [][2]string{{"gpg.format", "ssh"}, {"user.signingkey", filepath.ToSlash(key)}} {
						if out, err := gitCommand(rt, "-C", target, "config", kv[0], kv[1]).CombinedOutput(); err != nil {
							t.Fatalf("git config: %v %s", err, out)
						}
					}
					signing = true
				}
			}
			for name, value := range tc.env(other) {
				t.Setenv(name, value)
			}

			out := t.TempDir()
			bundle, restored := filepath.Join(out, "ledger.bundle"), filepath.Join(out, "restored")
			if err := store.Bundle(ctx, bundle); err != nil {
				t.Fatalf("Bundle: %v", err)
			}
			if err := rt.RestoreBundle(ctx, bundle, restored); err != nil {
				t.Fatalf("RestoreBundle: %v", err)
			}
			if got, want := charReadMain(t, restored).hash, charReadMain(t, target).hash; got != want {
				t.Fatalf("main of the restored repository is %s, want %s, that of the repository that was backed up", got, want)
			}
			for _, id := range []string{"a", "b"} {
				if got, want := charHead(t, rt.NewStore(restored, StoreOptions{}), id), charHead(t, store, id); got == "" || got != want {
					t.Fatalf("head of %s in the restored repository = %q, want %q", id, got, want)
				}
			}

			counted, err := store.CountObjects(ctx)
			if packs := int64(len(charPacks(t, target))); err != nil || counted.PackCount != packs || counted.LooseObjects != 1 {
				t.Fatalf("CountObjects = %+v, %v; want the %d packs and the one loose object of the repository it was asked about", counted, err, packs)
			}

			execution, err := store.Truncate(ctx, truncateapp.TruncatePlan{}, "")
			if err != nil || !plumbing.IsHash(execution.PlanCommit) {
				t.Fatalf("Truncate = %+v, %v", execution, err)
			}
			if !loose(target, execution.PlanCommit) || loose(other, execution.PlanCommit) {
				t.Fatalf("the plan commit %s is not a loose object of the repository that was truncated", execution.PlanCommit)
			}

			if signing {
				tx := putTxDoc("signed", 9)
				result, err := rt.NewStore(target, StoreOptions{SignCommits: true}).PutTx(ctx, buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx))
				if err != nil {
					t.Fatalf("signed PutTx: %v", err)
				}
				if !loose(target, result.CommitHash) || loose(other, result.CommitHash) {
					t.Fatalf("the signed commit %s is not a loose object of the repository that was written", result.CommitHash)
				}
			}

			// gc last: it prunes the garbage of its repository, and only that.
			if err := store.RunGC(ctx, "now"); err != nil {
				t.Fatalf("RunGC: %v", err)
			}
			if loose(target, garbage) || !loose(other, garbage) {
				t.Fatalf("gc pruned the wrong repository: garbage left in the target: %v, in the other: %v", loose(target, garbage), loose(other, garbage))
			}
			charEqualStrings(t, "refs of the repository GIT_DIR names", charRefs(t, other), otherRefs)
			charEqualStrings(t, "directory of the repository GIT_DIR names", charListing(t, other), otherListing)
		})
	}
}

// fakeGit writes a shell script that stands for git and returns a runtime
// that starts it: the script records its arguments, one per line, in the
// file returned, then runs body. Skips the test on Windows.
func fakeGit(t *testing.T, body string) (*Runtime, string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell-script fake git is unix only")
	}
	dir := t.TempDir()
	record := filepath.Join(dir, "args")
	script := "#!/bin/sh\nfor arg in \"$@\"; do printf '%s\\n' \"$arg\"; done > '" + record + "'\n" + body + "\n"
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	rt := newTestRuntime(t)
	rt.git.bin = filepath.Join(dir, "git")
	return rt, record
}

// TestRunGitInBindsGitToTheRepository checks the command line and the
// environment the runner gives git. The command line is what it was before
// there was a runner, but for the path made absolute: the -c settings of
// the call, -C with the repository, the command; nothing names the git
// directory, which git finds itself. The environment keeps git there: the
// ceiling of its discovery is the parent of the repository as the kernel
// names it, whatever ceiling the caller exported; the variables that
// redirect git are gone, prompts are off, and the variables of the call are
// set. Every git process of the package starts here, maintenance's too, so
// this is what keeps each of them on its repository.
func TestRunGitInBindsGitToTheRepository(t *testing.T) {
	t.Parallel()
	rt, record := fakeGit(t, `echo "dir=${GIT_DIR-unset} objects=${GIT_OBJECT_DIRECTORY-unset} prompt=$GIT_TERMINAL_PROMPT who=$GIT_AUTHOR_NAME ceiling=$GIT_CEILING_DIRECTORIES"`)
	gitSetenv(rt, "GIT_DIR=/somewhere/else", "git_object_directory=/somewhere/else/objects", "GIT_TERMINAL_PROMPT=1", "GIT_CEILING_DIRECTORIES=/of/the/caller")
	bare := t.TempDir()
	checkout := t.TempDir()
	if err := os.Mkdir(filepath.Join(checkout, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	// The parent of a directory as the kernel names it: the temporary
	// directory of a test is spelled as stored, behind links at most.
	parent := func(dir string) string {
		resolved, err := filepath.EvalSymlinks(dir)
		if err != nil {
			t.Fatal(err)
		}
		return physicalCeiling + filepath.Dir(resolved)
	}
	for _, tc := range []struct {
		repo    string
		ceiling string
	}{
		{bare, parent(bare)},
		{checkout, parent(checkout)},
		{bare + string(filepath.Separator) + "." + string(filepath.Separator), parent(bare)},
	} {
		call := gitCall{extras: gitFsyncObject | gitAsLedger}
		out, err := rt.runGitIn(context.Background(), tc.repo, call, "commit-tree", "-m", "two words")
		if err != nil {
			t.Fatalf("runGitIn(%s): %v", tc.repo, err)
		}
		args, err := os.ReadFile(record)
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"-c", "core.fsync=loose-object", "-c", "core.fsyncMethod=fsync", "-C", filepath.Clean(tc.repo), "commit-tree", "-m", "two words"}
		charEqualStrings(t, "arguments of git for "+tc.repo, strings.Split(strings.TrimSuffix(string(args), "\n"), "\n"), want)
		// On Windows variables match in any case; elsewhere the lower-case
		// one is another variable, and is stripped all the same.
		if got, want := strings.TrimSpace(out.stdout), "dir=unset objects=unset prompt=0 who=ledgerdb ceiling="+tc.ceiling; got != want {
			t.Fatalf("environment of git for %s:\n got %q\nwant %q", tc.repo, got, want)
		}
	}
}

// TestGitRefusesARepositoryAnotherUserOwns checks that every git the
// package starts on a repository, maintenance's five commands among them,
// lets git decide whether the repository may be trusted: git reads the
// configuration of a
// repository, which names programs it runs (gpg.program, core.sshCommand,
// the hooks), only when the repository belongs to the user or
// safe.directory lists it, and it makes that check when it discovers a
// repository, not when it is handed a git directory by name. A runner that
// named the git directory, as this one did for a while and maintenance had
// always done, switched the check off.
//
// GIT_TEST_ASSUME_DIFFERENT_OWNER makes git take every repository for
// someone else's. With it in the environment of the runtime, each kind of
// call must come back with git's refusal: "detected dubious ownership" from
// the commands that need a repository, and from the two that can do without
// one (bundle create, bundle verify) the words git has for no repository at
// all. fsck reports the refusal as a check that failed, as it reports every
// exit of git that is not zero.
func TestGitRefusesARepositoryAnotherUserOwns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := requireGit(t)
	store, repo := charRepoWithDocs(t, rt, "a", "b")
	bundle := filepath.Join(t.TempDir(), "ledger.bundle")
	if err := store.Bundle(ctx, bundle); err != nil {
		t.Fatalf("Bundle of a repository of the user's own: %v", err)
	}
	maintTestGarbage(t, repo, 1)
	main := charReadMain(t, repo).hash

	gitSetenv(rt, "GIT_TEST_ASSUME_DIFFERENT_OWNER=1")
	if out, err := gitCommand(rt, "-C", repo, "rev-parse", "--git-dir").CombinedOutput(); err == nil || !strings.Contains(string(out), "dubious ownership") {
		t.Skipf("this git does not know GIT_TEST_ASSUME_DIFFERENT_OWNER: %v %s", err, out)
	}
	const dubious = "detected dubious ownership in repository"
	signed := putTxDoc("signed", 9)
	for _, tc := range []struct {
		name, refusal string
		run           func() error
	}{
		{"count-objects (stats)", dubious, func() error { _, err := store.CountObjects(ctx); return err }},
		{"gc", dubious, func() error { return store.RunGC(ctx, "") }},
		{"commit-tree (truncate)", dubious, func() error {
			_, err := store.Truncate(ctx, truncateapp.TruncatePlan{}, "")
			return err
		}},
		{"commit-tree (signed write)", dubious, func() error {
			write := buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, signed.Collection, signed.DocID), signed)
			_, err := rt.NewStore(repo, StoreOptions{SignCommits: true}).PutTx(ctx, write)
			return err
		}},
		{"push (fallback)", dubious, func() error { return rt.pushWithSystemGit(ctx, repo, mainPushRefSpec) }},
		{"fetch (fallback)", dubious, func() error { return rt.fetchWithSystemGit(ctx, repo) }},
		{"bundle create (backup)", "Need a repository to create a bundle", func() error {
			return store.Bundle(ctx, filepath.Join(t.TempDir(), "refused.bundle"))
		}},
		{"bundle verify (restore)", "need a repository to verify a bundle", func() error {
			return rt.RestoreBundle(ctx, bundle, filepath.Join(t.TempDir(), "restored"))
		}},
		{"fetch from a bundle, symbolic-ref (restore, after the verification)", dubious, func() error {
			if _, err := rt.runGitIn(ctx, repo, gitCall{label: "fetch from bundle"}, "fetch", bundle, "refs/*:refs/*"); err == nil || !strings.Contains(err.Error(), dubious) {
				return fmt.Errorf("the fetch was not refused: %v", err)
			}
			_, err := rt.runGitIn(ctx, repo, gitCall{label: "set HEAD"}, "symbolic-ref", "HEAD", "refs/heads/main")
			return err
		}},
	} {
		if err := tc.run(); err == nil || !strings.Contains(err.Error(), tc.refusal) {
			t.Errorf("%s on a repository another user owns: %v; want git's refusal, %q", tc.name, err, tc.refusal)
		}
	}
	if got := charReadMain(t, repo).hash; got != main {
		t.Fatalf("main moved from %s to %s in a repository git refused", main, got)
	}

	m := rt.NewMaintainer(repo)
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
		if err := tc.run(); err == nil || !strings.HasPrefix(err.Error(), "git "+tc.command+": exit status 128: fatal: "+dubious) {
			t.Errorf("%s of maintenance on a repository another user owns: %v; want \"git %s: exit status 128: fatal: %s ...\"", tc.command, err, tc.command, dubious)
		}
	}
	if report, err := m.CheckConnectivity(ctx); err != nil || report.OK || !strings.Contains(report.Output, dubious) {
		t.Errorf("fsck of maintenance on a repository another user owns: %+v, %v; want a failed check that quotes git's refusal", report, err)
	}
	if got := charReadMain(t, repo).hash; got != main {
		t.Fatalf("main moved from %s to %s in a repository git refused", main, got)
	}
}

// TestGitLooksForItsRepositoryNoFurtherUp checks the other half of letting
// git discover its repository: started in a directory that holds none, git
// must say so and not work on a repository that happens to enclose the
// directory, as it does on its own (the control of the test). The ceiling
// the runner sets is compared by git, as text, with the directory the
// kernel says git is in, so the test reaches the directory three ways: by
// its path, through a symbolic link that is its last element (the parent of
// the link is not the parent of the directory), and, where the volume
// ignores letter case, by a path typed in another case. A backup, the one
// operation that starts git without having opened the repository first,
// must fail there too and write no bundle: it used to bundle the enclosing
// repository. The root of a file system has no parent: its ceiling is the
// root, and git finds nothing above it.
func TestGitLooksForItsRepositoryNoFurtherUp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := requireGit(t)
	enclosing := t.TempDir()
	for _, args := range [][]string{
		{"init", "--quiet", enclosing},
		{"-C", enclosing, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "--quiet", "--allow-empty", "-m", "enclosing"},
	} {
		if out, err := gitCommand(rt, args...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	inner := filepath.Join(enclosing, "Data", "ledger")
	if err := os.MkdirAll(inner, 0o755); err != nil {
		t.Fatal(err)
	}
	// The control: git, left alone, takes the enclosing repository.
	if out, err := gitCommand(rt, "-C", inner, "rev-parse", "--git-dir").CombinedOutput(); err != nil {
		t.Fatalf("git on its own does not find the enclosing repository: %v: %s", err, out)
	}

	ways := map[string]string{"its path": inner}
	if runtime.GOOS != "windows" {
		link := filepath.Join(t.TempDir(), "link")
		if err := os.Symlink(inner, link); err != nil {
			t.Fatal(err)
		}
		ways["a symbolic link"] = link
	}
	other := filepath.Join(enclosing, "DATA", "Ledger")
	if here, err := os.Stat(inner); err == nil {
		if there, err := os.Stat(other); err == nil && os.SameFile(here, there) {
			ways["a path in another letter case"] = other
		}
	}
	for way, dir := range ways {
		out, err := rt.runGitIn(ctx, dir, gitCall{}, "rev-parse", "--git-dir")
		if err == nil || !strings.Contains(err.Error(), "not a git repository") {
			t.Errorf("git started through %s of a directory inside a repository: %q, %v; want \"not a git repository\"", way, out.stdout, err)
		}
		bundle := filepath.Join(t.TempDir(), "enclosing.bundle")
		err = rt.NewStore(dir, StoreOptions{}).Bundle(ctx, bundle)
		if _, statErr := os.Stat(bundle); err == nil || !strings.Contains(err.Error(), "Need a repository to create a bundle") || statErr == nil {
			t.Errorf("Bundle through %s of a directory inside a repository: %v (bundle written: %v); want git's refusal and no bundle", way, err, statErr == nil)
		}
	}

	root := filepath.VolumeName(enclosing) + string(filepath.Separator)
	if got, want := gitCeiling(root), "GIT_CEILING_DIRECTORIES="+physicalCeiling+root; got != want {
		t.Errorf("ceiling of the root: %q, want %q", got, want)
	}
	if _, err := os.Stat(filepath.Join(root, ".git")); err != nil {
		if out, err := rt.runGitIn(ctx, root, gitCall{}, "rev-parse", "--git-dir"); err == nil || !strings.Contains(err.Error(), "not a git repository") {
			t.Errorf("git started in the root: %q, %v; want \"not a git repository\"", out.stdout, err)
		}
	}
}

// TestGitTreatsTheRepositoryAsItsDiscoveryDid checks what git concludes
// about the repository the runner starts it in, which is what it always
// concluded when it found the repository itself: one that is its own git
// directory, as `ledgerdb init` and clone create them, is bare, and a
// checkout has its work tree. A git directory given by name is another
// matter: the configuration go-git writes declares no format version, and
// git then takes the working directory as the work tree of the directory it
// was given, whatever core.bare says. While the runner named the git
// directory, every LedgerDB repository was a checkout to git, and gc, which
// writes the bitmap of its pack in a bare repository only, stopped writing
// it. The test runs gc on a repository through the store and, on a copy of
// it, as git itself runs it from inside the repository, and wants the same
// kinds of files from both. Maintenance, which named the git directory
// until it needed git's ownership check, still has git take such a
// repository for what a named directory made it (asNamedGitDir).
func TestGitTreatsTheRepositoryAsItsDiscoveryDid(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := requireGit(t)
	store, repo := charRepoWithDocs(t, rt, "a", "b", "c")
	ask := func(dir string, question string) string {
		out, err := rt.runGitIn(ctx, dir, gitCall{}, "rev-parse", question)
		if err != nil {
			t.Fatalf("rev-parse %s in %s: %v", question, dir, err)
		}
		return strings.TrimSpace(out.stdout)
	}
	if bare, inside := ask(repo, "--is-bare-repository"), ask(repo, "--is-inside-work-tree"); bare != "true" || inside != "false" {
		t.Fatalf("git on a repository of `ledgerdb init`: bare %s, inside a work tree %s; want true, false", bare, inside)
	}
	checkout := t.TempDir()
	if out, err := gitCommand(rt, "init", "--quiet", checkout).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, out)
	}
	top, err := filepath.EvalSymlinks(checkout)
	if err != nil {
		t.Fatal(err)
	}
	if bare, tree := ask(checkout, "--is-bare-repository"), ask(checkout, "--show-toplevel"); bare != "false" || filepath.Clean(tree) != top {
		t.Fatalf("git on a checkout: bare %s, work tree %s; want false, %s", bare, tree, top)
	}
	// Maintenance is the exception, as found: the git it handed the git
	// directory took a repository of `ledgerdb init` for a checkout of its
	// own directory, and the git it starts now is told to do the same.
	if bare, err := rt.NewMaintainer(repo).git(ctx, "rev-parse", "--is-bare-repository"); err != nil || bare != "false" {
		t.Fatalf("the git of maintenance on a repository of `ledgerdb init`: bare %s, %v; want false, as it always was", bare, err)
	}

	// What gc leaves, by kind of file: git's own run on a copy first.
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
	twin := filepath.Join(t.TempDir(), "twin")
	if err := os.CopyFS(twin, os.DirFS(repo)); err != nil {
		t.Fatal(err)
	}
	own := gitCommand(rt, "gc", "--quiet")
	own.Dir = twin
	if out, err := own.CombinedOutput(); err != nil {
		t.Fatalf("git gc in the copy: %v: %s", err, out)
	}
	if err := store.RunGC(ctx, ""); err != nil {
		t.Fatalf("RunGC: %v", err)
	}
	charEqualStrings(t, "files gc leaves in objects/pack", kinds(repo), kinds(twin))
}

// TestRunGitReportsTheContextThatEndedIt checks that a git process the
// context killed is reported as the context's error behind the label of the
// command, not as "signal: killed": callers and the CLI tell a cancelled
// operation from a failed one by it. Only maintenance used to.
func TestRunGitReportsTheContextThatEndedIt(t *testing.T) {
	t.Parallel()
	rt, _ := fakeGit(t, "exec sleep 30")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := rt.runGitIn(ctx, t.TempDir(), gitCall{label: "git gc"}, "gc", "--quiet")
	if !errors.Is(err, context.DeadlineExceeded) || err.Error() != "git gc: context deadline exceeded" {
		t.Fatalf("git ended by its context: %v; want \"git gc: context deadline exceeded\"", err)
	}
	if elapsed := time.Since(started); elapsed > 20*time.Second {
		t.Fatalf("the runner waited %v for a git its context had ended", elapsed)
	}

	// A git that fails on its own is reported with what it wrote, and its
	// exit status stays in the chain.
	rt, _ = fakeGit(t, "echo 'fatal: not today' >&2; exit 3")
	_, err = rt.runGit(context.Background(), gitCall{}, "version")
	var exit *exec.ExitError
	if !errors.As(err, &exit) || err.Error() != "git version: exit status 3: fatal: not today" {
		t.Fatalf("git that failed: %v", err)
	}
}

// TestGitErrorsKeepTheWordsOfEachCall pins the error text of every call that
// starts git, for a git that fails and for a git that never starts: one
// runner starts them all, and each must still say what it always said.
//
//   - git's stderr is quoted whole, however long, by every call but those of
//     maintenance, which cut it at 8 KiB (fsck of a damaged repository can
//     name every broken object);
//   - `git version` words its failure itself, and ends with ": " when git
//     wrote nothing;
//   - push, fetch and clone through the git binary return the context's
//     error itself when the context has ended before git starts.
func TestGitErrorsKeepTheWordsOfEachCall(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("stderr longer than 8 KiB", func(t *testing.T) {
		t.Parallel()
		long := strings.Repeat("x", maxFsckOutput+1000)
		rt, _ := fakeGit(t, "printf '%s' '"+long+"' >&2; exit 1")
		repo := newBareRepo(t)
		store, maintainer := rt.NewStore(repo, StoreOptions{SignCommits: true}), rt.NewMaintainer(repo)
		out := t.TempDir()
		whole, cut := ": exit status 1: "+long, ": exit status 1: "+long[:maxFsckOutput]+"...(truncated)"
		for _, tc := range []struct {
			want string
			call func() error
		}{
			{"git count-objects" + whole, func() error { _, err := store.CountObjects(ctx); return err }},
			{"git bundle" + whole, func() error { return store.Bundle(ctx, filepath.Join(out, "ledger.bundle")) }},
			{"verify bundle" + whole, func() error {
				return rt.RestoreBundle(ctx, filepath.Join(out, "ledger.bundle"), filepath.Join(out, "restored"))
			}},
			{"git gc" + whole, func() error { return store.RunGC(ctx, "") }},
			{"git commit-tree" + whole, func() error {
				_, err := store.commitTree(ctx, plumbing.ZeroHash, nil, "01TX", ledgerCommit(time.Now()), 0)
				return err
			}},
			{"git push" + whole, func() error { return rt.pushWithSystemGit(ctx, repo, mainPushRefSpec) }},
			{"git fetch" + whole, func() error { return rt.fetchWithSystemGit(ctx, repo) }},
			{"git clone" + whole, func() error { return rt.cloneWithSystemGit(ctx, "file:///nowhere.git", filepath.Join(out, "clone")) }},
			{"git version" + whole, func() error { _, err := rt.detectGitVersion(ctx); return err }},
			{"fetch from bundle" + whole, func() error {
				// A git that verifies the bundle and fails to fetch from it.
				second, _ := fakeGit(t, "case \" $* \" in *\" verify \"*) exit 0;; esac; printf '%s' '"+long+"' >&2; exit 1")
				return second.RestoreBundle(ctx, filepath.Join(out, "ledger.bundle"), filepath.Join(out, "fetched"))
			}},
			{"git commit-tree" + whole, func() error {
				// The plan commit of a truncate, in a repository with a commit.
				written, _ := charRepoWithDocs(t, rt, "a")
				_, err := written.Truncate(ctx, truncateapp.TruncatePlan{}, "")
				return err
			}},
			{"git pack-refs" + cut, func() error { return maintainer.PackRefs(ctx) }},
			{"git reflog" + cut, func() error { return maintainer.ExpireReflogs(ctx, "now") }},
			{"git prune" + cut, func() error { return maintainer.PruneLoose(ctx, "now") }},
		} {
			label := tc.want[:strings.Index(tc.want, ":")]
			var exit *exec.ExitError
			if err := tc.call(); err == nil || err.Error() != tc.want || !errors.As(err, &exit) {
				t.Errorf("%s: error of %d bytes, want %d: %.60s...", label, len(fmt.Sprint(err)), len(tc.want), fmt.Sprint(err))
			}
		}
	})

	t.Run("git version that fails without a word", func(t *testing.T) {
		t.Parallel()
		rt, _ := fakeGit(t, "exit 1")
		if _, err := rt.detectGitVersion(ctx); err == nil || err.Error() != "git version: exit status 1: " {
			t.Fatalf("detectGitVersion: %q; want %q", fmt.Sprint(err), "git version: exit status 1: ")
		}
		// A context that has ended before git starts is worded the same way.
		ended, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := rt.detectGitVersion(ended); !errors.Is(err, context.Canceled) || err.Error() != "git version: context canceled: " {
			t.Fatalf("detectGitVersion with a context that has ended: %q", fmt.Sprint(err))
		}
	})

	t.Run("remote command whose context has ended", func(t *testing.T) {
		t.Parallel()
		rt, record := fakeGit(t, "")
		ended, cancel := context.WithCancel(ctx)
		cancel()
		dir := t.TempDir()
		for name, call := range map[string]func() error{
			"push":  func() error { return rt.pushWithSystemGit(ended, dir, mainPushRefSpec) },
			"fetch": func() error { return rt.fetchWithSystemGit(ended, dir) },
			"clone": func() error { return rt.cloneWithSystemGit(ended, "file:///nowhere.git", filepath.Join(dir, "clone")) },
		} {
			if err := call(); err != context.Canceled {
				t.Errorf("%s through git with a context that has ended: %v; want context.Canceled itself", name, err)
			}
		}
		if _, err := os.Stat(record); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("git was started although the context had ended: %v", err)
		}
	})
}

// TestRunnerDoesNotWaitForWhatGitLeftBehind runs a git that starts a process
// of its own, which stays behind with the output of git still open, as a
// credential or ssh helper does, and as the children of a git that was
// killed do. The runner read that output until its last writer closed it:
// a git that had exited, or that the context had killed, held the call for
// as long as the process it left lived. It now stops reading a moment
// after git is gone: a git that exited well is a success with what it
// wrote, and one the context ended fails with the error of the context.
func TestRunnerDoesNotWaitForWhatGitLeftBehind(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	left, _ := fakeGit(t, "sleep 60 &\necho written before git left")
	left.git.waitDelay = 200 * time.Millisecond
	started := time.Now()
	out, err := left.runGit(ctx, gitCall{}, "version")
	if err != nil || strings.TrimSpace(out.stdout) != "written before git left" {
		t.Fatalf("a git that exited well and left a process behind: %q, %v", out.stdout, err)
	}
	if elapsed := time.Since(started); elapsed > 15*time.Second {
		t.Fatalf("the runner waited %v for a process git left behind", elapsed)
	}

	killed, _ := fakeGit(t, "sleep 60 &\nsleep 60")
	killed.git.waitDelay = 200 * time.Millisecond
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	started = time.Now()
	_, err = killed.runGit(short, gitCall{}, "version")
	if !errors.Is(err, context.DeadlineExceeded) || err.Error() != "git version: context deadline exceeded" {
		t.Fatalf("a git the context ended: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 15*time.Second {
		t.Fatalf("the runner waited %v for the children of a git it had killed", elapsed)
	}

	// A git that leaves nothing behind is not held by the delay.
	plain, _ := fakeGit(t, "echo plain")
	plain.git.waitDelay = time.Hour
	if out, err := plain.runGit(ctx, gitCall{}, "version"); err != nil || strings.TrimSpace(out.stdout) != "plain" {
		t.Fatalf("a plain git: %q, %v", out.stdout, err)
	}
}
