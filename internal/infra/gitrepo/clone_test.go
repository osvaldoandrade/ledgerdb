package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
	"golang.org/x/crypto/ssh/knownhosts"
)

// TestCloneOfShardedRepositoryReadsDocuments reproduces end to end the bug
// fixed in #129 (missing db.yaml): db.yaml is not part of git, so a clone of
// a sharded repository used to come up without it, be read as the legacy
// flat layout and miss every document. The clone must write a db.yaml with
// the detected layout and history mode (sharded, append), named after the
// clone's directory, and the document must read through the manifest the
// clone then loads, with the source's head.
func TestCloneOfShardedRepositoryReadsDocuments(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	src := initFormatTestRepo(t)
	putFormatTestDoc(t, src, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	wantHead, _, err := NewStore(src).LoadStreamHead(ctx, domain.StreamPath(domain.StreamLayoutSharded, "users", "u1"))
	if err != nil || wantHead == "" {
		t.Fatalf("source head: %q, %v", wantHead, err)
	}

	dst := filepath.Join(t.TempDir(), "clone")
	if err := testRuntime.Clone(ctx, src, dst); err != nil {
		t.Fatalf("Clone: %v", err)
	}

	file, err := ReadManifestFile(dst)
	if err != nil {
		t.Fatalf("ReadManifestFile: %v", err)
	}
	if !file.Exists || file.Manifest.StreamLayout != domain.StreamLayoutSharded || file.Manifest.HistoryMode != domain.HistoryModeAppend {
		t.Fatalf("expected clone to write db.yaml with sharded/append, got %+v", file)
	}
	if file.Manifest.Name != "clone" {
		t.Fatalf("expected manifest name from the clone directory, got %q", file.Manifest.Name)
	}

	manifest, err := NewStore(dst).LoadManifest(context.Background())
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	gotHead, _, err := NewStore(dst).LoadStreamHead(ctx, domain.StreamPath(manifest.StreamLayout, "users", "u1"))
	if err != nil {
		t.Fatalf("LoadStreamHead on clone: %v", err)
	}
	if gotHead != wantHead {
		t.Fatalf("document not readable through the clone's manifest: head %q, want %q", gotHead, wantHead)
	}
}

// TestCloneRefusesACollectionGitTakesForItsDirectory checks that a clone
// refuses what a fetch and a sync refuse to bring into a repository
// (TestSyncRefusesACollectionGitTakesForItsDirectory): an origin whose main
// holds, under documents/ or under state/, a collection named as git names
// its own directory, whose documents can never be read back and which
// breaks `integrity verify` and `stats` for the whole repository. The clone
// fails with the error of the fetch, and leaves nothing at its path, as a
// clone whose copy fails does. Before, the clone copied such a main without
// a look: the one way left to get the collection into a repository.
func TestCloneRefusesACollectionGitTakesForItsDirectory(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct{ path, name string }{
		{"documents/.GIT/DOC_x/HEAD", ".GIT"},
		{"state/.git/DOC_x/HEAD", ".git"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()
			src := initFormatTestRepo(t)
			putFormatTestDoc(t, src, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
			repo, err := git.PlainOpen(src)
			if err != nil {
				t.Fatal(err)
			}
			syncTestCommitTree(t, src, []treeEdit{{Path: tc.path, Hash: blobFor(t, repo.Storer, "tx/current.txpb\n"), Mode: filemode.Regular}})

			dst := filepath.Join(t.TempDir(), "clone")
			err = testRuntime.Clone(ctx, src, dst)
			want := fmt.Sprintf("origin's main holds the collection %q, which git takes for its own directory: invalid collection name", tc.name)
			if !errors.Is(err, domain.ErrInvalidCollectionName) || err.Error() != want {
				t.Fatalf("Clone of an origin with the collection: %v; want %q", err, want)
			}
			if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the refused clone left something at %s (%v)", dst, err)
			}

			// Nothing is in the way of a clone to the same path.
			plain := initFormatTestRepo(t)
			putFormatTestDoc(t, plain, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
			if err := testRuntime.Clone(ctx, plain, dst); err != nil {
				t.Fatalf("Clone of an origin without the collection, to the same path: %v", err)
			}
			if file, err := ReadManifestFile(dst); err != nil || !file.Exists {
				t.Fatalf("db.yaml of the clone that followed: %+v, %v", file, err)
			}
		})
	}
}

// TestCloneOfFlatAmendRepositoryWritesDetectedManifest checks that the
// db.yaml a clone writes comes from detection, not from the defaults: a
// flat, amend-mode source gives a flat, amend-mode db.yaml. The defaults
// (sharded, append) would make the clone read the wrong paths and write in
// the wrong mode.
func TestCloneOfFlatAmendRepositoryWritesDetectedManifest(t *testing.T) {
	t.Parallel()
	src := initFormatTestRepo(t)
	putFormatTestDoc(t, src, domain.StreamLayoutFlat, domain.HistoryModeAmend, "users", "u1")

	dst := filepath.Join(t.TempDir(), "clone")
	if err := testRuntime.Clone(context.Background(), src, dst); err != nil {
		t.Fatalf("Clone: %v", err)
	}
	file, err := ReadManifestFile(dst)
	if err != nil {
		t.Fatalf("ReadManifestFile: %v", err)
	}
	if file.Manifest.StreamLayout != domain.StreamLayoutFlat || file.Manifest.HistoryMode != domain.HistoryModeAmend {
		t.Fatalf("expected flat/amend, got %+v", file.Manifest)
	}
}

// LedgerDB only writes refs/heads/main, but a hosted remote can default to
// another branch; the clone must still expose main locally.
func TestCloneCreatesMainWhenRemoteDefaultBranchDiffers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	src := initFormatTestRepo(t)
	putFormatTestDoc(t, src, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	commitFormatTestFiles(t, src, "refs/heads/other", map[string]string{"README.md": "default branch"})
	setCloneTestHead(t, src, "refs/heads/other")

	srcMain := cloneTestRefHash(t, src, mainRefName)
	dst := filepath.Join(t.TempDir(), "clone")
	if err := testRuntime.Clone(ctx, src, dst); err != nil {
		t.Fatalf("Clone: %v", err)
	}
	if got := cloneTestRefHash(t, dst, mainRefName); got != srcMain {
		t.Fatalf("expected local main %s, got %s", srcMain, got)
	}
	file, err := ReadManifestFile(dst)
	if err != nil || file.Manifest.StreamLayout != domain.StreamLayoutSharded {
		t.Fatalf("expected sharded db.yaml, got %+v, %v", file, err)
	}
}

// A remote without main (not written by LedgerDB yet) still clones through
// its HEAD, as before; with no documents the defaults are recorded.
func TestCloneOfRemoteWithoutMainFallsBackToItsHead(t *testing.T) {
	t.Parallel()
	src := initFormatTestRepo(t)
	other := commitFormatTestFiles(t, src, "refs/heads/other", map[string]string{"README.md": "not a ledger yet"})
	setCloneTestHead(t, src, "refs/heads/other")

	dst := filepath.Join(t.TempDir(), "clone")
	if err := testRuntime.Clone(context.Background(), src, dst); err != nil {
		t.Fatalf("Clone: %v", err)
	}
	if got := cloneTestRefHash(t, dst, "refs/heads/other"); got != other {
		t.Fatalf("expected the remote HEAD branch to be cloned, got %s", got)
	}
	file, err := ReadManifestFile(dst)
	if err != nil {
		t.Fatalf("ReadManifestFile: %v", err)
	}
	if !file.Exists || file.Manifest.StreamLayout != domain.DefaultStreamLayout || file.Manifest.HistoryMode != domain.DefaultHistoryMode {
		t.Fatalf("expected default db.yaml, got %+v", file)
	}
}

// TestCloneOfMissingRemoteLeavesNothingBehind checks that a clone that
// fails, here because the remote does not exist, leaves no directory at the
// destination, so the same command can be run again without first deleting
// a half-made clone.
func TestCloneOfMissingRemoteLeavesNothingBehind(t *testing.T) {
	t.Parallel()
	dst := filepath.Join(t.TempDir(), "clone")
	if err := testRuntime.Clone(context.Background(), filepath.Join(t.TempDir(), "missing"), dst); err == nil {
		t.Fatal("expected an error cloning a missing remote")
	}
	if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no clone directory after a failed clone, got %v", err)
	}
}

// TestCloneResolvesRelativeTarget checks how Clone reads its target, the
// path the clone use case passes as the user wrote it (trimmed, or the last
// component of the URL): a relative path is resolved against the working
// directory of the process and cleaned ("." and ".." elements, doubled and
// trailing separators), and the clone, its db.yaml and its handle use the
// absolute path; "." and ".." resolve to directories that exist, which a
// clone refuses (a URL ending in "/." or "/.." derives them). The clone use
// case resolved the target before the adapter did; this pins the same
// results where the resolution now happens.
func TestCloneResolvesRelativeTarget(t *testing.T) {
	ctx := context.Background()
	src := initFormatTestRepo(t)
	putFormatTestDoc(t, src, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "u1")
	wantHead, _, err := NewStore(src).LoadStreamHead(ctx, stream)
	if err != nil || wantHead == "" {
		t.Fatalf("source head: %q, %v", wantHead, err)
	}
	wd := t.TempDir()
	t.Chdir(wd)

	for _, tc := range []struct{ target, dir string }{
		{"clone", "clone"},
		{"." + string(filepath.Separator) + "nested" + string(filepath.Separator) + ".." + string(filepath.Separator) + "copy" + string(filepath.Separator), "copy"},
	} {
		if err := testRuntime.Clone(ctx, src, tc.target); err != nil {
			t.Fatalf("Clone into %q: %v", tc.target, err)
		}
		dst := filepath.Join(wd, tc.dir)
		if file, err := ReadManifestFile(dst); err != nil || !file.Exists || file.Manifest.Name != tc.dir {
			t.Fatalf("db.yaml of the clone into %q = %+v, %v; want one named %q in %s", tc.target, file, err, tc.dir, dst)
		}
		if got, _, err := NewStore(dst).LoadStreamHead(ctx, stream); err != nil || got != wantHead {
			t.Fatalf("head read in %s = %q, %v; want %q", dst, got, err, wantHead)
		}
		if bundleTestHandleOpen(t, tc.target) {
			t.Fatalf("Clone into %q cached a handle under the relative spelling", tc.target)
		}
	}
	gittest.EqualStrings(t, "working directory after the clones", cloneTestEntries(t, wd), []string{"clone/", "copy/"})

	for _, target := range []string{".", ".."} {
		if err := testRuntime.Clone(ctx, src, target); !errors.Is(err, os.ErrExist) || err.Error() != "clone path already exists: file already exists" {
			t.Fatalf("Clone into %q: %v; want the existing directory refused", target, err)
		}
	}
}

// TestCloneWithoutWorkingDirectory checks the one error of resolving the
// target: when the working directory cannot be named (here it was removed),
// a relative target fails with "resolve repo path: <cause>", the cause
// wrapped, before anything is created. Where the system still names a
// removed working directory (macOS does) the failure cannot be produced and
// the test is skipped; Windows does not let a process remove its working
// directory.
func TestCloneWithoutWorkingDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not let a process remove its working directory")
	}
	ctx := context.Background()
	src := initFormatTestRepo(t)
	gone := filepath.Join(t.TempDir(), "gone")
	if err := os.Mkdir(gone, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(gone)
	if err := os.Remove(gone); err != nil {
		t.Skipf("cannot remove the working directory: %v", err)
	}
	_, cause := os.Getwd()
	if cause == nil {
		t.Skip("this system still names a removed working directory")
	}
	err := testRuntime.Clone(ctx, src, "clone")
	if want := "resolve repo path: " + cause.Error(); err == nil || err.Error() != want || errors.Unwrap(err) == nil {
		t.Fatalf("Clone without a working directory: %v; want %q, wrapping its cause", err, want)
	}
	if entries, err := os.ReadDir(filepath.Dir(gone)); err != nil || len(entries) != 0 {
		t.Fatalf("a clone that could not resolve its target created %v (%v)", entries, err)
	}
}

// cloneTestEntries lists the entries right below dir, sorted, directories with
// a trailing "/"; a directory that cannot be read fails the test.
//
// Time: O(e·log e) | Space: O(e), where e is the number of entries.
func cloneTestEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() {
			name += "/"
		}
		names = append(names, name)
	}
	return names
}

// TestCloneOfAmbiguousRepositoryKeepsCloneAndExplains checks a clone of a
// repository with documents in both layouts: Clone fails with
// domain.ErrFormatAmbiguous and a hint that names `repair manifest` and the
// clone's path, keeps the cloned repository for that repair, and writes no
// db.yaml, since a guess would hide the documents of the other layout.
func TestCloneOfAmbiguousRepositoryKeepsCloneAndExplains(t *testing.T) {
	t.Parallel()
	src := initFormatTestRepo(t)
	putFormatTestDoc(t, src, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	putFormatTestDoc(t, src, domain.StreamLayoutFlat, domain.HistoryModeAppend, "orders", "o1")

	dst := filepath.Join(t.TempDir(), "clone")
	err := testRuntime.Clone(context.Background(), src, dst)
	if !errors.Is(err, domain.ErrFormatAmbiguous) {
		t.Fatalf("expected ErrFormatAmbiguous, got %v", err)
	}
	if !strings.Contains(err.Error(), "repair manifest") || !strings.Contains(err.Error(), dst) {
		t.Fatalf("expected a repair hint naming the clone path, got %v", err)
	}
	if _, err := git.PlainOpen(dst); err != nil {
		t.Fatalf("expected the cloned repository to be kept for repair: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dst, "db.yaml")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no db.yaml for an ambiguous clone, got %v", err)
	}
}

// When go-git cannot authenticate, Clone retries with the git binary and ends
// up with the repository a go-git clone gives: bare, one local branch that
// HEAD names and that tracks origin, every remote branch under
// refs/remotes/origin/, every tag, LedgerDB's git settings, db.yaml and
// readable documents. The failed go-git attempt leaves a partial directory
// behind, and git runs with a global configuration that would change the
// layout if Clone let it.
func TestCloneFallsBackToSystemGit(t *testing.T) {
	rt := requireGitInEnv(t)
	ctx := context.Background()
	templates := filepath.Join(t.TempDir(), "templates")
	if err := os.MkdirAll(filepath.Join(templates, "hooks"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(templates, "hooks", "pre-push"), []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	globalConfig := filepath.Join(t.TempDir(), "gitconfig")
	// git config reads '\' as an escape: Windows paths go in with '/'.
	settings := "[init]\n\tdefaultRefFormat = reftable\n\ttemplateDir = " + filepath.ToSlash(templates) +
		"\n[clone]\n\tdefaultRemoteName = upstream\n"
	if err := os.WriteFile(globalConfig, []byte(settings), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_CONFIG_GLOBAL", globalConfig)

	cases := []struct {
		name    string
		setup   func(t *testing.T, src string)
		docHead bool // the source holds the document users/u1 on main
	}{
		{
			name: "remote HEAD on another branch",
			setup: func(t *testing.T, src string) {
				putFormatTestDoc(t, src, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
				commitFormatTestFiles(t, src, "refs/heads/other", map[string]string{"README.md": "default branch"})
				commitFormatTestFiles(t, src, "refs/tags/v1", map[string]string{"NOTES.md": "tagged"})
				setCloneTestHead(t, src, "refs/heads/other")
			},
			docHead: true,
		},
		{
			name: "remote without main",
			setup: func(t *testing.T, src string) {
				commitFormatTestFiles(t, src, "refs/heads/other", map[string]string{"README.md": "not a ledger yet"})
				setCloneTestHead(t, src, "refs/heads/other")
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := initFormatTestRepo(t)
			tc.setup(t, src)
			url := cloneTestFileURL(src)

			want := filepath.Join(t.TempDir(), "clone")
			if err := rt.Clone(ctx, url, want); err != nil {
				t.Fatalf("Clone through go-git: %v", err)
			}

			partial := ""
			rt.hooks.goGitClone = func(gotURL, path string) error {
				if gotURL != url {
					t.Errorf("go-git clone of %q, want %q", gotURL, url)
				}
				partial = filepath.Join(path, "objects", "pack", "tmp_pack_partial")
				if err := os.MkdirAll(filepath.Dir(partial), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(partial, []byte("partial"), 0o644); err != nil {
					t.Fatal(err)
				}
				return fmt.Errorf("ssh: handshake failed: %w", errors.New("ssh: unable to authenticate, attempted methods [none publickey], no supported methods remain"))
			}
			t.Cleanup(func() { rt.hooks.goGitClone = nil })

			got := filepath.Join(t.TempDir(), "clone")
			if err := rt.Clone(ctx, url, got); err != nil {
				t.Fatalf("Clone through the git fallback: %v", err)
			}
			if partial == "" {
				t.Fatal("the go-git clone did not run")
			}
			if _, err := os.Stat(partial); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the failed attempt's files were kept: %v", err)
			}
			if _, err := os.Stat(filepath.Join(got, "hooks", "pre-push")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the clone has the template's hooks: %v", err)
			}
			gitFsck(t, rt, got)

			wantLayout, gotLayout := cloneTestLayout(t, want), cloneTestLayout(t, got)
			for key, value := range wantLayout {
				if gotLayout[key] != value {
					t.Errorf("%s = %q, want %q (as in a go-git clone)", key, gotLayout[key], value)
				}
			}
			for key, value := range gotLayout {
				if _, ok := wantLayout[key]; !ok {
					t.Errorf("%s = %q, absent from a go-git clone", key, value)
				}
			}

			if tc.docHead {
				streamPath := domain.StreamPath(domain.StreamLayoutSharded, "users", "u1")
				wantHead, _, err := rt.NewStore(src, StoreOptions{}).LoadStreamHead(ctx, streamPath)
				if err != nil {
					t.Fatal(err)
				}
				manifest, err := rt.NewStore(got, StoreOptions{}).LoadManifest(context.Background())
				if err != nil || manifest.StreamLayout != domain.StreamLayoutSharded {
					t.Fatalf("manifest %+v, %v", manifest, err)
				}
				gotHead, _, err := rt.NewStore(got, StoreOptions{}).LoadStreamHead(ctx, streamPath)
				if err != nil || gotHead != wantHead {
					t.Fatalf("document head %q (%v), want %q", gotHead, err, wantHead)
				}
			}
		})
	}
}

// A failure git would repeat, such as a refused connection, is returned as
// is: git does not run, so nothing is cloned.
func TestCloneDoesNotFallBackOnNetworkFailure(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	src := initFormatTestRepo(t)
	putFormatTestDoc(t, src, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}}
	rt.hooks.goGitClone = func(string, string) error { return refused }
	t.Cleanup(func() { rt.hooks.goGitClone = nil })

	dst := filepath.Join(t.TempDir(), "clone")
	err := rt.Clone(context.Background(), cloneTestFileURL(src), dst)
	if !errors.Is(err, syscall.ECONNREFUSED) || strings.Contains(err.Error(), "fallback") {
		t.Fatalf("expected the go-git error alone, got %v", err)
	}
	if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("git cloned after a network failure: %v", err)
	}
}

// When git fails as well, the error carries both failures, and nothing is
// left at the clone path, not even what the go-git attempt wrote there.
func TestCloneFallbackFailureLeavesNothingBehind(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	rt.hooks.goGitClone = func(_, path string) error {
		if err := os.MkdirAll(filepath.Join(path, "objects"), 0o755); err != nil {
			t.Fatal(err)
		}
		return fmt.Errorf("ssh: handshake failed: %w", &knownhosts.KeyError{})
	}
	t.Cleanup(func() { rt.hooks.goGitClone = nil })

	dst := filepath.Join(t.TempDir(), "clone")
	err := rt.Clone(context.Background(), cloneTestFileURL(filepath.Join(t.TempDir(), "missing")), dst)
	if err == nil || !strings.Contains(err.Error(), "knownhosts: key is unknown") || !strings.Contains(err.Error(), "git clone fallback: git clone:") {
		t.Fatalf("expected both failures, got %v", err)
	}
	if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no clone directory, got %v", err)
	}
}

// cloneTestFileURL is the file:// URL of a local repository, which git and
// go-git both clone through the git transport; a Windows path C:\x becomes
// file:///C:/x.
//
// Time: O(l) | Space: O(l), where l is len(path).
func cloneTestFileURL(path string) string {
	slashed := filepath.ToSlash(path)
	if !strings.HasPrefix(slashed, "/") {
		slashed = "/" + slashed
	}
	return "file://" + slashed
}

// cloneTestLayout describes a clone: HEAD and every other ref, its remotes,
// branches and LedgerDB settings, whether it is bare, and its db.yaml.
//
// Keys are ref names, "core.bare", "remote <name>", "branch <name>", the
// three settings Init writes and db.yaml; a symbolic ref maps to "-> " and
// its target. It reads with a go-git handle opened for the occasion. Fails
// the test with t.Fatalf when the repository, its refs, its configuration
// or its db.yaml cannot be read.
//
// Time: O(r + c + m) | Space: O(r + c + m), where r is the number of refs,
// c the size of the configuration and m the size of db.yaml.
func cloneTestLayout(t *testing.T, path string) map[string]string {
	t.Helper()
	repo, err := git.PlainOpen(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	layout := make(map[string]string)
	refs, err := repo.References()
	if err != nil {
		t.Fatalf("refs of %s: %v", path, err)
	}
	err = refs.ForEach(func(ref *plumbing.Reference) error {
		if ref.Type() == plumbing.SymbolicReference {
			layout[ref.Name().String()] = "-> " + ref.Target().String()
		} else {
			layout[ref.Name().String()] = ref.Hash().String()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("refs of %s: %v", path, err)
	}
	cfg, err := repo.Config()
	if err != nil {
		t.Fatalf("config of %s: %v", path, err)
	}
	layout["core.bare"] = fmt.Sprint(cfg.Core.IsBare)
	for name, remote := range cfg.Remotes {
		layout["remote "+name] = fmt.Sprint(remote.URLs, remote.Fetch)
	}
	for name, branch := range cfg.Branches {
		layout["branch "+name] = branch.Remote + " " + branch.Merge.String()
	}
	for _, key := range []string{"gc.auto", "receive.autogc", "core.logAllRefUpdates"} {
		section, option, _ := strings.Cut(key, ".")
		layout[key] = cfg.Raw.Section(section).Option(option)
	}
	manifest, err := os.ReadFile(filepath.Join(path, domain.ManifestFileName))
	if err != nil {
		t.Fatalf("db.yaml of %s: %v", path, err)
	}
	layout[domain.ManifestFileName] = string(manifest)
	return layout
}

// setCloneTestHead points HEAD of the repository at repoPath at target,
// through the handle testRuntime caches, as on a hosted remote whose default
// branch is target. Fails the test with t.Fatalf when the repository does
// not open or HEAD cannot be written.
//
// Time: O(p·log p) | Space: O(p), where p is the number of files in
// objects/pack (acquireRepo lists them); one ref is written.
func setCloneTestHead(t *testing.T, repoPath string, target plumbing.ReferenceName) {
	t.Helper()
	repo, release, err := testRuntime.acquireRepo(repoPath)
	if err != nil {
		t.Fatalf("acquireRepo: %v", err)
	}
	defer release()
	if err := repo.Storer.SetReference(plumbing.NewSymbolicReference(plumbing.HEAD, target)); err != nil {
		t.Fatalf("set HEAD: %v", err)
	}
}

// cloneTestRefHash returns the commit the ref name of the repository at
// repoPath resolves to, symbolic refs followed, read through the handle
// testRuntime caches. Fails the test with t.Fatalf when the repository does
// not open or the ref does not exist.
//
// Time: O(p·log p + r) | Space: O(p), where p is the number of files in
// objects/pack (acquireRepo lists them) and r the size of packed-refs.
func cloneTestRefHash(t *testing.T, repoPath string, name plumbing.ReferenceName) plumbing.Hash {
	t.Helper()
	repo, release, err := testRuntime.acquireRepo(repoPath)
	if err != nil {
		t.Fatalf("acquireRepo: %v", err)
	}
	defer release()
	ref, err := repo.Reference(name, true)
	if err != nil {
		t.Fatalf("read %s in %s: %v", name, repoPath, err)
	}
	return ref.Hash()
}
