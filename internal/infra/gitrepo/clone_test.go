package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"golang.org/x/crypto/ssh/knownhosts"
)

// Reproduces B2 end to end: db.yaml is not part of git, so a clone of a
// sharded repository used to come up without it, be read as the legacy flat
// layout and miss every document.
func TestCloneOfShardedRepositoryReadsDocuments(t *testing.T) {
	ctx := context.Background()
	src := initFormatTestRepo(t)
	putFormatTestDoc(t, src, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	wantHead, err := NewStore().LoadStreamHead(ctx, src, domain.StreamPath(domain.StreamLayoutSharded, "users", "u1"))
	if err != nil || wantHead == "" {
		t.Fatalf("source head: %q, %v", wantHead, err)
	}

	dst := filepath.Join(t.TempDir(), "clone")
	if err := NewStore().Clone(ctx, src, dst); err != nil {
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

	manifest, err := testRuntime.LoadManifest(dst)
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	gotHead, err := NewStore().LoadStreamHead(ctx, dst, domain.StreamPath(manifest.StreamLayout, "users", "u1"))
	if err != nil {
		t.Fatalf("LoadStreamHead on clone: %v", err)
	}
	if gotHead != wantHead {
		t.Fatalf("document not readable through the clone's manifest: head %q, want %q", gotHead, wantHead)
	}
}

func TestCloneOfFlatAmendRepositoryWritesDetectedManifest(t *testing.T) {
	src := initFormatTestRepo(t)
	putFormatTestDoc(t, src, domain.StreamLayoutFlat, domain.HistoryModeAmend, "users", "u1")

	dst := filepath.Join(t.TempDir(), "clone")
	if err := NewStore().Clone(context.Background(), src, dst); err != nil {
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
	ctx := context.Background()
	src := initFormatTestRepo(t)
	putFormatTestDoc(t, src, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	commitFormatTestFiles(t, src, "refs/heads/other", map[string]string{"README.md": "default branch"})
	setCloneTestHead(t, src, "refs/heads/other")

	srcMain := cloneTestRefHash(t, src, mainRefName)
	dst := filepath.Join(t.TempDir(), "clone")
	if err := NewStore().Clone(ctx, src, dst); err != nil {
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
	src := initFormatTestRepo(t)
	other := commitFormatTestFiles(t, src, "refs/heads/other", map[string]string{"README.md": "not a ledger yet"})
	setCloneTestHead(t, src, "refs/heads/other")

	dst := filepath.Join(t.TempDir(), "clone")
	if err := NewStore().Clone(context.Background(), src, dst); err != nil {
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

func TestCloneOfMissingRemoteLeavesNothingBehind(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "clone")
	if err := NewStore().Clone(context.Background(), filepath.Join(t.TempDir(), "missing"), dst); err == nil {
		t.Fatal("expected an error cloning a missing remote")
	}
	if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no clone directory after a failed clone, got %v", err)
	}
}

func TestCloneOfAmbiguousRepositoryKeepsCloneAndExplains(t *testing.T) {
	src := initFormatTestRepo(t)
	putFormatTestDoc(t, src, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	putFormatTestDoc(t, src, domain.StreamLayoutFlat, domain.HistoryModeAppend, "orders", "o1")

	dst := filepath.Join(t.TempDir(), "clone")
	err := NewStore().Clone(context.Background(), src, dst)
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
	requireGit(t)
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
			if err := NewStore().Clone(ctx, url, want); err != nil {
				t.Fatalf("Clone through go-git: %v", err)
			}

			partial := ""
			testRuntime.hooks.goGitClone = func(gotURL, path string) error {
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
			t.Cleanup(func() { testRuntime.hooks.goGitClone = nil })

			got := filepath.Join(t.TempDir(), "clone")
			if err := NewStore().Clone(ctx, url, got); err != nil {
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
			gitFsck(t, got)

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
				wantHead, err := NewStore().LoadStreamHead(ctx, src, streamPath)
				if err != nil {
					t.Fatal(err)
				}
				manifest, err := testRuntime.LoadManifest(got)
				if err != nil || manifest.StreamLayout != domain.StreamLayoutSharded {
					t.Fatalf("manifest %+v, %v", manifest, err)
				}
				gotHead, err := NewStore().LoadStreamHead(ctx, got, streamPath)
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
	requireGit(t)
	src := initFormatTestRepo(t)
	putFormatTestDoc(t, src, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}}
	testRuntime.hooks.goGitClone = func(string, string) error { return refused }
	t.Cleanup(func() { testRuntime.hooks.goGitClone = nil })

	dst := filepath.Join(t.TempDir(), "clone")
	err := NewStore().Clone(context.Background(), cloneTestFileURL(src), dst)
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
	requireGit(t)
	testRuntime.hooks.goGitClone = func(_, path string) error {
		if err := os.MkdirAll(filepath.Join(path, "objects"), 0o755); err != nil {
			t.Fatal(err)
		}
		return fmt.Errorf("ssh: handshake failed: %w", &knownhosts.KeyError{})
	}
	t.Cleanup(func() { testRuntime.hooks.goGitClone = nil })

	dst := filepath.Join(t.TempDir(), "clone")
	err := NewStore().Clone(context.Background(), cloneTestFileURL(filepath.Join(t.TempDir(), "missing")), dst)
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
func cloneTestFileURL(path string) string {
	slashed := filepath.ToSlash(path)
	if !strings.HasPrefix(slashed, "/") {
		slashed = "/" + slashed
	}
	return "file://" + slashed
}

// cloneTestLayout describes a clone: HEAD and every other ref, its remotes,
// branches and LedgerDB settings, whether it is bare, and its db.yaml.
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
