package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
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

	manifest, err := LoadManifest(dst)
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
	if !errors.Is(err, ErrFormatAmbiguous) {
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

func setCloneTestHead(t *testing.T, repoPath string, target plumbing.ReferenceName) {
	t.Helper()
	repo, release, err := acquireRepo(repoPath)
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
	repo, release, err := acquireRepo(repoPath)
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
