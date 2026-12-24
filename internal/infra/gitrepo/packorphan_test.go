package gitrepo

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/packread"
)

// packedRepoForGoGit writes three documents (three packs) and returns the
// repository, its pack directory and the commit main points at.
func packedRepoForGoGit(t *testing.T) (*Store, string, string, plumbing.Hash) {
	t.Helper()
	requireGit(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := newDurabilityStore(DurabilityRelaxed)
	if err := store.Init(ctx, repoDir); err != nil {
		t.Fatal(err)
	}
	writeDocs(t, ctx, store, repoDir, 3, "doc")
	head, err := readRefValue(repoDir, plumbing.ReferenceName(mainRefName))
	if err != nil || head.IsZero() {
		t.Fatalf("main = %v, %v", head, err)
	}
	return store, repoDir, filepath.Join(repoDir, "objects", "pack"), head
}

// goGitOnly makes handles opened by the test read every object through
// go-git, the path the direct pack reader falls back to.
func goGitOnly(t *testing.T) {
	t.Helper()
	directPacksDisabled = true
	t.Cleanup(func() { directPacksDisabled = false })
}

// TestGoGitIgnoresPackWithoutIndex leaves a pack file without its index, as
// a deletion that removed the index but not the pack file does on Windows
// (another process had the pack open). go-git loaded the index of every pack
// it listed, so every packed read failed with "packfile not found", although
// the object it looked for was in another, complete pack.
func TestGoGitIgnoresPackWithoutIndex(t *testing.T) {
	_, repoDir, packDir, head := packedRepoForGoGit(t)
	packs, err := listPacks(packDir)
	if err != nil || len(packs) != 3 {
		t.Fatalf("listPacks = %d, %v", len(packs), err)
	}
	orphaned := ""
	for _, p := range packs {
		entries, _, err := packread.ReadIndexEntries(p.base + ".idx")
		if err != nil {
			t.Fatal(err)
		}
		holdsHead := false
		for _, e := range entries {
			holdsHead = holdsHead || e.Hash == head
		}
		if !holdsHead {
			orphaned = p.base
			break
		}
	}
	if orphaned == "" {
		t.Fatal("every pack holds main's commit")
	}
	if err := os.Remove(orphaned + ".idx"); err != nil {
		t.Fatal(err)
	}

	goGitOnly(t)
	simulateIndependentProcesses(t)
	repo, release, err := acquireRepo(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := repo.CommitObject(head); err != nil {
		t.Fatalf("read main commit through go-git next to a pack without its index: %v", err)
	}
}

// TestGoGitLookupsFollowRepeatedPackReplacement replays a go-git lookup that
// races two compactions: the pack named by the indexes it loaded is deleted,
// and so is the one named by the indexes it reloaded. A single reload and
// retry failed with "packfile not found", although the object never left
// the repository.
func TestGoGitLookupsFollowRepeatedPackReplacement(t *testing.T) {
	store, repoDir, packDir, head := packedRepoForGoGit(t)
	ctx := context.Background()
	// compact writes one more document (so the merged pack gets a new name)
	// and merges every pack into one, deleting the others.
	compact := func(prefix string) {
		t.Helper()
		writeDocs(t, ctx, store, repoDir, 1, prefix)
		packs, err := listPacks(packDir)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mergePacks(repoDir, packs, false, platformDurabilityOps); err != nil {
			t.Fatal(err)
		}
		if removed := removePacks(packs); removed != len(packs) {
			t.Fatalf("removed %d of %d packs", removed, len(packs))
		}
	}

	goGitOnly(t)
	repo, err := openStableRepo(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	s := installReindexingStorage(repo)
	if s == nil || s.packs != nil {
		t.Fatalf("storage %T does not read through go-git only", repo.Storer)
	}
	t.Cleanup(func() { closePackDescriptors(repo) })
	// Load the indexes, then close the pack files, as a handle does when it
	// is released on Windows: go-git reopens packs by name.
	if _, err := s.EncodedObject(plumbing.CommitObject, head); err != nil {
		t.Fatal(err)
	}
	closePackDescriptors(repo)
	compact("first")

	retries := 0
	testHookGoGitRetry = func() {
		retries++
		if retries > 1 {
			return
		}
		// The retry reloads the indexes; a second compaction deletes the
		// pack they name before the lookup opens it.
		if err := s.Storage.HasEncodedObject(head); err != nil {
			t.Errorf("reload indexes: %v", err)
		}
		closePackDescriptors(repo)
		compact("second")
	}
	t.Cleanup(func() { testHookGoGitRetry = nil })

	if _, err := s.EncodedObject(plumbing.CommitObject, head); err != nil {
		t.Fatalf("lookup across two compactions: %v (after %d retries)", err, retries)
	}
	if retries != 2 {
		t.Fatalf("lookup retried %d times, want 2", retries)
	}
}
