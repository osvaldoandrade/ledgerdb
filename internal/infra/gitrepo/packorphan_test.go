package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/maint"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/packread"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// packedRepoForGoGit writes three documents (three packs) and returns the
// repository, its pack directory and the commit main points at.
//
// It also returns the relaxed store that wrote them, for later writes, and
// its runtime, the test's own: it calls requireGit, so the test is skipped
// without git and runs git isolated from the developer's configuration.
// Fails the test with t.Fatalf when a write fails or main cannot be read.
//
// Time: O(w) | Space: O(1), where w is the cost of the three writes.
func packedRepoForGoGit(t *testing.T) (*Runtime, *Store, string, string, plumbing.Hash) {
	t.Helper()
	rt := requireGit(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	writeDocs(t, ctx, store, 3, "doc")
	head, err := objstore.ReadRef(repoDir, plumbing.ReferenceName(mainRefName))
	if err != nil || head.IsZero() {
		t.Fatalf("main = %v, %v", head, err)
	}
	return rt, store, repoDir, filepath.Join(repoDir, "objects", "pack"), head
}

// goGitOnly makes handles opened by the test read every object through
// go-git, the path the direct pack reader falls back to.
//
// It turns rt's goGitOnly switch on for the rest of the test and off at
// cleanup; only handles opened afterwards are affected.
func goGitOnly(t *testing.T, rt *Runtime) {
	t.Helper()
	rt.hooks.goGitOnly = true
	t.Cleanup(func() { rt.hooks.goGitOnly = false })
}

// TestGoGitIgnoresPackWithoutIndex leaves a pack file without its index, as
// a deletion that removed the index but not the pack file does on Windows
// (another process had the pack open). go-git loaded the index of every pack
// it listed, so every packed read failed with "packfile not found", although
// the object it looked for was in another, complete pack.
func TestGoGitIgnoresPackWithoutIndex(t *testing.T) {
	t.Parallel()
	rt, _, repoDir, packDir, head := packedRepoForGoGit(t)
	packs, err := objstore.ListPacks(packDir)
	if err != nil || len(packs) != 3 {
		t.Fatalf("listPacks = %d, %v", len(packs), err)
	}
	orphaned := ""
	for _, p := range packs {
		entries, _, err := packread.ReadIndexEntries(p.Base + ".idx")
		if err != nil {
			t.Fatal(err)
		}
		holdsHead := false
		for _, e := range entries {
			holdsHead = holdsHead || e.Hash == head
		}
		if !holdsHead {
			orphaned = p.Base
			break
		}
	}
	if orphaned == "" {
		t.Fatal("every pack holds main's commit")
	}
	if err := os.Remove(orphaned + ".idx"); err != nil {
		t.Fatal(err)
	}

	goGitOnly(t, rt)
	simulateIndependentProcesses(t, rt)
	repo, release, err := rt.acquireRepo(repoDir)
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
	t.Parallel()
	rt, store, repoDir, packDir, head := packedRepoForGoGit(t)
	ctx := context.Background()
	// compact writes one more document (so the merged pack gets a new name)
	// and merges every pack into one, deleting the others.
	compact := func(prefix string) {
		t.Helper()
		writeDocs(t, ctx, store, 1, prefix)
		packs, err := objstore.ListPacks(packDir)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := objstore.MergePacks(ctx, repoDir, packs, false, objstore.PlatformOps()); err != nil {
			t.Fatal(err)
		}
		if removed := rt.removePacks(packs); removed != len(packs) {
			t.Fatalf("removed %d of %d packs", removed, len(packs))
		}
	}

	goGitOnly(t, rt)
	repo, err := objstore.OpenStableRepo(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	s := rt.installReindexingStorage(repo)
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
	rt.hooks.goGitRetry = func() {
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
	t.Cleanup(func() { rt.hooks.goGitRetry = nil })

	if _, err := s.EncodedObject(plumbing.CommitObject, head); err != nil {
		t.Fatalf("lookup across two compactions: %v (after %d retries)", err, retries)
	}
	if retries != 2 {
		t.Fatalf("lookup retried %d times, want 2", retries)
	}
}

// failRemovals makes rt fail to delete every pack file fail selects, as if
// another process had it open.
//
// It sets rt's removePackFile hook, which removePackFile consults before
// every deletion of a pack file (by removePack and by maint.RemoveOrphanPacks),
// until the test ends; the files fail does not select are deleted as usual.
// The error stands for Windows refusing to delete a file that another
// process has open. A test may also clear the hook itself to let the other
// process "close" the file.
//
// Time: O(1) | Space: O(1); the hook adds a call of fail to each deletion.
func failRemovals(t *testing.T, rt *Runtime, fail func(path string) bool) {
	t.Helper()
	openElsewhere := errors.New("the file is open in another process")
	rt.hooks.removePackFile = func(path string) error {
		if fail(path) {
			return &os.PathError{Op: "remove", Path: path, Err: openElsewhere}
		}
		return nil
	}
	t.Cleanup(func() { rt.hooks.removePackFile = nil })
}

// TestRemovePacksKeepsPackWhosePackFileStays deletes three packs while files
// of two of them cannot be deleted. removePack deleted the index of a pack
// whose .pack file it could not delete: that pack file was then hidden from
// every reader and from compaction, and stayed on disk for good. Such a pack
// must keep its index and not count as removed; a pack whose .pack file went
// away counts, even when its index stays behind.
func TestRemovePacksKeepsPackWhosePackFileStays(t *testing.T) {
	gitDir := gittest.NewBareRepo(t)
	var packs []objstore.Pack
	for i := 0; i < 3; i++ {
		data := []byte(fmt.Sprintf("blob %d", i))
		files, err := objstore.EncodePack([]objstore.PackObject{{Hash: plumbing.ComputeHash(plumbing.BlobObject, data), Type: plumbing.BlobObject, Data: data}}, objstore.PlatformOps())
		if err != nil {
			t.Fatal(err)
		}
		base, err := objstore.WritePackFiles(gitDir, files, false, objstore.PlatformOps())
		if err != nil {
			t.Fatal(err)
		}
		packs = append(packs, objstore.Pack{Base: base})
	}
	heldPack, heldIdx := packs[0].Base+".pack", packs[1].Base+".idx"
	failRemovals(t, testRuntime, func(path string) bool { return path == heldPack || path == heldIdx })

	if removed := testRuntime.removePacks(packs); removed != 2 {
		t.Fatalf("removePacks = %d, want 2", removed)
	}
	exists := func(path string) bool {
		_, err := os.Stat(path)
		return err == nil
	}
	if !exists(heldPack) || !exists(packs[0].Base+".idx") {
		t.Fatal("the pack whose .pack file could not be deleted lost a file")
	}
	if exists(packs[1].Base+".pack") || !exists(heldIdx) {
		t.Fatal("the pack whose index could not be deleted kept its .pack file or lost its index")
	}
	if exists(packs[2].Base+".pack") || exists(packs[2].Base+".idx") {
		t.Fatal("the pack whose files could be deleted was not deleted")
	}
}

// TestCompactionMergesAgainPackItCouldNotDelete makes the deletion of one
// merged pack file fail, as Windows does while another process has it open.
// Compaction must keep that pack complete, and a later compaction must merge
// it again and delete it.
func TestCompactionMergesAgainPackItCouldNotDelete(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	var ids []string
	write := func(id string) {
		t.Helper()
		writeDocs(t, ctx, store, 1, id)
		ids = append(ids, id+"-0")
	}
	held := "" // the pack whose .pack file compaction cannot delete
	failRemovals(t, rt, func(path string) bool {
		if held == "" && strings.HasSuffix(path, ".pack") {
			held = strings.TrimSuffix(path, ".pack")
		}
		return path == held+".pack"
	})
	for i := 0; held == "" && i < 2*objstore.CompactTriggerPacks; i++ {
		write(fmt.Sprintf("first%d", i))
	}
	if held == "" {
		t.Fatal("no compaction ran")
	}
	for _, ext := range []string{".pack", ".idx"} {
		if _, err := os.Stat(held + ext); err != nil {
			t.Fatalf("compaction deleted the %s of the pack whose .pack file it could not delete: %v", ext, err)
		}
	}
	packs, err := objstore.ListPacks(filepath.Join(repoDir, "objects", "pack"))
	if err != nil {
		t.Fatal(err)
	}
	// Compare names: held comes from the git directory the store opened, and
	// on macOS t.TempDir() is under /var, a symlink to /private/var.
	listed := false
	for _, p := range packs {
		listed = listed || filepath.Base(p.Base) == filepath.Base(held)
	}
	if !listed {
		t.Fatalf("compaction no longer lists %s", filepath.Base(held))
	}
	gitFsck(t, rt, repoDir, "--full", "--strict")

	// The other process closed the file: a later compaction merges the pack
	// again and deletes it.
	rt.hooks.removePackFile = nil
	gone := func(path string) bool {
		_, err := os.Stat(path)
		return errors.Is(err, os.ErrNotExist)
	}
	for i := 0; !gone(held+".pack") && i < 2*objstore.CompactTriggerPacks; i++ {
		write(fmt.Sprintf("second%d", i))
	}
	if !gone(held+".pack") || !gone(held+".idx") {
		t.Fatalf("no later compaction deleted %s", filepath.Base(held))
	}
	gitFsck(t, rt, repoDir, "--full", "--strict")
	rt.invalidateRepo(repoDir)
	for _, id := range ids {
		stream := domain.StreamPath(domain.StreamLayoutSharded, "users", id)
		if head, _, err := store.LoadStreamHead(ctx, stream); err != nil || head == "" {
			t.Fatalf("%s lost: head=%q err=%v", id, head, err)
		}
	}
}

// TestMaintenanceRemovesOldOrphanedPackFiles leaves pack files without their
// index and indexes without their pack file next to the packs of a
// repository, as compactions leave them on Windows when another process has
// a file of a merged pack open; nothing ever deleted them. Maintenance must
// delete the ones older than an hour, with the companion files of their pack,
// and nothing else: not a pack that has both files, a younger pack file or
// index or one with a .keep (its pack may still be being written), a
// temporary file or another name.
func TestMaintenanceRemovesOldOrphanedPackFiles(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := rt.NewStore(repoDir, StoreOptions{})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	docs := maintTestWriteDocs(t, store, "orphans", 0, 30)
	service := maintenanceapp.NewRunService(repoDir, maintenanceapp.RunPorts{Repo: rt.NewMaintainer(repoDir), Clock: platform.RealClock{}})
	// A first run consolidates the packs: the run under test has nothing to
	// repack, so every file it removes is one it found without an index.
	if result, err := service.Run(ctx, maintenanceapp.RunOptions{}); err != nil || result.OrphanPacksRemoved != 0 {
		t.Fatalf("first maintenance run: removed %d orphaned packs, err %v", result.OrphanPacksRemoved, err)
	}

	packDir := filepath.Join(repoDir, "objects", "pack")
	old, recent := time.Now().Add(-2*time.Hour), time.Now().Add(-30*time.Minute)
	// Only having both files protects a pack, whatever its age.
	for name := range dirNames(t, packDir) {
		setModTime(t, filepath.Join(packDir, name), old)
	}
	create := func(name string, mtime time.Time) {
		t.Helper()
		path := filepath.Join(packDir, name)
		if err := os.WriteFile(path, []byte("left behind"), 0o644); err != nil {
			t.Fatal(err)
		}
		setModTime(t, path, mtime)
	}
	var leftovers []string // what maintenance must delete
	orphanPack := "pack-" + strings.Repeat("1", 40)
	for _, ext := range []string{".bitmap", ".mtimes", ".pack", ".promisor", ".rev"} {
		create(orphanPack+ext, old)
		leftovers = append(leftovers, orphanPack+ext)
	}
	orphanIndex := "pack-" + strings.Repeat("6", 40)
	for _, ext := range []string{".bitmap", ".idx", ".mtimes", ".rev"} {
		create(orphanIndex+ext, old)
		leftovers = append(leftovers, orphanIndex+ext)
	}
	sort.Strings(leftovers)
	create("pack-"+strings.Repeat("2", 40)+".pack", recent) // git may be completing it
	create("pack-"+strings.Repeat("7", 40)+".idx", recent)  // a write may be completing it
	create("pack-"+strings.Repeat("3", 40)+".pack", old)    // kept
	create("pack-"+strings.Repeat("3", 40)+".keep", old)
	create("pack-"+strings.Repeat("8", 40)+".idx", old) // kept
	create("pack-"+strings.Repeat("8", 40)+".keep", old)
	create("pack-"+strings.Repeat("4", 40)+".rev", old) // neither a pack file nor an index
	for _, name := range []string{"tmp_pack_123456", "tmp_idx_123456", "pack-" + strings.Repeat("5", 39) + ".pack",
		"pack-" + strings.Repeat("A", 40) + ".pack", "other.pack"} {
		create(name, old)
	}
	before := dirNames(t, packDir)

	result, err := service.Run(ctx, maintenanceapp.RunOptions{Fsck: true})
	if err != nil {
		t.Fatalf("maintenance run: %v", err)
	}
	after := dirNames(t, packDir)
	var removed, added []string
	for name := range before {
		if !after[name] {
			removed = append(removed, name)
		}
	}
	for name := range after {
		if !before[name] {
			added = append(added, name)
		}
	}
	sort.Strings(removed)
	if !reflect.DeepEqual(removed, leftovers) || len(added) != 0 {
		t.Fatalf("maintenance removed %v and added %v; want it to remove exactly %v", removed, added, leftovers)
	}
	if result.OrphanPacksRemoved != 2 || result.Fsck == nil || !result.Fsck.OK {
		t.Fatalf("reported %d pack files and indexes removed (want 2), fsck %+v", result.OrphanPacksRemoved, result.Fsck)
	}
	if repack := result.Steps[2]; repack.Name != maintenanceapp.StepRepack ||
		repack.Detail != result.Strategy+"; removed 2 pack files and indexes left without their counterpart" {
		t.Fatalf("unexpected repack step %+v", repack)
	}
	gitFsck(t, rt, repoDir, "--full")
	maintTestReadViaCache(t, rt, repoDir, docs)
}

// TestRemoveOrphanPacksRetriesWhatItCannotDelete fails the deletion of a pack
// file left without its index and of an index left without its pack file, as
// Windows does while another process has them open: neither counts as
// removed, and the next run deletes both.
func TestRemoveOrphanPacksRetriesWhatItCannotDelete(t *testing.T) {
	packDir := t.TempDir()
	leftovers := []string{
		filepath.Join(packDir, "pack-"+strings.Repeat("1", 40)+".pack"),
		filepath.Join(packDir, "pack-"+strings.Repeat("2", 40)+".idx"),
	}
	for _, path := range leftovers {
		if err := os.WriteFile(path, []byte("left behind"), 0o644); err != nil {
			t.Fatal(err)
		}
		setModTime(t, path, time.Now().Add(-2*time.Hour))
	}
	cutoff := time.Now().Add(-time.Hour)
	failRemovals(t, testRuntime, func(string) bool { return true })
	if removed, err := maint.RemoveOrphanPacks(packDir, cutoff, testRuntime.removePackFile); err != nil || removed != 0 {
		t.Fatalf("removeOrphanPacks = %d, %v while no file can be deleted", removed, err)
	}
	testRuntime.hooks.removePackFile = nil
	if removed, err := maint.RemoveOrphanPacks(packDir, cutoff, testRuntime.removePackFile); err != nil || removed != 2 {
		t.Fatalf("the next run removed %d, %v; want 2", removed, err)
	}
	for _, path := range leftovers {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s is still there: %v", filepath.Base(path), err)
		}
	}
}

// setModTime sets the modification time of path (retried while a scanner has
// a new file open on Windows). Fails the test when it cannot.
//
// Time: O(1) | Space: O(1): one chtimes, tried up to nine times on Windows.
func setModTime(t *testing.T, path string, mtime time.Time) {
	t.Helper()
	if err := platform.RetrySharing(func() error { return os.Chtimes(path, mtime, mtime) }); err != nil {
		t.Fatal(err)
	}
}

// dirNames returns the names of the entries of dir, as a set. Fails the
// test when dir cannot be read.
//
// Time: O(e) | Space: O(e), where e is the number of entries.
func dirNames(t *testing.T, dir string) map[string]bool {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make(map[string]bool, len(entries))
	for _, entry := range entries {
		names[entry.Name()] = true
	}
	return names
}
