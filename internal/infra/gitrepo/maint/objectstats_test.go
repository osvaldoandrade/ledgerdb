package maint

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// TestObjectStatsCountsLooseObjectsAndPacks pins how ObjectStats counts a
// git directory: a loose object is a file of objects/<2 hex>/ named with
// the 38 or 62 remaining hex digits of a SHA-1 or SHA-256 id (not a
// temporary file, nothing in objects/info); a pack is a pack-*.pack of
// objects/pack (not a temporary .tmp-*), whose bytes add to PackBytes and
// whose .idx bytes add to IdxBytes (a .rev does not). With indexes it cannot
// read, only the loose objects count as pending. `maintenance run` reports
// these numbers before and after, and serve's automatic maintenance acts on
// them.
func TestObjectStatsCountsLooseObjectsAndPacks(t *testing.T) {
	t.Parallel()
	gitDir := t.TempDir()
	write := func(rel string, size int) {
		t.Helper()
		path := filepath.Join(gitDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, bytes.Repeat([]byte{'x'}, size), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("objects/ab/"+strings.Repeat("c", 38), 10)
	write("objects/ab/"+strings.Repeat("d", 38), 5)
	write("objects/0f/"+strings.Repeat("1", 62), 7)
	write("objects/ab/tmp_obj_123", 100)
	write("objects/info/packs", 100)
	write("objects/pack/pack-1.pack", 1000)
	write("objects/pack/pack-1.idx", 200)
	write("objects/pack/pack-1.rev", 50)
	write("objects/pack/pack-2.pack", 3000)
	write("objects/pack/pack-2.idx", 400)
	write("objects/pack/.tmp-123-pack-3.pack", 999)

	stats, err := ObjectStats(context.Background(), gitDir)
	if err != nil {
		t.Fatalf("objectStats: %v", err)
	}
	// The fake indexes are unreadable, so only loose objects are pending.
	want := domain.ObjectStats{LooseObjects: 3, LooseBytes: 22, Packs: 2, PackBytes: 4000, IdxBytes: 600, PendingObjects: 3}
	if stats != want {
		t.Fatalf("stats = %+v, want %+v", stats, want)
	}
}

// TestObjectStatsPendingObjectsExcludeTheLargestPack checks that the pending
// objects are the ones outside the largest pack: with packs of 50, 7 and 3
// objects, 10. serve's automatic maintenance compares the count with its
// threshold; counting the largest pack, which a repack keeps whole, would
// make it run again after every run.
func TestObjectStatsPendingObjectsExcludeTheLargestPack(t *testing.T) {
	t.Parallel()
	gitDir := newBareRepo(t)
	blobs := func(prefix string, n int) []objstore.PackObject {
		var objects []objstore.PackObject
		for i := 0; i < n; i++ {
			data := []byte(fmt.Sprintf("%s %d", prefix, i))
			objects = append(objects, objstore.PackObject{Hash: plumbing.ComputeHash(plumbing.BlobObject, data), Type: plumbing.BlobObject, Data: data})
		}
		return objects
	}
	for _, objects := range [][]objstore.PackObject{blobs("big", 50), blobs("small", 7), blobs("tiny", 3)} {
		files, err := objstore.EncodePack(objects)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := objstore.WritePackFiles(gitDir, files, false, objstore.PlatformOps); err != nil {
			t.Fatal(err)
		}
	}
	stats, err := ObjectStats(context.Background(), gitDir)
	if err != nil {
		t.Fatalf("objectStats: %v", err)
	}
	if stats.Packs != 3 || stats.PendingObjects != 10 {
		t.Fatalf("stats = %+v, want 3 packs and 10 pending objects (7+3 outside the largest)", stats)
	}
}

// newBareRepo creates an empty bare repository with go-git in a temporary
// directory and returns its path: a git directory and nothing else (no
// LedgerDB configuration, no db.yaml, no commit), for tests of refs, locks,
// packs and records. Fails the test with t.Fatalf when go-git cannot create
// it. A copy of the helper of that name in packages gitrepo and objstore.
//
// Time: O(1) | Space: O(1): one git init on disk.
func newBareRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if _, err := git.PlainInit(dir, true); err != nil {
		t.Fatalf("init: %v", err)
	}
	return dir
}
