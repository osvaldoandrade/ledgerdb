package objstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// packSizes returns one pack per size, named p0, p1, ... and in the order
// given: selectGeometricRollup looks only at the sizes.
//
// Time: O(n) | Space: O(n), where n is len(sizes).
func packSizes(sizes ...int64) []Pack {
	packs := make([]Pack, len(sizes))
	for i, size := range sizes {
		packs[i] = Pack{Base: fmt.Sprintf("p%d", i), Size: size}
	}
	return packs
}

// TestSelectGeometricRollup pins which packs a compaction merges, as git's
// geometric repack does: the smallest packs up to where a progression of
// factor 2 breaks, the rollup growing into the next pack while that pack is
// smaller than twice the rollup; never a pack of compactMaxPackBytes or more;
// and nothing when the packs already progress or there is only one. It keeps
// the number of packs logarithmic in the number of writes without rewriting
// the big packs at every write.
func TestSelectGeometricRollup(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		sizes []int64
		want  int
	}{
		{"single pack", []int64{100}, 0},
		{"already geometric", []int64{10, 20, 40, 80, 1000}, 0},
		{"equal small packs roll up", []int64{10, 10, 10, 10, 1000}, 4},
		{"rollup grows into the next pack", []int64{10, 10, 10, 50, 1000}, 4},
		{"big packs are never candidates", []int64{10, 10, compactMaxPackBytes, compactMaxPackBytes}, 2},
		{"progression restored above the rollup", []int64{1, 1, 1, 1, 100, 300, 1000}, 4},
	}
	for _, tc := range cases {
		got := selectGeometricRollup(packSizes(tc.sizes...))
		if len(got) != tc.want {
			t.Errorf("%s: rolled up %d packs, want %d", tc.name, len(got), tc.want)
		}
	}
}

// TestEncodePackRejectsDuplicates checks that EncodePack refuses an object
// listed twice: a pack index names each object once, and a duplicate would
// mean the batch staged an object twice.
func TestEncodePackRejectsDuplicates(t *testing.T) {
	t.Parallel()
	obj := PackObject{Hash: plumbing.ComputeHash(plumbing.BlobObject, []byte("x")), Type: plumbing.BlobObject, Data: []byte("x")}
	if _, err := EncodePack([]PackObject{obj, obj}, PlatformOps()); err == nil {
		t.Fatal("encodePack accepted the same object twice")
	}
}

// TestObjectIDMatchesGit checks that objectID, the plain SHA-1 a batch uses
// to check that a staged object's content matches its id, gives git's id
// (plumbing.ComputeHash) for blobs, trees and commits of empty, small and
// large content. A different id would make the batch refuse every object.
func TestObjectIDMatchesGit(t *testing.T) {
	t.Parallel()
	for _, typ := range []plumbing.ObjectType{plumbing.BlobObject, plumbing.TreeObject, plumbing.CommitObject} {
		for _, content := range [][]byte{nil, []byte("x"), []byte(strings.Repeat("ledger ", 5000))} {
			if got, want := objectID(typ, content), plumbing.ComputeHash(typ, content); got != want {
				t.Fatalf("objectID(%s, %d bytes) = %s, want %s", typ, len(content), got, want)
			}
		}
	}
}

// TestListPacksSkipsKeptAndCruftPacks checks that compaction lists only
// plain packs: a pack with a .keep, a cruft pack (.mtimes: unreachable
// objects with their own expiry times, which a merge would reset) and a
// promisor pack are left out, so a merge never undoes what git keeps them
// apart for.
func TestListPacksSkipsKeptAndCruftPacks(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for _, name := range []string{"a", "b", "c", "d"} {
		base := filepath.Join(dir, "pack-"+strings.Repeat(name, 40))
		for _, ext := range []string{".pack", ".idx"} {
			if err := os.WriteFile(base+ext, []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, marker := range []string{"pack-" + strings.Repeat("b", 40) + ".keep", "pack-" + strings.Repeat("c", 40) + ".mtimes",
		"pack-" + strings.Repeat("d", 40) + ".promisor"} {
		if err := os.WriteFile(filepath.Join(dir, marker), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	packs, err := ListPacks(dir)
	if err != nil || len(packs) != 1 || filepath.Base(packs[0].Base) != "pack-"+strings.Repeat("a", 40) {
		t.Fatalf("listPacks = %v, %v; want only the plain pack", packs, err)
	}
}

// TestPublishPackRemovesItsTemporaryFilesWhenItFails pins the one cleanup
// rule of the one publication of a pack, for the pack of a write and for
// the pack of a merge: when the barrier before the renames fails, nothing
// was renamed, the error names the flush and wraps its cause, and no
// temporary file stays in objects/pack; the packs that were there are
// untouched.
func TestPublishPackRemovesItsTemporaryFilesWhenItFails(t *testing.T) {
	t.Parallel()
	gitDir := gittest.NewBareRepo(t)
	pack := func(content string) PackFiles {
		t.Helper()
		data := []byte(content)
		files, err := EncodePack([]PackObject{{Hash: plumbing.ComputeHash(plumbing.BlobObject, data), Type: plumbing.BlobObject, Data: data}}, PlatformOps())
		if err != nil {
			t.Fatal(err)
		}
		return files
	}
	failed := errors.New("the device said no")
	failing := syncOps(&gittest.SyncCounter{})
	failing.Barrier = func(string) error { return failed }

	if _, err := WritePackFiles(gitDir, pack("one"), true, failing); !errors.Is(err, failed) || !strings.HasPrefix(err.Error(), "flush pack: ") {
		t.Fatalf("writePackFiles whose barrier fails: %v", err)
	}
	if left := gittest.PackFilesIn(t, gitDir, "*"); len(left) != 0 {
		t.Fatalf("a write pack that was not published left %v", left)
	}

	for _, content := range []string{"one", "two"} {
		if _, err := WritePackFiles(gitDir, pack(content), false, failing); err != nil {
			t.Fatal(err)
		}
	}
	packs, err := ListPacks(filepath.Join(gitDir, "objects", "pack"))
	if err != nil || len(packs) != 2 {
		t.Fatalf("listPacks = %d, %v", len(packs), err)
	}
	if _, err := MergePacks(context.Background(), gitDir, packs, true, failing); !errors.Is(err, failed) || !strings.HasPrefix(err.Error(), "flush pack: ") {
		t.Fatalf("mergePacks whose barrier fails: %v", err)
	}
	if left := gittest.StagedTempFiles(t, gitDir); len(left) != 0 || len(gittest.PackFilesIn(t, gitDir, "pack-*.pack")) != 2 {
		t.Fatalf("a merged pack that was not published left %v and %d packs", left, len(gittest.PackFilesIn(t, gitDir, "pack-*.pack")))
	}
}
