package objstore

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/sha1"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/packread"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// Tests of what a merge verifies before it copies: a merged pack gets
// checksums of its own, so whatever a merge copied unverified would pass
// for sound from then on, and the sources that held the truth are deleted.

// mergeFixture stores two packs of one blob each under a new bare
// repository and returns its git directory with the packs as ListPacks
// lists them, smallest first.
//
// Time: O(1) | Space: O(1): two small packs.
func mergeFixture(t *testing.T) (gitDir string, packs []Pack) {
	t.Helper()
	gitDir = gittest.NewBareRepo(t)
	ops := PlatformOps()
	for _, content := range []string{"the first object of the merge\n", "the second object of the merge, a little longer\n"} {
		data := []byte(content)
		files, err := EncodePack([]PackObject{{Hash: plumbing.ComputeHash(plumbing.BlobObject, data), Type: plumbing.BlobObject, Data: data}}, ops)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := WritePackFiles(gitDir, files, false, ops); err != nil {
			t.Fatal(err)
		}
	}
	packs, err := ListPacks(filepath.Join(gitDir, "objects", "pack"))
	if err != nil || len(packs) != 2 {
		t.Fatalf("the fixture has %d packs, want 2: %v", len(packs), err)
	}
	return gitDir, packs
}

// rewriteReadOnly replaces the content of path, a file a pack writer made
// read only.
func rewriteReadOnly(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// requireMergeRefused merges packs and requires the merge to fail because
// of a source (mergeSourceError), with want in its text, and to leave no
// pack and no temporary file behind but the sources.
func requireMergeRefused(t *testing.T, gitDir string, packs []Pack, want string) {
	t.Helper()
	base, err := MergePacks(context.Background(), gitDir, packs, false, PlatformOps())
	var source mergeSourceError
	if err == nil || !errors.As(err, &source) || !strings.Contains(err.Error(), want) {
		t.Fatalf("MergePacks = %q, %v; want a failure its sources explain, saying %q", base, err, want)
	}
	if left := gittest.StagedTempFiles(t, gitDir); len(left) != 0 || len(gittest.PackFilesIn(t, gitDir, "pack-*.pack")) != len(packs) {
		t.Fatalf("a merge that was refused left %v and %d packs, want the %d sources alone", left, len(gittest.PackFilesIn(t, gitDir, "pack-*.pack")), len(packs))
	}
}

// TestMergeRefusesAnIndexThatDoesNotMatchItsChecksum damages one byte of
// the id table of a source index, in the last byte of its one id, so that
// every other check of the index still passes (the ids are sorted, the
// offsets and the CRC-32 are intact, the pack is the one the index names).
// The merge must refuse it: it used to copy the entry under the damaged id
// into a pack whose own checksums were then valid, and the compaction went
// on to delete the source, the last place where the damage could be seen.
func TestMergeRefusesAnIndexThatDoesNotMatchItsChecksum(t *testing.T) {
	t.Parallel()
	gitDir, packs := mergeFixture(t)
	idxPath := packs[0].Base + ".idx"
	idx, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatal(err)
	}
	const lastByteOfTheID = 8 + 256*4 + 19
	idx[lastByteOfTheID] ^= 0x01
	rewriteReadOnly(t, idxPath, idx)

	requireMergeRefused(t, gitDir, packs, "index does not match its checksum")
}

// TestMergeDuePacksNotesAnIndexThatDoesNotMatchItsChecksum checks that the
// refusal is one of those a compaction notes and does not repeat: the packs
// of the merge are written to the compaction lock file, and the next
// compaction of the same packs merges nothing and fails nothing.
func TestMergeDuePacksNotesAnIndexThatDoesNotMatchItsChecksum(t *testing.T) {
	t.Parallel()
	gitDir := gittest.NewBareRepo(t)
	packs := writeMergeBenchPacks(t, gitDir)
	idxPath := packs[0].Base + ".idx"
	idx, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatal(err)
	}
	// The last byte of the last id: the ids stay sorted, and no entry moves.
	idx[8+256*4+mergeBenchObjects*20-1] ^= 0x01
	rewriteReadOnly(t, idxPath, idx)

	lock, ok, err := TryCompactionLock(gitDir)
	if err != nil || !ok {
		t.Fatalf("TryCompactionLock = %v, %v", ok, err)
	}
	defer func() { _ = lock.Release() }()
	rollup, err := MergeDuePacks(context.Background(), gitDir, lock, false, PlatformOps())
	if err == nil || !strings.Contains(err.Error(), "index does not match its checksum") || rollup != nil {
		t.Fatalf("MergeDuePacks over a damaged index = %d packs, %v; want the checksum failure", len(rollup), err)
	}
	if note := readFailedNote(lock); !bytes.Contains(note, []byte(filepath.Base(packs[0].Base))) {
		t.Fatalf("the note of the failed merge = %q; want the packs of the merge", note)
	}
	if rollup, err := MergeDuePacks(context.Background(), gitDir, lock, false, PlatformOps()); err != nil || rollup != nil {
		t.Fatalf("the next compaction of the same packs = %d packs, %v; want nothing merged and no error", len(rollup), err)
	}
}

// TestMergeRefusesAnEntryThatEndsBeyondItsPack gives a source an index that
// is whole (its checksum matches) but places its second object just below
// 2^62, the largest offset an index may hold. The entry before it then
// seems to end there. The merge must refuse it before it makes a buffer for
// that entry: it used to ask for a buffer of the size the index implied,
// and the compaction, with the goroutine it ran on, died of it.
func TestMergeRefusesAnEntryThatEndsBeyondItsPack(t *testing.T) {
	t.Parallel()
	gitDir := gittest.NewBareRepo(t)
	ops := PlatformOps()
	objects := make([]PackObject, 2)
	for i, content := range []string{"first\n", "second\n"} {
		data := []byte(content)
		objects[i] = PackObject{Hash: plumbing.ComputeHash(plumbing.BlobObject, data), Type: plumbing.BlobObject, Data: data}
	}
	for _, group := range [][]PackObject{objects, objects[:1]} {
		files, err := EncodePack(group, ops)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := WritePackFiles(gitDir, files, false, ops); err != nil {
			t.Fatal(err)
		}
	}
	packs, err := ListPacks(filepath.Join(gitDir, "objects", "pack"))
	if err != nil || len(packs) != 2 {
		t.Fatalf("the fixture has %d packs, want 2: %v", len(packs), err)
	}
	two := packs[1] // the larger pack holds both objects
	entries, checksum, err := packread.ReadIndexEntries(two.Base + ".idx")
	if err != nil || len(entries) != 2 {
		t.Fatalf("the index of the pack of two objects: %d entries, %v", len(entries), err)
	}
	moved := make([]mergeEntry, len(entries))
	for i, e := range entries {
		moved[i] = mergeEntry{hash: e.Hash, offset: e.Offset, crc: e.CRC}
		if e.Offset != 12 {
			moved[i].offset = 1<<62 - 1
		}
	}
	rewriteReadOnly(t, two.Base+".idx", encodePackIndex(moved, checksum))

	requireMergeRefused(t, gitDir, packs, "ends beyond the pack")
}

// deltaPack returns a version 2 pack of two entries, a blob and a second
// blob stored as a delta against it (an OFS_DELTA that copies the base and
// appends tail), with the offsets and the CRC-32 of both entries and the
// content the delta resolves to.
//
// Time: O(b) | Space: O(b), where b is len(base) + len(tail).
func deltaPack(t *testing.T, base, tail []byte) (pack []byte, entries []mergeEntry, resolved []byte) {
	t.Helper()
	var buf bytes.Buffer
	header := packHeader(2)
	buf.Write(header[:])
	deflate := func(data []byte) {
		zw := zlib.NewWriter(&buf)
		if _, err := zw.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if len(base) >= 128 || len(base)+len(tail) >= 128 || len(tail) >= 128 {
		t.Fatal("deltaPack encodes its sizes in one byte: keep the contents under 128 bytes")
	}
	entryHeader := func(code byte, size int) {
		var h [16]byte
		buf.Write(h[:encodeEntryHeader(h[:], code, uint64(size))])
	}
	baseAt := buf.Len()
	entryHeader(3, len(base))
	deflate(base)
	deltaAt := buf.Len()
	// The delta: the size of the base, the size of the target, a copy of
	// the whole base (offset 0, one size byte) and an insert of tail.
	delta := []byte{byte(len(base)), byte(len(base) + len(tail)), 0x90, byte(len(base)), byte(len(tail))}
	delta = append(delta, tail...)
	entryHeader(6, len(delta))
	if deltaAt-baseAt >= 128 {
		t.Fatal("deltaPack encodes the distance to the base in one byte: keep the base entry under 128 bytes")
	}
	buf.WriteByte(byte(deltaAt - baseAt)) // the distance back to the base
	deflate(delta)
	end := buf.Len()
	sum := sha1.Sum(buf.Bytes())
	buf.Write(sum[:])

	pack = buf.Bytes()
	resolved = append(append([]byte(nil), base...), tail...)
	crc := func(from, to int) uint32 { return crc32.ChecksumIEEE(pack[from:to]) }
	entries = []mergeEntry{
		{hash: plumbing.ComputeHash(plumbing.BlobObject, base), offset: int64(baseAt), crc: crc(baseAt, deltaAt)},
		{hash: plumbing.ComputeHash(plumbing.BlobObject, resolved), offset: int64(deltaAt), crc: crc(deltaAt, end)},
	}
	return pack, entries, resolved
}

// installPack writes pack and an index of entries for it under gitDir, as
// pack-<its trailer>, and returns its base path.
func installPack(t *testing.T, gitDir string, pack []byte, entries []mergeEntry) string {
	t.Helper()
	checksum := plumbing.Hash(pack[len(pack)-20:])
	packDir := filepath.Join(gitDir, "objects", "pack")
	if err := os.MkdirAll(packDir, 0o755); err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(packDir, "pack-"+checksum.String())
	for ext, data := range map[string][]byte{".pack": pack, ".idx": encodePackIndex(entries, checksum)} {
		if err := os.WriteFile(base+ext, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return base
}

// TestMergeResolvesADeltaAndChecksWhatItResolvedTo merges a pack that
// stores an object as a delta. With an index that names the object by its
// id, the merge stores it whole, and the merged pack reads back as the
// object. With an index that is whole itself but names the delta by another
// id, the merge must refuse: the reader that resolves the delta looks the
// id up and trusts the index, so the merge used to store the content under
// the id the index gave it, in a pack that then vouched for it.
func TestMergeResolvesADeltaAndChecksWhatItResolvedTo(t *testing.T) {
	t.Parallel()
	pack, entries, resolved := deltaPack(t, []byte("the base of a delta, kept whole in its pack\n"), []byte("and what the delta appends\n"))
	other := []byte("an object of another pack\n")

	t.Run("an index that names the object", func(t *testing.T) {
		t.Parallel()
		gitDir := gittest.NewBareRepo(t)
		installPack(t, gitDir, pack, entries)
		ops := PlatformOps()
		files, err := EncodePack([]PackObject{{Hash: plumbing.ComputeHash(plumbing.BlobObject, other), Type: plumbing.BlobObject, Data: other}}, ops)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := WritePackFiles(gitDir, files, false, ops); err != nil {
			t.Fatal(err)
		}
		packs, err := ListPacks(filepath.Join(gitDir, "objects", "pack"))
		if err != nil || len(packs) != 2 {
			t.Fatalf("the fixture has %d packs, want 2: %v", len(packs), err)
		}
		merged, err := MergePacks(context.Background(), gitDir, packs, false, ops)
		if err != nil {
			t.Fatalf("MergePacks over a pack with a delta: %v", err)
		}
		for _, p := range packs {
			for _, ext := range []string{".pack", ".idx"} {
				if err := os.Remove(p.Base + ext); err != nil {
					t.Fatal(err)
				}
			}
		}
		reader := packread.NewReader(filepath.Join(gitDir, "objects"))
		defer func() { _ = reader.Close() }()
		obj, err := reader.Object(entries[1].hash)
		if err != nil || !bytes.Equal(obj.Bytes(), resolved) {
			t.Fatalf("the object of the delta, read from the merged pack %s: %q, %v; want %q", filepath.Base(merged), obj.Bytes(), err, resolved)
		}
	})

	t.Run("an index that names another object", func(t *testing.T) {
		t.Parallel()
		gitDir := gittest.NewBareRepo(t)
		wrong := append([]mergeEntry(nil), entries...)
		wrong[1].hash = plumbing.ComputeHash(plumbing.BlobObject, []byte("not what the delta resolves to\n"))
		installPack(t, gitDir, pack, wrong)
		ops := PlatformOps()
		files, err := EncodePack([]PackObject{{Hash: plumbing.ComputeHash(plumbing.BlobObject, other), Type: plumbing.BlobObject, Data: other}}, ops)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := WritePackFiles(gitDir, files, false, ops); err != nil {
			t.Fatal(err)
		}
		packs, err := ListPacks(filepath.Join(gitDir, "objects", "pack"))
		if err != nil || len(packs) != 2 {
			t.Fatalf("the fixture has %d packs, want 2: %v", len(packs), err)
		}
		requireMergeRefused(t, gitDir, packs, "does not hash to its id")
	})
}

// TestMergeAllocatesByThePacksItReads bounds what a merge of the packs of
// two dozen writes allocates: it used to make a read buffer of 256 KiB for
// every source pack, whatever its size, 6 MiB for 24 packs of 35 KiB, which
// was most of what the merge, and four tenths of what a write, allocated.
// One reader now serves every source, no larger than the largest of them.
//
// It does not run in parallel: the count is the process's, and the tests
// that do run in parallel wait until it ended.
func TestMergeAllocatesByThePacksItReads(t *testing.T) {
	gitDir := gittest.NewBareRepo(t)
	packs := writeMergeBenchPacks(t, gitDir)
	ops := PlatformOps()
	var total int64
	for _, p := range packs {
		total += p.Size
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	if _, err := MergePacks(context.Background(), gitDir, packs, false, ops); err != nil {
		t.Fatalf("MergePacks: %v", err)
	}
	runtime.ReadMemStats(&after)

	// The merged pack passes through a write buffer and an index is built
	// for it: twice the bytes merged is room for both, and far below a
	// buffer per source.
	allocated, limit := int64(after.TotalAlloc-before.TotalAlloc), 2*total
	if allocated > limit {
		t.Fatalf("a merge of %d packs of %d bytes in all allocated %d bytes, want at most %d", len(packs), total, allocated, limit)
	}
}

// TestCompactionErrorsSayWhatFailed pins the step two errors of the
// compaction name, which they used to return as the operating system worded
// them, without a word of what the compaction was doing: listing the packs
// of a directory it cannot read, and checking a source whose pack is gone.
func TestCompactionErrorsSayWhatFailed(t *testing.T) {
	t.Parallel()
	notADir := filepath.Join(t.TempDir(), "pack")
	if err := os.WriteFile(notADir, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	// Not on Windows, whose error for a file listed as a directory is not
	// one this test can name without running there.
	if packs, err := ListPacks(notADir); runtime.GOOS != "windows" && (err == nil || !strings.HasPrefix(err.Error(), "list packs: ") || packs != nil) {
		t.Fatalf("ListPacks of a file = %v, %v; want an error that says it was listing packs", packs, err)
	}

	gitDir, packs := mergeFixture(t)
	gone := packs[0].Base + ".pack"
	if err := os.Chmod(gone, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(gone); err != nil {
		t.Fatal(err)
	}
	_, err := MergePacks(context.Background(), gitDir, packs, false, PlatformOps())
	if want := "read pack " + filepath.Base(gone) + ": "; err == nil || !strings.HasPrefix(err.Error(), want) || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("MergePacks with a source pack gone: %v; want %q before the cause, which still matches os.ErrNotExist", err, want)
	}
}

// TestPlatformOpsGivesEachTableDeflateStatesOfItsOwn checks who owns the
// deflate states packs are compressed with: the table a runtime asked for,
// and every copy of it, not the process. Two tables share none, and a pack
// encodes the same with either.
func TestPlatformOpsGivesEachTableDeflateStatesOfItsOwn(t *testing.T) {
	t.Parallel()
	first, second := PlatformOps(), PlatformOps()
	if first.deflaters == nil || first.deflaters == second.deflaters {
		t.Fatal("two tables of the platform share their deflate states, or have none")
	}
	if copied := first; copied.deflaters != first.deflaters {
		t.Fatal("a copy of a table does not share the deflate states of the table it was copied from")
	}
	data := []byte(strings.Repeat("the same bytes, whoever compresses them\n", 40))
	objects := []PackObject{{Hash: plumbing.ComputeHash(plumbing.BlobObject, data), Type: plumbing.BlobObject, Data: data}}
	a, err := EncodePack(objects, first)
	if err != nil {
		t.Fatal(err)
	}
	b, err := EncodePack(objects, second)
	if err != nil || !bytes.Equal(a.pack, b.pack) || !bytes.Equal(a.idx, b.idx) {
		t.Fatalf("one pack encoded with two tables differs: %v", err)
	}
}
