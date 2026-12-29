package packread

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
)

// requireGit skips the calling test or benchmark when git is not on PATH:
// the fixtures that use it are written by git itself.
//
// Time: O(d) | Space: O(1), where d is the number of directories on PATH.
func requireGit(t testing.TB) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
}

// runGit runs git with args in dir, stdin as its input, and returns what it
// printed on stdout. The system and global configuration are ignored and
// the author and committer are fixed, so what git writes does not depend on
// the machine. It fails the test, with git's stderr, when git fails.
//
// Time: O(g) | Space: O(o), where g is the work of the git command and o
// the size of its output.
func runGit(t testing.TB, dir string, stdin io.Reader, args ...string) []byte {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Stdin = stdin
	cmd.Env = append(os.Environ(),
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull,
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return out
}

// fastImportHistory writes commits that rewrite the same JSON documents again
// and again in a sharded tree, so packs end up full of deep delta chains for
// trees and blobs, like a LedgerDB repository. Each commit rewrites a third
// of the docs documents; the first one continues the branch main from the
// commit from, unless from is empty. The commit times are fixed, so the
// same arguments give the same objects. It fails the test when git does.
//
// Time: O(c·d) | Space: O(c·d), plus git fast-import's work, where c is
// commits and d is docs (each document is about 2 KiB).
func fastImportHistory(t testing.TB, dir string, commits, docs int, from string) {
	t.Helper()
	var stream bytes.Buffer
	for c := 0; c < commits; c++ {
		fmt.Fprintf(&stream, "commit refs/heads/main\ncommitter t <t@example.com> %d +0000\n", 1700000000+c)
		msg := fmt.Sprintf("commit %d", c)
		fmt.Fprintf(&stream, "data %d\n%s\n", len(msg), msg)
		if c == 0 && from != "" {
			fmt.Fprintf(&stream, "from %s\n", from)
		}
		for d := c % 3; d < docs; d += 3 {
			var body strings.Builder
			fmt.Fprintf(&body, "{\"id\":%d,\"rev\":%d,\"items\":[", d, c)
			for i := 0; i < 40+d%7; i++ {
				if i > 0 {
					body.WriteByte(',')
				}
				fmt.Fprintf(&body, "{\"n\":%d,\"label\":\"item %d of document %d\"}", i, i, d)
			}
			body.WriteString("]}")
			path := fmt.Sprintf("state/app/%02x/%02x/DOC_%04d/tx/current.json", d%256, (d*7)%256, d)
			fmt.Fprintf(&stream, "M 100644 inline %s\ndata %d\n%s\n", path, body.Len(), body.String())
		}
		stream.WriteString("\n")
	}
	runGit(t, dir, &stream, "fast-import", "--quiet")
}

// newRepo returns an empty bare repository, whose branch is main, in a
// directory the test removes when it ends. It skips the test when git is
// not installed.
//
// Time: O(1) | Space: O(1), plus git init.
func newRepo(t testing.TB) string {
	t.Helper()
	requireGit(t)
	dir := t.TempDir()
	runGit(t, dir, nil, "init", "--quiet", "--bare", "-b", "main", ".")
	return dir
}

// catObject is an object as git cat-file prints it: its type and content.
type catObject struct {
	typ  plumbing.ObjectType
	data []byte
}

// allObjects reads every object of the repository through git cat-file,
// keyed by id. It fails the test on output it cannot parse.
//
// Time: O(B) | Space: O(B), where B is the total size of the objects.
func allObjects(t testing.TB, dir string) map[plumbing.Hash]catObject {
	t.Helper()
	out := runGit(t, dir, nil, "cat-file", "--batch-all-objects", "--batch")
	objects := make(map[plumbing.Hash]catObject)
	r := bufio.NewReader(bytes.NewReader(out))
	for {
		header, err := r.ReadString('\n')
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		fields := strings.Fields(header)
		if len(fields) != 3 {
			t.Fatalf("unexpected cat-file header %q", header)
		}
		size, err := strconv.Atoi(fields[2])
		if err != nil {
			t.Fatal(err)
		}
		data := make([]byte, size+1)
		if _, err := io.ReadFull(r, data); err != nil {
			t.Fatal(err)
		}
		typ, err := plumbing.ParseObjectType(fields[1])
		if err != nil {
			t.Fatal(err)
		}
		objects[plumbing.NewHash(fields[0])] = catObject{typ: typ, data: data[:size]}
	}
	return objects
}

// countDeltas counts the OFS_DELTA and REF_DELTA entries of every pack of
// the repository at dir, reading each entry's header with the package's own
// parser at the offsets git show-index lists. It proves that a fixture
// holds the kind of delta its test is about, and fails the test when a pack
// cannot be read.
//
// Time: O(n) | Space: O(n), plus one git show-index per pack, where n is
// the number of entries of the largest pack.
func countDeltas(t testing.TB, dir string) (ofs, ref int) {
	t.Helper()
	packs, _ := filepath.Glob(filepath.Join(dir, "objects", "pack", "*.pack"))
	for _, pack := range packs {
		idxPath := strings.TrimSuffix(pack, ".pack") + ".idx"
		idx, err := openPackIndex(idxPath)
		if err != nil {
			t.Fatal(err)
		}
		p, err := openPackFile(pack, idx)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(idxPath)
		if err != nil {
			t.Fatal(err)
		}
		for _, off := range runGitShowIndex(t, dir, raw) {
			h, err := p.header(off)
			if err != nil {
				t.Fatal(err)
			}
			switch h.typ {
			case objOfsDelta:
				ofs++
			case objRefDelta:
				ref++
			}
		}
		_ = p.close()
		_ = idx.close()
	}
	return ofs, ref
}

// runGitShowIndex returns the pack offset of every entry of the index idx,
// in the order git show-index prints them (by id). It keeps the offsets
// alone, unlike charGitShowIndex, which returns whole entries and checks
// the shape of each line: its callers only read the entry headers there.
//
// Time: O(n) | Space: O(n), plus git show-index, where n is the number of
// entries.
func runGitShowIndex(t testing.TB, dir string, idx []byte) []int64 {
	t.Helper()
	out := runGit(t, dir, bytes.NewReader(idx), "show-index")
	var offsets []int64
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		off, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		offsets = append(offsets, off)
	}
	return offsets
}

// checkAllObjects fails the test unless r returns every object of want with
// its type, content and id, and Has finds each one, and unless an id that
// is not stored is ErrNotFound for Object and false for Has. It also
// rehashes every object, which the reader itself does not do.
//
// Time: O(B) | Space: O(1), plus the reader's lookups, where B is the total
// size of the objects of want.
func checkAllObjects(t *testing.T, r *Reader, want map[plumbing.Hash]catObject) {
	t.Helper()
	for h, obj := range want {
		got, err := r.Object(h)
		if err != nil {
			t.Fatalf("Object(%s): %v", h, err)
		}
		if got.Type() != obj.typ || !bytes.Equal(got.Bytes(), obj.data) || got.Hash() != h {
			t.Fatalf("Object(%s) = %s/%d bytes, want %s/%d bytes", h, got.Type(), got.Size(), obj.typ, len(obj.data))
		}
		if plumbing.ComputeHash(got.Type(), got.Bytes()) != h {
			t.Fatalf("Object(%s): content hashes to another id", h)
		}
		ok, err := r.Has(h)
		if err != nil || !ok {
			t.Fatalf("Has(%s) = %v, %v", h, ok, err)
		}
	}
	missing := plumbing.NewHash("0123456789abcdef0123456789abcdef01234567")
	if _, err := r.Object(missing); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Object(missing) error = %v, want ErrNotFound", err)
	}
	if ok, err := r.Has(missing); err != nil || ok {
		t.Fatalf("Has(missing) = %v, %v", ok, err)
	}
}

// TestReaderMatchesGitWithOffsetDeltas checks every object of a delta-heavy
// pack of OFS_DELTA entries (deep chains of trees and blobs, like a
// LedgerDB repository) against git cat-file.
func TestReaderMatchesGitWithOffsetDeltas(t *testing.T) {
	dir := newRepo(t)
	fastImportHistory(t, dir, 120, 30, "")
	runGit(t, dir, nil, "repack", "-adf", "--quiet", "--depth=50", "--window=10")
	ofs, ref := countDeltas(t, dir)
	if ofs < 100 {
		t.Fatalf("fixture has %d offset deltas, want a delta-heavy pack", ofs)
	}
	_ = ref
	want := allObjects(t, dir)
	r := NewReader(filepath.Join(dir, "objects"))
	defer func() { _ = r.Close() }()
	checkAllObjects(t, r, want)
}

// TestReaderMatchesGitWithRefDeltas does the same for a pack whose deltas
// name their bases by id (REF_DELTA), as git writes them with
// repack.useDeltaBaseOffset turned off.
func TestReaderMatchesGitWithRefDeltas(t *testing.T) {
	dir := newRepo(t)
	fastImportHistory(t, dir, 80, 20, "")
	runGit(t, dir, nil, "-c", "repack.useDeltaBaseOffset=false", "repack", "-adf", "--quiet", "--depth=50", "--window=10")
	_, ref := countDeltas(t, dir)
	if ref < 100 {
		t.Fatalf("fixture has %d ref deltas, want a REF_DELTA pack", ref)
	}
	want := allObjects(t, dir)
	r := NewReader(filepath.Join(dir, "objects"))
	defer func() { _ = r.Close() }()
	checkAllObjects(t, r, want)
}

// TestReaderSearchesEveryPackAndRescans checks that the reader follows the
// pack directory: a pack written after its first scan is found on the miss
// that follows, a full repack that deletes the old packs is followed, and
// Close only drops the open files, which the next lookup opens again.
func TestReaderSearchesEveryPackAndRescans(t *testing.T) {
	dir := newRepo(t)
	fastImportHistory(t, dir, 40, 12, "")
	runGit(t, dir, nil, "repack", "-adf", "--quiet")
	r := NewReader(filepath.Join(dir, "objects"))
	defer func() { _ = r.Close() }()
	checkAllObjects(t, r, allObjects(t, dir))

	// A second pack written after the reader scanned: found on the miss.
	head := strings.TrimSpace(string(runGit(t, dir, nil, "rev-parse", "refs/heads/main")))
	fastImportHistory(t, dir, 20, 12, head)
	runGit(t, dir, nil, "repack", "-d", "--quiet")
	if packs, _ := filepath.Glob(filepath.Join(dir, "objects", "pack", "*.pack")); len(packs) < 2 {
		t.Fatalf("want several packs, have %d", len(packs))
	}
	checkAllObjects(t, r, allObjects(t, dir))

	// Everything consolidated (old packs deleted): the reader follows.
	runGit(t, dir, nil, "repack", "-adf", "--quiet")
	checkAllObjects(t, r, allObjects(t, dir))

	// Close drops the files; the reader reopens on demand.
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	checkAllObjects(t, r, allObjects(t, dir))
}

// TestReaderRecoversFromPackDeletedAfterItsIndexWasRead covers a repack that
// deletes a pack whose index the reader has open but whose data it never
// opened: the lookup finds the object through the open index, fails to open
// the pack, and must look again in the packs that replaced it.
func TestReaderRecoversFromPackDeletedAfterItsIndexWasRead(t *testing.T) {
	dir := newRepo(t)
	fastImportHistory(t, dir, 10, 4, "")
	runGit(t, dir, nil, "repack", "-adf", "--quiet")
	packDir := filepath.Join(dir, "objects", "pack")
	idxs, err := filepath.Glob(filepath.Join(packDir, "pack-*.idx"))
	if err != nil || len(idxs) != 1 {
		t.Fatalf("want one pack, have %v (%v)", idxs, err)
	}
	oldBase := strings.TrimSuffix(idxs[0], ".idx")
	want := allObjects(t, dir)

	r := NewReader(filepath.Join(dir, "objects"))
	defer func() { _ = r.Close() }()
	var h plumbing.Hash
	for h = range want {
		break
	}
	// Has opens the index only.
	if ok, err := r.Has(h); err != nil || !ok {
		t.Fatalf("Has(%s) = %v, %v", h, ok, err)
	}

	// The same objects under another name, then the old pack goes (.pack
	// first, as git and compaction delete; on Windows the index stays while
	// the reader keeps it open).
	newBase := filepath.Join(packDir, "pack-"+strings.Repeat("ab", 20))
	for _, ext := range []string{".pack", ".idx"} {
		data, err := os.ReadFile(oldBase + ext)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(newBase+ext, data, 0o444); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Remove(oldBase + ".pack"); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(oldBase + ".idx")

	checkAllObjects(t, r, want)
}

// TestReaderFollowsCompactionsDuringOneLookup runs two compactions during
// one lookup: the first replaces the pack the reader listed, the second
// replaces the pack its rescan found. Compaction publishes the merged pack
// before deleting the old ones, so the object is always in the directory,
// and the lookup must keep following the packs until they settle instead of
// giving up after one rescan.
func TestReaderFollowsCompactionsDuringOneLookup(t *testing.T) {
	dir := newRepo(t)
	fastImportHistory(t, dir, 10, 4, "")
	runGit(t, dir, nil, "repack", "-adf", "--quiet")
	packDir := filepath.Join(dir, "objects", "pack")
	want := allObjects(t, dir)
	var h plumbing.Hash
	for h = range want {
		break
	}

	r := NewReader(filepath.Join(dir, "objects"))
	defer func() { _ = r.Close() }()
	// List the packs without opening any index.
	if _, err := r.rescan(); err != nil {
		t.Fatal(err)
	}

	compactions := 0
	r.openIndexHook = func(name string) {
		if compactions == 2 {
			return
		}
		compactions++
		replacePack(t, filepath.Join(packDir, name), filepath.Join(packDir, fmt.Sprintf("pack-%040d", compactions)))
	}

	obj, err := r.Object(h)
	if err != nil {
		t.Fatalf("Object(%s) after two compactions: %v", h, err)
	}
	if !bytes.Equal(obj.data, want[h].data) {
		t.Fatalf("Object(%s) returned other data", h)
	}
	if compactions != 2 {
		t.Fatalf("the lookup saw %d compactions, want 2", compactions)
	}
}

// replacePack stores the pack at oldBase under newBase, then deletes it, the
// way a compaction publishes a merged pack before removing what it merged.
// It fails the test when a file cannot be copied or removed.
//
// Time: O(s) | Space: O(s), where s is the size of the pack and its index.
func replacePack(t testing.TB, oldBase, newBase string) {
	t.Helper()
	for _, ext := range []string{".pack", ".idx"} {
		data, err := os.ReadFile(oldBase + ext)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(newBase+ext, data, 0o444); err != nil {
			t.Fatal(err)
		}
	}
	for _, ext := range []string{".pack", ".idx"} {
		if err := os.Remove(oldBase + ext); err != nil {
			t.Fatal(err)
		}
	}
}

// TestReaderSampledIndexMatchesBinarySearch checks that an index switched
// to sampled lookups, which a fixture of at least 8·sampleStride objects
// makes it do, still finds every stored id, and finds none of the ids that
// differ from a stored one by one in the last byte.
func TestReaderSampledIndexMatchesBinarySearch(t *testing.T) {
	dir := newRepo(t)
	fastImportHistory(t, dir, 150, 90, "")
	runGit(t, dir, nil, "repack", "-adf", "--quiet")
	want := allObjects(t, dir)
	if len(want) < 8*sampleStride {
		t.Fatalf("fixture has %d objects, want enough to sample", len(want))
	}
	r := NewReader(filepath.Join(dir, "objects"))
	defer func() { _ = r.Close() }()
	checkAllObjects(t, r, want)
	sampled := false
	for _, p := range r.packs {
		if p.idx != nil && p.idx.samples != nil {
			sampled = true
		}
	}
	if !sampled {
		t.Fatal("index never switched to sampled lookups")
	}
	// Hashes right before, between and after the stored ones.
	for h := range want {
		for _, delta := range []int{-1, 1} {
			probe := h
			i := len(probe) - 1
			probe[i] = byte(int(probe[i]) + delta)
			if _, ok := want[probe]; ok {
				continue
			}
			if ok, err := r.Has(probe); err != nil || ok {
				t.Fatalf("Has(%s) = %v, %v", probe, ok, err)
			}
		}
	}
}

// TestReaderBaseCacheEviction checks that a base cache of 16 KiB, far less
// than the bases of deep delta chains need, still serves every object and
// never holds more than its limit.
func TestReaderBaseCacheEviction(t *testing.T) {
	dir := newRepo(t)
	fastImportHistory(t, dir, 60, 9, "")
	runGit(t, dir, nil, "repack", "-adf", "--quiet", "--depth=50")
	want := allObjects(t, dir)
	r := NewReader(filepath.Join(dir, "objects"))
	defer func() { _ = r.Close() }()
	r.bases = newBaseCache(16 << 10)
	checkAllObjects(t, r, want)
	if r.bases.size > r.bases.limit {
		t.Fatalf("base cache holds %d bytes, limit %d", r.bases.size, r.bases.limit)
	}
}

// TestReaderEmptyRepository checks that a repository with no pack answers
// ErrNotFound, which the git adapter takes for "not stored".
func TestReaderEmptyRepository(t *testing.T) {
	dir := newRepo(t)
	r := NewReader(filepath.Join(dir, "objects"))
	if _, err := r.Object(plumbing.NewHash("1111111111111111111111111111111111111111")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Object() error = %v, want ErrNotFound", err)
	}
}

// TestReaderReportsCorruptPacks checks that damaged compressed data never
// passes for an object: every read returns the exact object or an error
// that IsCorrupt (or ErrUnsupported) matches, and at least one read fails.
func TestReaderReportsCorruptPacks(t *testing.T) {
	dir := newRepo(t)
	fastImportHistory(t, dir, 30, 6, "")
	runGit(t, dir, nil, "repack", "-adf", "--quiet")
	want := allObjects(t, dir)
	packs, _ := filepath.Glob(filepath.Join(dir, "objects", "pack", "*.pack"))
	if len(packs) != 1 {
		t.Fatalf("want one pack, have %d", len(packs))
	}
	raw, err := os.ReadFile(packs[0])
	if err != nil {
		t.Fatal(err)
	}
	idxRaw, err := os.ReadFile(strings.TrimSuffix(packs[0], ".pack") + ".idx")
	if err != nil {
		t.Fatal(err)
	}
	idx, err := openPackIndex(strings.TrimSuffix(packs[0], ".pack") + ".idx")
	if err != nil {
		t.Fatal(err)
	}
	pf, err := openPackFile(packs[0], idx)
	if err != nil {
		t.Fatal(err)
	}
	// Damage the compressed data (not the entry headers) of every fifth
	// object: each read must then return the exact object or a corruption
	// error, never wrong bytes and never a panic.
	for i, off := range runGitShowIndex(t, dir, idxRaw) {
		if i%5 != 0 {
			continue
		}
		h, err := pf.header(off)
		if err != nil {
			t.Fatal(err)
		}
		raw[h.dataStart+3] ^= 0x5a
	}
	_ = pf.close()
	_ = idx.close()
	if err := os.Chmod(packs[0], 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(packs[0], raw, 0o644); err != nil {
		t.Fatal(err)
	}
	r := NewReader(filepath.Join(dir, "objects"))
	defer func() { _ = r.Close() }()
	failures := 0
	for h, obj := range want {
		got, err := r.Object(h)
		if err != nil {
			if !IsCorrupt(err) && !errors.Is(err, ErrUnsupported) {
				t.Fatalf("Object(%s) error = %v, want a corruption error", h, err)
			}
			failures++
			continue
		}
		if got.Type() != obj.typ || !bytes.Equal(got.Bytes(), obj.data) {
			t.Fatalf("Object(%s) returned wrong content without an error", h)
		}
	}
	if failures == 0 {
		t.Fatal("corrupting the pack produced no errors")
	}
}

// TestReaderRejectsTruncatedIndex checks that an index cut in half is
// reported as corrupt, not as a missing object, which the git adapter would
// take for "not stored".
func TestReaderRejectsTruncatedIndex(t *testing.T) {
	dir := newRepo(t)
	fastImportHistory(t, dir, 5, 3, "")
	runGit(t, dir, nil, "repack", "-adf", "--quiet")
	idxs, _ := filepath.Glob(filepath.Join(dir, "objects", "pack", "*.idx"))
	raw, _ := os.ReadFile(idxs[0])
	_ = os.Chmod(idxs[0], 0o644)
	if err := os.WriteFile(idxs[0], raw[:len(raw)/2], 0o644); err != nil {
		t.Fatal(err)
	}
	r := NewReader(filepath.Join(dir, "objects"))
	defer func() { _ = r.Close() }()
	for h := range allObjectsFromIdx(t, raw) {
		if _, err := r.Object(h); !IsCorrupt(err) {
			t.Fatalf("Object(%s) error = %v, want a corruption error", h, err)
		}
		break
	}
}

// allObjectsFromIdx returns the ids a version 2 index lists, read straight
// from its bytes: the count at the end of the fan-out table, then the
// sorted ids. raw must hold the fan-out table and every id.
//
// Time: O(n) | Space: O(n), where n is the number of entries.
func allObjectsFromIdx(t testing.TB, raw []byte) map[plumbing.Hash]struct{} {
	t.Helper()
	count := binary.BigEndian.Uint32(raw[idxHeaderLen+255*4:])
	out := make(map[plumbing.Hash]struct{}, count)
	for i := uint32(0); i < count; i++ {
		var h plumbing.Hash
		copy(h[:], raw[idxNamesStart+int(i)*20:])
		out[h] = struct{}{}
	}
	return out
}

// buildIndex assembles a version 2 index for the given sorted names and
// offsets, using the 64-bit table for offsets that need it. Its CRC-32
// table and its trailer (the checksums of the pack and of the index) are
// zeros, unlike charIndex, which writes what git writes: its callers open
// the index alone, and openPackIndex checks neither.
//
// Time: O(n) | Space: O(n), where n is len(names).
func buildIndex(names []plumbing.Hash, offsets []int64) []byte {
	var buf bytes.Buffer
	buf.WriteString(idxMagic)
	_ = binary.Write(&buf, binary.BigEndian, uint32(2))
	var fanout [256]uint32
	for _, n := range names {
		for b := int(n[0]); b < 256; b++ {
			fanout[b]++
		}
	}
	_ = binary.Write(&buf, binary.BigEndian, fanout)
	for _, n := range names {
		buf.Write(n[:])
	}
	buf.Write(make([]byte, 4*len(names))) // crc32
	var large []int64
	for _, off := range offsets {
		if off < idxLargeOffset {
			_ = binary.Write(&buf, binary.BigEndian, uint32(off))
			continue
		}
		_ = binary.Write(&buf, binary.BigEndian, uint32(idxLargeOffset|len(large)))
		large = append(large, off)
	}
	for _, off := range large {
		_ = binary.Write(&buf, binary.BigEndian, uint64(off))
	}
	buf.Write(make([]byte, idxTrailerLen))
	return buf.Bytes()
}

// TestIndexLargeOffsets checks two offsets above 4 GiB, which only the
// 64-bit table can hold, next to a small one, and a miss between two
// stored ids.
func TestIndexLargeOffsets(t *testing.T) {
	names := []plumbing.Hash{
		plumbing.NewHash("0a00000000000000000000000000000000000000"),
		plumbing.NewHash("7f00000000000000000000000000000000000000"),
		plumbing.NewHash("ff00000000000000000000000000000000000000"),
	}
	offsets := []int64{12, 5 << 30, 3<<31 + 7}
	path := filepath.Join(t.TempDir(), "pack-test.idx")
	if err := os.WriteFile(path, buildIndex(names, offsets), 0o644); err != nil {
		t.Fatal(err)
	}
	idx, err := openPackIndex(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = idx.close() }()
	for i, h := range names {
		off, ok, err := idx.find(h)
		if err != nil || !ok || off != offsets[i] {
			t.Fatalf("find(%s) = %d, %v, %v; want %d", h, off, ok, err, offsets[i])
		}
	}
	if _, ok, err := idx.find(plumbing.NewHash("7f00000000000000000000000000000000000001")); ok || err != nil {
		t.Fatalf("find(missing) = %v, %v", ok, err)
	}
}

// TestIndexRejectsBadLargeOffsetEntry checks that a 31-bit entry that points
// past the end of the 64-bit table is corruption, not a read out of range.
func TestIndexRejectsBadLargeOffsetEntry(t *testing.T) {
	names := []plumbing.Hash{plumbing.NewHash("1000000000000000000000000000000000000000")}
	raw := buildIndex(names, []int64{12})
	// Point the 32-bit offset at a 64-bit entry that does not exist.
	binary.BigEndian.PutUint32(raw[idxNamesStart+20+4:], idxLargeOffset|3)
	path := filepath.Join(t.TempDir(), "pack-test.idx")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	idx, err := openPackIndex(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = idx.close() }()
	if _, _, err := idx.find(names[0]); !IsCorrupt(err) {
		t.Fatalf("find() error = %v, want corruption", err)
	}
}

// TestApplyDeltaRejectsOutOfRangeCopies checks that malformed deltas
// (copies and inserts past either end, a wrong base size, a reserved
// opcode, a short target, a truncated copy, a target of 256 MiB that no
// instruction builds) are refused, that a target above maxObjectSize is
// refused as unsupported before it is allocated, and that a well-formed
// delta applies.
func TestApplyDeltaRejectsOutOfRangeCopies(t *testing.T) {
	base := []byte("0123456789")
	cases := map[string][]byte{
		"copy past base end": {10, 4, 0x91, 8, 4},          // copy off=8 size=4
		"base size mismatch": {9, 1, 1, 'x'},               // declares 9-byte base
		"insert past target": {10, 1, 2, 'x', 'y'},         // target is 1 byte
		"reserved opcode":    {10, 1, 0},                   // opcode 0
		"short target":       {10, 3, 1, 'x'},              // produces 1 of 3 bytes
		"truncated copy":     {10, 4, 0x91, 8},             // missing size byte
		"huge short target":  {10, 0xff, 0xff, 0xff, 0x7f}, // declares 2^28-1 bytes (allocated, under maxObjectSize), produces none
	}
	for name, delta := range cases {
		if _, err := applyDelta(base, delta); err == nil {
			t.Errorf("%s: applyDelta accepted %v", name, delta)
		}
	}
	// A target above maxObjectSize (here 2^30 bytes) is refused as
	// unsupported before anything is allocated for it.
	if _, err := applyDelta(base, []byte{10, 0x80, 0x80, 0x80, 0x80, 0x04}); !errors.Is(err, ErrUnsupported) {
		t.Errorf("oversized dst header: applyDelta = %v, want ErrUnsupported", err)
	}
	got, err := applyDelta(base, []byte{10, 6, 0x91, 2, 3, 3, 'a', 'b', 'c'})
	if err != nil || string(got) != "234abc" {
		t.Fatalf("applyDelta = %q, %v", got, err)
	}
}

// FuzzApplyDelta feeds arbitrary bases and deltas to applyDelta: it must
// never panic, and a delta it accepts must produce a target that is not
// nil, even an empty one.
func FuzzApplyDelta(f *testing.F) {
	f.Add([]byte("0123456789"), []byte{10, 6, 0x91, 2, 3, 3, 'a', 'b', 'c'})
	f.Add([]byte(""), []byte{0, 0})
	f.Fuzz(func(t *testing.T, base, delta []byte) {
		out, err := applyDelta(base, delta)
		if err == nil && out == nil {
			t.Fatal("nil output without error")
		}
	})
}

// FuzzPackHeader parses arbitrary bytes as the first entry of a pack:
// reading its header, and inflating it when it is a whole object, must
// never panic, whatever the bytes; errors are expected.
func FuzzPackHeader(f *testing.F) {
	f.Add([]byte{0x95, 0x0a, 0x78, 0x9c})
	f.Add([]byte{0xe5, 0x80, 0x80, 0x80, 0x01, 0x05})
	f.Fuzz(func(t *testing.T, entry []byte) {
		dir := t.TempDir()
		raw := append([]byte("PACK\x00\x00\x00\x02\x00\x00\x00\x00"), entry...)
		raw = append(raw, make([]byte, packTrailerLen)...)
		path := filepath.Join(dir, "p.pack")
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		pf, err := openPackFile(path, &packIndex{})
		if err != nil {
			return
		}
		defer func() { _ = pf.close() }()
		h, err := pf.header(packHeaderLen)
		if err != nil {
			return
		}
		if h.typ >= objCommit && h.typ <= objTag {
			_, _ = pf.inflate(h)
		}
	})
}
