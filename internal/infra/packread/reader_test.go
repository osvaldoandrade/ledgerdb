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

func requireGit(t testing.TB) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
}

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
// trees and blobs, like a LedgerDB repository.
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

func newRepo(t testing.TB) string {
	t.Helper()
	requireGit(t)
	dir := t.TempDir()
	runGit(t, dir, nil, "init", "--quiet", "--bare", "-b", "main", ".")
	return dir
}

type catObject struct {
	typ  plumbing.ObjectType
	data []byte
}

// allObjects reads every object of the repository through git cat-file.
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

func checkAllObjects(t *testing.T, dir string, r *Reader, want map[plumbing.Hash]catObject) {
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
	checkAllObjects(t, dir, r, want)
}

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
	checkAllObjects(t, dir, r, want)
}

func TestReaderSearchesEveryPackAndRescans(t *testing.T) {
	dir := newRepo(t)
	fastImportHistory(t, dir, 40, 12, "")
	runGit(t, dir, nil, "repack", "-adf", "--quiet")
	r := NewReader(filepath.Join(dir, "objects"))
	defer func() { _ = r.Close() }()
	checkAllObjects(t, dir, r, allObjects(t, dir))

	// A second pack written after the reader scanned: found on the miss.
	head := strings.TrimSpace(string(runGit(t, dir, nil, "rev-parse", "refs/heads/main")))
	fastImportHistory(t, dir, 20, 12, head)
	runGit(t, dir, nil, "repack", "-d", "--quiet")
	if packs, _ := filepath.Glob(filepath.Join(dir, "objects", "pack", "*.pack")); len(packs) < 2 {
		t.Fatalf("want several packs, have %d", len(packs))
	}
	checkAllObjects(t, dir, r, allObjects(t, dir))

	// Everything consolidated (old packs deleted): the reader follows.
	runGit(t, dir, nil, "repack", "-adf", "--quiet")
	checkAllObjects(t, dir, r, allObjects(t, dir))

	// Close drops the files; the reader reopens on demand.
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	checkAllObjects(t, dir, r, allObjects(t, dir))
}

// A repack deletes a pack whose index the reader has open but whose data it
// never opened: the lookup finds the object through the open index, fails to
// open the pack, and must look again in the packs that replaced it.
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

	checkAllObjects(t, dir, r, want)
}

// Two compactions run while one lookup does: the first replaces the pack the
// reader listed, the second replaces the pack its rescan found. Compaction
// publishes the merged pack before deleting the old ones, so the object is
// always in the directory, and the lookup must keep following the packs until
// they settle instead of giving up after one rescan.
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
	testHookOpenIndex = func(name string) {
		if compactions == 2 {
			return
		}
		compactions++
		replacePack(t, filepath.Join(packDir, name), filepath.Join(packDir, fmt.Sprintf("pack-%040d", compactions)))
	}
	defer func() { testHookOpenIndex = nil }()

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
	checkAllObjects(t, dir, r, want)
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

func TestReaderBaseCacheEviction(t *testing.T) {
	dir := newRepo(t)
	fastImportHistory(t, dir, 60, 9, "")
	runGit(t, dir, nil, "repack", "-adf", "--quiet", "--depth=50")
	want := allObjects(t, dir)
	r := NewReader(filepath.Join(dir, "objects"))
	defer func() { _ = r.Close() }()
	r.bases = newBaseCache(16 << 10)
	checkAllObjects(t, dir, r, want)
	if r.bases.size > r.bases.limit {
		t.Fatalf("base cache holds %d bytes, limit %d", r.bases.size, r.bases.limit)
	}
}

func TestReaderEmptyRepository(t *testing.T) {
	dir := newRepo(t)
	r := NewReader(filepath.Join(dir, "objects"))
	if _, err := r.Object(plumbing.NewHash("1111111111111111111111111111111111111111")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Object() error = %v, want ErrNotFound", err)
	}
}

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
// offsets, using the 64-bit table for offsets that need it.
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

func TestApplyDeltaRejectsOutOfRangeCopies(t *testing.T) {
	base := []byte("0123456789")
	cases := map[string][]byte{
		"copy past base end":   {10, 4, 0x91, 8, 4},          // copy off=8 size=4
		"base size mismatch":   {9, 1, 1, 'x'},               // declares 9-byte base
		"insert past target":   {10, 1, 2, 'x', 'y'},         // target is 1 byte
		"reserved opcode":      {10, 1, 0},                   // opcode 0
		"short target":         {10, 3, 1, 'x'},              // produces 1 of 3 bytes
		"truncated copy":       {10, 4, 0x91, 8},             // missing size byte
		"oversized dst header": {10, 0xff, 0xff, 0xff, 0x7f}, // ~32 GiB target
	}
	for name, delta := range cases {
		if _, err := applyDelta(base, delta); err == nil {
			t.Errorf("%s: applyDelta accepted %v", name, delta)
		}
	}
	got, err := applyDelta(base, []byte{10, 6, 0x91, 2, 3, 3, 'a', 'b', 'c'})
	if err != nil || string(got) != "234abc" {
		t.Fatalf("applyDelta = %q, %v", got, err)
	}
}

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
