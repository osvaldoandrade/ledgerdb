package packread

// Characterization tests of what the reader returns: the objects of every
// type and delta kind, from packs built by hand and from packs written by
// git, and the Object value itself.

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
)

// The git adapter hands an *Object to go-git as an encoded object. A refactor
// that drops a method breaks the build here, not in another package.
var _ plumbing.EncodedObject = (*Object)(nil)

// charTypedPack returns a pack that holds every object type twice, once whole
// and once as a delta, with both kinds of delta and a chain three deltas
// deep, and the objects a reader must return for it:
//
//	blob 1 whole <- blob 2 OFS_DELTA <- blob 3 OFS_DELTA <- blob 4 REF_DELTA
//	tree 1 whole <- tree 2 OFS_DELTA
//	commit 1 whole <- commit 2 REF_DELTA
//	tag 1 whole <- tag 2 OFS_DELTA
func charTypedPack() (*charPack, []charObject) {
	const ident = "t <t@example.com> 1700000000 +0000\n"
	p := &charPack{}
	var objects []charObject
	want := func(typ plumbing.ObjectType, content string) plumbing.Hash {
		id := plumbing.ComputeHash(typ, []byte(content))
		objects = append(objects, charObject{id: id, typ: typ, content: []byte(content)})
		return id
	}

	zero, one, two, three, four := "line zero\n", "line one\n", "line two\n", "line three\n", "line four\n"
	blob1 := one + two + three
	blob2 := blob1 + four
	blob3 := zero + blob2
	blob4 := zero + one + three + four
	b1 := want(plumbing.BlobObject, blob1)
	_, b1At := p.whole(objBlob, []byte(blob1))
	b2 := want(plumbing.BlobObject, blob2)
	b2At := p.ofsDelta(b2, b1At, charDelta(len(blob1), len(blob2),
		charCopy(0, len(blob1)), charInsert([]byte(four))))
	b3 := want(plumbing.BlobObject, blob3)
	p.ofsDelta(b3, b2At, charDelta(len(blob2), len(blob3),
		charInsert([]byte(zero)), charCopy(0, len(blob2))))
	b4 := want(plumbing.BlobObject, blob4)
	p.refDelta(b4, b3, charDelta(len(blob3), len(blob4),
		charCopy(0, len(zero+one)), charCopy(len(zero+one+two), len(three+four))))

	tree1 := "100644 a.txt\x00" + string(b1[:])
	entry2 := "100644 b.txt\x00" + string(b2[:])
	t1 := want(plumbing.TreeObject, tree1)
	_, t1At := p.whole(objTree, []byte(tree1))
	t2 := want(plumbing.TreeObject, tree1+entry2)
	p.ofsDelta(t2, t1At, charDelta(len(tree1), len(tree1+entry2),
		charCopy(0, len(tree1)), charInsert([]byte(entry2))))

	people := "author " + ident + "committer " + ident + "\n"
	commit1 := "tree " + t1.String() + "\n" + people + "first\n"
	c1 := want(plumbing.CommitObject, commit1)
	p.whole(objCommit, []byte(commit1))
	head2 := "tree " + t2.String() + "\nparent " + c1.String() + "\n"
	commit2 := head2 + people + "second\n"
	c2 := want(plumbing.CommitObject, commit2)
	p.refDelta(c2, c1, charDelta(len(commit1), len(commit2),
		charInsert([]byte(head2)), charCopy(len("tree "+t1.String()+"\n"), len(people)), charInsert([]byte("second\n"))))

	tagHead1 := "object " + c1.String() + "\ntype commit\ntag v1\n"
	tagShared := "tagger " + ident + "\nrelease "
	tag1 := tagHead1 + tagShared + "one\n"
	g1 := want(plumbing.TagObject, tag1)
	_, g1At := p.whole(objTag, []byte(tag1))
	tagHead2 := "object " + c2.String() + "\ntype commit\ntag v2\n"
	tag2 := tagHead2 + tagShared + "two\n"
	g2 := want(plumbing.TagObject, tag2)
	_ = g1
	p.ofsDelta(g2, g1At, charDelta(len(tag1), len(tag2),
		charInsert([]byte(tagHead2)), charCopy(len(tagHead1), len(tagShared)), charInsert([]byte("two\n"))))
	return p, objects
}

// TestCharSentinelsAndClassification pins the text of the two exported
// errors and what IsCorrupt answers. The git adapter (repocache.go) takes
// an error that errors.Is matches to ErrNotFound for "not stored" and lets
// go-git read the object on any other; IsCorrupt is how a caller tells
// damaged data from unsupported data. The texts reach users through wrapped
// errors: a refactor that renames a sentinel, wraps ErrNotFound or
// classifies by text changes what callers do.
func TestCharSentinelsAndClassification(t *testing.T) {
	if got := ErrNotFound.Error(); got != "packread: object not found" {
		t.Fatalf("ErrNotFound = %q", got)
	}
	if got := ErrUnsupported.Error(); got != "packread: unsupported" {
		t.Fatalf("ErrUnsupported = %q", got)
	}
	_, corrupt := applyDelta(nil, nil)
	if corrupt == nil || corrupt.Error() != "packread: corrupt pack data: truncated delta header" {
		t.Fatalf("applyDelta(nil, nil) error = %v", corrupt)
	}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"not found", ErrNotFound, false},
		{"unsupported", ErrUnsupported, false},
		{"another error with the same text", errors.New("packread: corrupt pack data"), false},
		{"corrupt data", corrupt, true},
		{"corrupt data, wrapped by a caller", fmt.Errorf("resolve: %w", corrupt), true},
	} {
		if got := IsCorrupt(tc.err); got != tc.want {
			t.Errorf("IsCorrupt(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
	if errors.Is(corrupt, ErrUnsupported) || errors.Is(corrupt, ErrNotFound) {
		t.Fatalf("a corruption error must be neither ErrUnsupported nor ErrNotFound: %v", corrupt)
	}

	// A missing object is ErrNotFound itself, with nothing around its text.
	var p charPack
	id, _ := p.whole(objBlob, []byte("present\n"))
	pack := p.pack()
	objectsDir, packDir := charObjectsDir(t)
	charInstall(t, packDir, "one", pack, p.index(pack, charNoLimit))
	r := charReader(t, objectsDir)
	charWantObject(t, r, charObject{id: id, typ: plumbing.BlobObject, content: []byte("present\n")})
	missing := plumbing.NewHash("0123456789abcdef0123456789abcdef01234567")
	obj, err := r.Object(missing)
	if obj != nil || !errors.Is(err, ErrNotFound) || err.Error() != "packread: object not found" {
		t.Fatalf("Object(missing) = %v, %v; want nil, ErrNotFound", obj, err)
	}
	if ok, err := r.Has(missing); ok || err != nil {
		t.Fatalf("Has(missing) = %v, %v; want false, nil", ok, err)
	}
}

// TestCharObjectIsAReadOnlyEncodedObject pins every method of Object: the
// setters do nothing, Writer fails with a fixed text, Reader and Bytes give
// the content, and Hash is the id the caller asked for. go-git decodes
// commits and trees through this interface, so a method that starts to
// mutate, copy or fail changes every read of the database.
func TestCharObjectIsAReadOnlyEncodedObject(t *testing.T) {
	content := []byte("read only content\n")
	var p charPack
	id, _ := p.whole(objBlob, content)
	pack := p.pack()
	objectsDir, packDir := charObjectsDir(t)
	charInstall(t, packDir, "one", pack, p.index(pack, charNoLimit))
	obj, err := charReader(t, objectsDir).Object(id)
	if err != nil {
		t.Fatal(err)
	}

	obj.SetType(plumbing.TreeObject)
	obj.SetSize(1)
	if obj.Hash() != id || obj.Type() != plumbing.BlobObject || obj.Size() != int64(len(content)) {
		t.Fatalf("after the setters: %s %s %d bytes; want %s blob %d bytes", obj.Hash(), obj.Type(), obj.Size(), id, len(content))
	}
	for i := 0; i < 2; i++ { // every reader starts at the first byte
		rc, err := obj.Reader()
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(rc)
		if err != nil || !bytes.Equal(got, content) {
			t.Fatalf("Reader() content = %q, %v", got, err)
		}
		if err := rc.Close(); err != nil {
			t.Fatalf("Reader().Close() = %v", err)
		}
	}
	w, err := obj.Writer()
	if w != nil || err == nil || err.Error() != "packread: object is read only" {
		t.Fatalf("Writer() = %v, %v", w, err)
	}
	first, second := obj.Bytes(), obj.Bytes()
	if !bytes.Equal(first, content) || &first[0] != &second[0] {
		t.Fatal("Bytes() must return the content itself, not a copy")
	}
}

// TestCharObjectsAreServedUnderTheNameTheIndexGives pins that the reader
// trusts the index: it does not hash what it inflates, so an entry stored
// under another id is returned under that id, and its real id is not found.
// The package comment states it; a refactor that adds a hash check changes
// the cost of every read and what a damaged repository returns.
func TestCharObjectsAreServedUnderTheNameTheIndexGives(t *testing.T) {
	content := []byte("stored under a name that is not its hash\n")
	realID := plumbing.ComputeHash(plumbing.BlobObject, content)
	otherID := plumbing.NewHash("1111111111111111111111111111111111111111")
	var p charPack
	p.add(otherID, charEntryHeader(objBlob, uint64(len(content))), charZlib(content))
	pack := p.pack()
	objectsDir, packDir := charObjectsDir(t)
	charInstall(t, packDir, "one", pack, p.index(pack, charNoLimit))
	r := charReader(t, objectsDir)

	charWantObject(t, r, charObject{id: otherID, typ: plumbing.BlobObject, content: content})
	if _, err := r.Object(realID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Object(real id) error = %v, want ErrNotFound", err)
	}
}

// TestCharHandmadePackEveryTypeAndDeltaKind reads commits, trees, blobs and
// tags, whole and as OFS_DELTA and REF_DELTA entries, from a pack built byte
// by byte: once with 31-bit index offsets and once with every offset but the
// first in the 64-bit table. Where git is installed it must write the same
// index and print the same objects. The headers, the two delta encodings and
// the two offset tables are parsed by hand in pack.go and idx.go: a refactor
// of those loops is checked here against exact bytes.
func TestCharHandmadePackEveryTypeAndDeltaKind(t *testing.T) {
	p, objects := charTypedPack()
	pack := p.pack()
	for _, tc := range []struct {
		name       string
		off32Limit int64
		wantLarge  int
	}{
		{"31-bit offsets", charNoLimit, 0},
		{"64-bit offsets", 12, len(objects) - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idx := p.index(pack, tc.off32Limit)
			minSize := idxNamesStart + len(objects)*idxEntryFixed + idxTrailerLen
			if large := (len(idx) - minSize) / 8; large != tc.wantLarge {
				t.Fatalf("the index has %d 64-bit entries, want %d", large, tc.wantLarge)
			}
			objectsDir, packDir := charObjectsDir(t)
			charInstall(t, packDir, "typed", pack, idx)

			// The fixture is what it claims: the kind of every entry, in
			// the order the pack stores them.
			pi, err := openPackIndex(filepath.Join(packDir, "pack-typed.idx"))
			if err != nil {
				t.Fatal(err)
			}
			pf, err := openPackFile(filepath.Join(packDir, "pack-typed.pack"), pi)
			if err != nil {
				t.Fatal(err)
			}
			var kinds []int
			for _, e := range p.entries {
				h, err := pf.header(e.Offset)
				if err != nil {
					t.Fatal(err)
				}
				kinds = append(kinds, h.typ)
			}
			_ = pf.close()
			_ = pi.close()
			wantKinds := []int{objBlob, objOfsDelta, objOfsDelta, objRefDelta, objTree, objOfsDelta,
				objCommit, objRefDelta, objTag, objOfsDelta}
			if fmt.Sprint(kinds) != fmt.Sprint(wantKinds) {
				t.Fatalf("entry kinds = %v, want %v", kinds, wantKinds)
			}

			r := charReader(t, objectsDir)
			for i := len(objects) - 1; i >= 0; i-- { // deltas before their bases
				charWantObject(t, r, objects[i])
			}
			for _, want := range objects { // and again, with the bases cached
				charWantObject(t, r, want)
			}
			t.Run("git agrees", func(t *testing.T) { charGitAgrees(t, pack, idx, tc.off32Limit) })
		})
	}
}

// TestCharDeltaBaseInAnotherPack pins what a REF_DELTA whose base is not in
// its own pack gives. The base in another pack: the object is resolved (git
// itself refuses such a pack). The base in no pack: ErrUnsupported, so the
// caller reads the object another way. A base that arrives in a pack the
// reader has not listed yet is not looked for: the lookup of the delta is a
// hit, and only a miss or Refresh lists the directory again. The last point
// looks like a gap rather than a decision; it is pinned as it is.
func TestCharDeltaBaseInAnotherPack(t *testing.T) {
	base := []byte("the base lives in one pack\n")
	target := []byte("the base lives in one pack\nand the delta in another\n")
	baseID := plumbing.ComputeHash(plumbing.BlobObject, base)
	targetID := plumbing.ComputeHash(plumbing.BlobObject, target)
	var thin, full charPack
	thin.refDelta(targetID, baseID, charDelta(len(base), len(target),
		charCopy(0, len(base)), charInsert(target[len(base):])))
	full.whole(objBlob, base)
	thinPack, fullPack := thin.pack(), full.pack()
	wantTarget := charObject{id: targetID, typ: plumbing.BlobObject, content: target}

	objectsDir, packDir := charObjectsDir(t)
	thinName := charInstall(t, packDir, "thin", thinPack, thin.index(thinPack, charNoLimit))
	r := charReader(t, objectsDir)
	notPacked := fmt.Sprintf("read %s from %s: packread: unsupported: delta base %s is not packed", targetID, thinName, baseID)
	_, err := r.Object(targetID)
	charWantError(t, "base in no pack", err, notPacked, false, true)
	if ok, err := r.Has(targetID); !ok || err != nil {
		t.Fatalf("Has(delta) = %v, %v; the index lists it", ok, err)
	}

	charInstall(t, packDir, "full", fullPack, full.index(fullPack, charNoLimit))
	_, err = r.Object(targetID)
	charWantError(t, "base in a pack not listed yet", err, notPacked, false, true)
	if ok, err := r.Has(baseID); !ok || err != nil { // a miss in the known packs: lists again
		t.Fatalf("Has(base) = %v, %v", ok, err)
	}
	charWantObject(t, r, wantTarget)

	// A reader that lists both packs from the start resolves it at once.
	charWantObject(t, charReader(t, objectsDir), wantTarget)
}

// charVerifiedEntry is one line of git verify-pack -v.
type charVerifiedEntry struct {
	id    plumbing.Hash
	typ   string
	depth int // 0 for a whole object
}

// charVerifyPack returns what git verify-pack -v says about every entry of
// the pack whose index is at idxPath, skipping git's summary lines. It
// fails the test on a delta line whose depth does not parse.
//
// Time: O(n) | Space: O(n), plus git verify-pack's walk of the pack, where
// n is the number of entries.
func charVerifyPack(t testing.TB, dir, idxPath string) []charVerifiedEntry {
	t.Helper()
	var entries []charVerifiedEntry
	for _, line := range strings.Split(string(runGit(t, dir, nil, "verify-pack", "-v", idxPath)), "\n") {
		fields := strings.Fields(line)
		if (len(fields) != 5 && len(fields) != 7) || len(fields[0]) != 40 {
			continue // the summary lines
		}
		e := charVerifiedEntry{id: plumbing.NewHash(fields[0]), typ: fields[1]}
		if len(fields) == 7 {
			depth, err := strconv.Atoi(fields[5])
			if err != nil {
				t.Fatalf("verify-pack line %q: %v", line, err)
			}
			e.depth = depth
		}
		entries = append(entries, e)
	}
	return entries
}

// charGitShowIndex returns the entries git show-index prints for an index,
// to compare with ReadIndexEntries. Unlike runGitShowIndex, which keeps the
// offsets alone, it parses the whole line and fails the test on one without
// the three fields of a version 2 index (offset, id, CRC-32).
//
// Time: O(n) | Space: O(n), plus git show-index, where n is the number of
// entries.
func charGitShowIndex(t testing.TB, dir string, idx []byte) []IndexEntry {
	t.Helper()
	var entries []IndexEntry
	for _, line := range strings.Split(strings.TrimSpace(string(runGit(t, dir, bytes.NewReader(idx), "show-index"))), "\n") {
		fields := strings.Fields(line) // offset, id, (crc)
		if len(fields) != 3 {
			t.Fatalf("unexpected show-index line %q", line)
		}
		offset, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		crc, err := strconv.ParseUint(strings.Trim(fields[2], "()"), 16, 32)
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, IndexEntry{Hash: plumbing.NewHash(fields[1]), Offset: offset, CRC: uint32(crc)})
	}
	return entries
}

// charGitTypedRepo returns a bare repository whose single pack, written by
// git repack with the given configuration, holds commits, trees, blobs and
// annotated tags, most of them as deltas. config goes before the repack
// command (for example "-c", "repack.useDeltaBaseOffset=false"); packBase
// is the pack's path without extension. It skips the test without git and
// fails it unless git wrote exactly one pack.
//
// Time: O(1) | Space: O(1), plus the git commands, which import and repack
// a fixed history: 40 commits of 9 documents and three tags.
func charGitTypedRepo(t *testing.T, config ...string) (dir, packBase string) {
	t.Helper()
	dir = newRepo(t)
	fastImportHistory(t, dir, 40, 9, "")
	head := strings.TrimSpace(string(runGit(t, dir, nil, "rev-parse", "refs/heads/main")))
	var tags bytes.Buffer
	for i := 1; i <= 3; i++ {
		msg := fmt.Sprintf("release %d of the same history, with a message long enough to be worth a delta\n", i)
		fmt.Fprintf(&tags, "tag v%d\nfrom %s\ntagger t <t@example.com> %d +0000\ndata %d\n%s\n", i, head, 1700001000+i, len(msg), msg)
	}
	runGit(t, dir, &tags, "fast-import", "--quiet")
	runGit(t, dir, nil, append(config, "repack", "-adf", "--quiet", "--depth=50", "--window=10")...)
	idxs, err := filepath.Glob(filepath.Join(dir, "objects", "pack", "pack-*.idx"))
	if err != nil || len(idxs) != 1 {
		t.Fatalf("want one pack, have %v (%v)", idxs, err)
	}
	return dir, strings.TrimSuffix(idxs[0], ".idx")
}

// TestCharGitPacksEveryTypeAndDeltaKind reads packs written by git: one of
// OFS_DELTA entries, one of REF_DELTA entries, and one whose index git was
// told to write with 64-bit offsets. Each holds the four object types and
// delta chains, and every object must equal what git cat-file prints. It
// also compares ReadIndexEntries with git show-index. This is the format
// the database is stored in: the reader must keep reading what git writes,
// whatever the refactor does to its parsing code.
func TestCharGitPacksEveryTypeAndDeltaKind(t *testing.T) {
	for _, tc := range []struct {
		name       string
		config     []string
		off32Limit int64 // 0 keeps the index git repack wrote
		ofs, ref   bool
	}{
		{name: "offset deltas", ofs: true},
		{name: "ref deltas", config: []string{"-c", "repack.useDeltaBaseOffset=false"}, ref: true},
		{name: "64-bit index entries", off32Limit: 64, ofs: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, packBase := charGitTypedRepo(t, tc.config...)
			want := allObjects(t, dir)

			// The fixture holds what the test is about.
			types := map[plumbing.ObjectType]int{}
			for _, obj := range want {
				types[obj.typ]++
			}
			for _, typ := range []plumbing.ObjectType{plumbing.CommitObject, plumbing.TreeObject, plumbing.BlobObject, plumbing.TagObject} {
				if types[typ] == 0 {
					t.Fatalf("the fixture has no %s", typ)
				}
			}
			if types[plumbing.TagObject] != 3 {
				t.Fatalf("the fixture has %d tags, want 3", types[plumbing.TagObject])
			}
			ofs, ref := countDeltas(t, dir)
			if (ofs > 0) != tc.ofs || (ref > 0) != tc.ref {
				t.Fatalf("the fixture has %d OFS_DELTA and %d REF_DELTA entries", ofs, ref)
			}
			deltaTypes := map[string]bool{}
			var deepest charVerifiedEntry
			for _, e := range charVerifyPack(t, dir, packBase+".idx") {
				if e.depth > 0 {
					deltaTypes[e.typ] = true
				}
				if e.depth > deepest.depth {
					deepest = e
				}
			}
			if !deltaTypes["blob"] || !deltaTypes["tree"] || deepest.depth < 2 {
				t.Fatalf("the fixture has deltas of %v and chains %d deep; want blob and tree deltas and a chain", deltaTypes, deepest.depth)
			}

			// The reader works on a copy of the pack, with the index under
			// test: git's own files stay as git wrote them.
			objectsDir, packDir := charObjectsDir(t)
			pack, err := os.ReadFile(packBase + ".pack")
			if err != nil {
				t.Fatal(err)
			}
			charWriteFile(t, filepath.Join(packDir, "pack-copy.pack"), pack)
			idxPath := filepath.Join(packDir, "pack-copy.idx")
			if tc.off32Limit == 0 {
				idx, err := os.ReadFile(packBase + ".idx")
				if err != nil {
					t.Fatal(err)
				}
				charWriteFile(t, idxPath, idx)
			} else {
				runGit(t, dir, nil, "index-pack", fmt.Sprintf("--index-version=2,%d", tc.off32Limit), "-o", idxPath, filepath.Join(packDir, "pack-copy.pack"))
			}
			idx, err := os.ReadFile(idxPath)
			if err != nil {
				t.Fatal(err)
			}
			large := (len(idx) - (idxNamesStart + len(want)*idxEntryFixed + idxTrailerLen)) / 8
			if tc.off32Limit == 0 && large != 0 || tc.off32Limit != 0 && large < len(want)-2 {
				t.Fatalf("the index has %d 64-bit entries for %d objects", large, len(want))
			}

			r := charReader(t, objectsDir)
			charWantObject(t, r, charObject{id: deepest.id, typ: want[deepest.id].typ, content: want[deepest.id].data})
			checkAllObjects(t, r, want)

			entries, checksum, err := ReadIndexEntries(idxPath)
			if err != nil {
				t.Fatal(err)
			}
			if gitEntries := charGitShowIndex(t, dir, idx); fmt.Sprint(entries) != fmt.Sprint(gitEntries) {
				t.Fatalf("ReadIndexEntries differs from git show-index:\n got %v\nwant %v", entries, gitEntries)
			}
			if !bytes.Equal(checksum[:], pack[len(pack)-packTrailerLen:]) {
				t.Fatalf("ReadIndexEntries checksum = %s, the pack ends with %x", checksum, pack[len(pack)-packTrailerLen:])
			}
		})
	}
}

// TestCharGitIndexVersion1IsUnsupported pins what a version 1 index, as git
// index-pack --index-version=1 writes it, gives: ErrUnsupported itself, with
// no pack name around it, from Object, Has and ReadIndexEntries. The git
// adapter then lets go-git read the object, as it does for any error but
// ErrNotFound; taken for ErrNotFound, every object of the pack would read
// as missing.
func TestCharGitIndexVersion1IsUnsupported(t *testing.T) {
	dir, packBase := charGitTypedRepo(t)
	objectsDir, packDir := charObjectsDir(t)
	pack, err := os.ReadFile(packBase + ".pack")
	if err != nil {
		t.Fatal(err)
	}
	packPath := filepath.Join(packDir, "pack-copy.pack")
	idxPath := filepath.Join(packDir, "pack-copy.idx")
	charWriteFile(t, packPath, pack)
	runGit(t, dir, nil, "index-pack", "--index-version=1", "-o", idxPath, packPath)
	if idx, err := os.ReadFile(idxPath); err != nil || bytes.HasPrefix(idx, []byte(idxMagic)) {
		t.Fatalf("git did not write a version 1 index (%v)", err)
	}

	r := charReader(t, objectsDir)
	for h := range allObjects(t, dir) {
		_, err := r.Object(h)
		charWantError(t, "Object", err, "packread: unsupported", false, true)
		ok, err := r.Has(h)
		if ok {
			t.Fatalf("Has(%s) = true with an index the reader cannot read", h)
		}
		charWantError(t, "Has", err, "packread: unsupported", false, true)
		break
	}
	entries, checksum, err := ReadIndexEntries(idxPath)
	if entries != nil || checksum != plumbing.ZeroHash {
		t.Fatalf("ReadIndexEntries = %d entries, %s; want none", len(entries), checksum)
	}
	charWantError(t, "ReadIndexEntries", err, "packread: unsupported", false, true)
}

// TestCharObjectsAboveTheExactAllocationLimit reads a blob one byte larger
// than the largest object inflated into a buffer of its declared size (4
// MiB), whole and as the base of a delta. Larger objects take another path
// in inflate, which grows its buffer with the data: a refactor that merges
// the two paths, or gets the boundary wrong, shows here.
func TestCharObjectsAboveTheExactAllocationLimit(t *testing.T) {
	line := []byte("a line of a large object\n")
	content := bytes.Repeat(line, exactAllocLimit/len(line)+1)
	content = content[:exactAllocLimit+1]
	tail := content[len(content)-100:]
	var p charPack
	id, at := p.whole(objBlob, content)
	tailID := plumbing.ComputeHash(plumbing.BlobObject, tail)
	p.ofsDelta(tailID, at, charDelta(len(content), len(tail), charCopy(len(content)-len(tail), len(tail))))
	pack := p.pack()
	objectsDir, packDir := charObjectsDir(t)
	charInstall(t, packDir, "large", pack, p.index(pack, charNoLimit))
	r := charReader(t, objectsDir)

	charWantObject(t, r, charObject{id: id, typ: plumbing.BlobObject, content: content})
	charWantObject(t, r, charObject{id: tailID, typ: plumbing.BlobObject, content: tail})
}

// TestCharDeltaChainDepthLimit pins the bound on delta chains: an object
// 10000 deltas above its base is read, one 10001 deltas above it is refused
// as corrupt. The bound counts the links the reader walks before it meets a
// cached base, so the same object is read once a neighbour put the lower
// part of the chain in the cache. A refactor of the loop in resolve can move
// the bound by one or count cached links.
func TestCharDeltaChainDepthLimit(t *testing.T) {
	const deltas = 10001
	content := func(i int) []byte { return []byte(fmt.Sprintf("version %05d\n", i)) }
	var p charPack
	ids := make([]plumbing.Hash, deltas+1)
	var at int64
	ids[0], at = p.whole(objBlob, content(0))
	for i := 1; i <= deltas; i++ {
		ids[i] = plumbing.ComputeHash(plumbing.BlobObject, content(i))
		delta := charDelta(len(content(i-1)), len(content(i)), charCopy(0, len("version ")), charInsert(content(i)[len("version "):]))
		// Stored blocks: ten thousand compressors would dominate the test.
		at = p.add(ids[i], charEntryHeader(objOfsDelta, uint64(len(delta))), charOfsBase(uint64(p.next()-at)), charStored(delta))
	}
	pack := p.pack()
	objectsDir, packDir := charObjectsDir(t)
	name := charInstall(t, packDir, "deep", pack, p.index(pack, charNoLimit))
	tooDeep := fmt.Sprintf("read %s from %s: packread: corrupt pack data: delta chain deeper than 10000", ids[deltas], name)

	cold := charReader(t, objectsDir)
	_, err := cold.Object(ids[deltas])
	charWantError(t, "10001 deltas", err, tooDeep, true, false)
	_, err = cold.Object(ids[deltas]) // a failed walk caches nothing
	charWantError(t, "10001 deltas, again", err, tooDeep, true, false)

	warm := charReader(t, objectsDir)
	charWantObject(t, warm, charObject{id: ids[deltas-1], typ: plumbing.BlobObject, content: content(deltas - 1)})
	charWantObject(t, warm, charObject{id: ids[deltas], typ: plumbing.BlobObject, content: content(deltas)})
}

// TestCharSelfReferencingDeltaIsCorrupt pins that a REF_DELTA entry whose
// base is itself ends with the chain depth error instead of looping for
// ever: the depth bound is the only thing that stops the walk.
func TestCharSelfReferencingDeltaIsCorrupt(t *testing.T) {
	id := plumbing.NewHash("5e1f5e1f5e1f5e1f5e1f5e1f5e1f5e1f5e1f5e1f")
	var p charPack
	p.refDelta(id, id, charDelta(4, 4, charCopy(0, 4)))
	pack := p.pack()
	objectsDir, packDir := charObjectsDir(t)
	name := charInstall(t, packDir, "loop", pack, p.index(pack, charNoLimit))
	_, err := charReader(t, objectsDir).Object(id)
	charWantError(t, "self reference", err,
		fmt.Sprintf("read %s from %s: packread: corrupt pack data: delta chain deeper than 10000", id, name), true, false)
}

// TestCharObjectTypeMapping pins how pack entry types map to go-git object
// types. The numbers are the pack format's; anything else is invalid.
func TestCharObjectTypeMapping(t *testing.T) {
	want := map[int]plumbing.ObjectType{
		0: plumbing.InvalidObject,
		1: plumbing.CommitObject,
		2: plumbing.TreeObject,
		3: plumbing.BlobObject,
		4: plumbing.TagObject,
		5: plumbing.InvalidObject,
		6: plumbing.InvalidObject, // a delta has the type of its base, never its own
		7: plumbing.InvalidObject,
	}
	for typ, wantType := range want {
		if got := objectType(typ); got != wantType {
			t.Errorf("objectType(%d) = %s, want %s", typ, got, wantType)
		}
	}
	if objCommit != 1 || objTree != 2 || objBlob != 3 || objTag != 4 || objOfsDelta != 6 || objRefDelta != 7 {
		t.Fatal("the pack entry type numbers changed")
	}
}

// TestCharApplyDeltaInstructions pins how delta instructions are decoded:
// every combination of offset and size bytes of a copy, the copy size 0 that
// means 0x10000, inserts of 1 to 127 bytes, and an empty target. git writes
// only the shortest encodings; the others are legal and other writers use
// them. The decoder is a hand written bit loop that a refactor into tables
// can easily get wrong for one combination.
func TestCharApplyDeltaInstructions(t *testing.T) {
	base := make([]byte, 1<<24+0x30000)
	for i := range base {
		base[i] = byte(i ^ i>>8 ^ i>>16 ^ i>>24)
	}
	type piece struct {
		off, size int    // copied from the base
		insert    string // or inserted
	}
	for _, tc := range []struct {
		name string
		ops  []byte
		want []piece
	}{
		{"no operation, empty target", nil, nil},
		{"copy without offset bytes", []byte{0x90, 5}, []piece{{off: 0, size: 5}}},
		{"copy with offset byte 0", []byte{0x91, 7, 5}, []piece{{off: 7, size: 5}}},
		{"copy with offset byte 1", []byte{0x92, 2, 5}, []piece{{off: 0x200, size: 5}}},
		{"copy with offset byte 2", []byte{0x94, 3, 5}, []piece{{off: 0x30000, size: 5}}},
		{"copy with offset byte 3", []byte{0x98, 1, 5}, []piece{{off: 0x1000000, size: 5}}},
		{"copy with every offset byte", []byte{0x9f, 4, 3, 2, 1, 5}, []piece{{off: 0x1020304, size: 5}}},
		{"copy with size byte 1", []byte{0xa1, 9, 2}, []piece{{off: 9, size: 0x200}}},
		{"copy with size byte 2", []byte{0xc1, 9, 2}, []piece{{off: 9, size: 0x20000}}},
		{"copy with every size byte", []byte{0xf1, 9, 3, 2, 1}, []piece{{off: 9, size: 0x10203}}},
		{"copy without size bytes is 0x10000 bytes", []byte{0x81, 9}, []piece{{off: 9, size: 0x10000}}},
		{"copy with size bytes that are zero is 0x10000 bytes", []byte{0xf1, 9, 0, 0, 0}, []piece{{off: 9, size: 0x10000}}},
		{"copy to the last byte of the base", []byte{0x9f, 0xfb, 0xff, 0x02, 0x01, 5}, []piece{{off: len(base) - 5, size: 5}}},
		{"insert one byte", []byte{1, 'x'}, []piece{{insert: "x"}}},
		{"insert 127 bytes", append([]byte{127}, strings.Repeat("y", 127)...), []piece{{insert: strings.Repeat("y", 127)}}},
		{"copy, insert, copy", []byte{0x91, 1, 2, 3, 'a', 'b', 'c', 0x91, 0, 1},
			[]piece{{off: 1, size: 2}, {insert: "abc"}, {off: 0, size: 1}}},
	} {
		var want []byte
		for _, pc := range tc.want {
			want = append(want, base[pc.off:pc.off+pc.size]...)
			want = append(want, pc.insert...)
		}
		got, err := applyDelta(base, append(charDelta(len(base), len(want)), tc.ops...))
		if err != nil || got == nil || !bytes.Equal(got, want) {
			t.Errorf("%s: %d bytes, %v; want %d bytes", tc.name, len(got), err, len(want))
		}
	}
}

// TestCharApplyDeltaErrors pins the exact error of every way a delta can be
// wrong. All are corruption, but a target above the size limit, which is
// ErrUnsupported. Two inputs that should be refused are accepted today and
// are pinned as they are: a size field of ten bytes loses the bits above 64
// (pack.go, the varint of applyDelta), so a base size of 2^64 and more
// passes for its low bits.
func TestCharApplyDeltaErrors(t *testing.T) {
	base := []byte("0123456789")
	tooLarge := append([]byte{10}, charDeltaSize(maxObjectSize+1)...)
	for _, tc := range []struct {
		name  string
		delta []byte
		want  string
	}{
		{"no delta", nil, "packread: corrupt pack data: truncated delta header"},
		{"base size cut", []byte{0x8a}, "packread: corrupt pack data: truncated delta header"},
		{"no target size", []byte{10}, "packread: corrupt pack data: truncated delta header"},
		{"size of eleven bytes", append(bytes.Repeat([]byte{0x80}, 10), 0), "packread: corrupt pack data: delta size overflows"},
		{"another base size", []byte{9, 1, 1, 'x'}, "packread: corrupt pack data: delta base size 9, have 10"},
		{"target above the limit", tooLarge, "packread: unsupported: delta target of 536870913 bytes"},
		{"copy offset cut", []byte{10, 4, 0x91}, "packread: corrupt pack data: truncated copy offset"},
		{"copy size cut", []byte{10, 4, 0x91, 8}, "packread: corrupt pack data: truncated copy size"},
		{"copy past the base", []byte{10, 4, 0x91, 8, 4}, "packread: corrupt pack data: delta copy out of range"},
		{"copy past the target", []byte{10, 2, 0x90, 4}, "packread: corrupt pack data: delta copy out of range"},
		{"insert cut", []byte{10, 4, 3, 'a'}, "packread: corrupt pack data: delta insert out of range"},
		{"insert past the target", []byte{10, 1, 2, 'x', 'y'}, "packread: corrupt pack data: delta insert out of range"},
		{"reserved operation", []byte{10, 1, 0}, "packread: corrupt pack data: reserved delta opcode"},
		{"target too short", []byte{10, 3, 1, 'x'}, "packread: corrupt pack data: delta produced 1 bytes, want 3"},
		{"no operation", []byte{10, 3}, "packread: corrupt pack data: delta produced 0 bytes, want 3"},
	} {
		got, err := applyDelta(base, tc.delta)
		if got != nil {
			t.Errorf("%s: applyDelta returned %q with an error", tc.name, got)
		}
		unsupported := strings.HasPrefix(tc.want, "packread: unsupported")
		charWantError(t, tc.name, err, tc.want, !unsupported, unsupported)
	}

	// Ten size bytes: the tenth holds bit 63 and six bits that are dropped.
	// 0x7e there is 126 * 2^63, read as 0, which is the size of the base.
	overflow := append(bytes.Repeat([]byte{0x80}, 9), 0x7e, 0)
	if got, err := applyDelta(nil, overflow); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("applyDelta with a base size of 126*2^63 = %q, %v; today it is read as 0", got, err)
	}
}
