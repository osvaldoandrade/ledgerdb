package gitrepo

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestPackStampTellsAChangedPackSetWithoutListingAQuietOne pins the digest a
// handle keeps of its pack files and the check that spares the listing.
//
// The digest changes when a pack or an index is added, removed, resized or
// rewritten (another time), and only then; a file that is neither does not
// count. A directory proves that nothing was added or removed, without
// being listed, only when it was listed more than packDirSettle after its
// last change and its time has not moved since; it is not even asked while
// a file of it is younger than that, so that a burst of writes pays no stat
// for the question. A file rewritten in place does not move the time of the
// directory: that is what the listing after a lookup that missed is for.
func TestPackStampTellsAChangedPackSetWithoutListingAQuietOne(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// Whole seconds, which every file system keeps as they are.
	now := time.Now().Truncate(time.Second)
	old := now.Add(-time.Hour)
	write := func(name, content string, mtime time.Time) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	settle := func() {
		t.Helper()
		if err := os.Chtimes(dir, old, old); err != nil {
			t.Fatal(err)
		}
	}
	pack := "pack-" + strings.Repeat("a", 40)
	write(pack+".pack", "pack", old)
	write(pack+".idx", "index", old)
	settle()

	// The first stamp of a handle does not ask the directory: nothing says
	// yet that it is worth asking.
	first := stampPacks(dir, packStamp{}, now)
	if !first.dirTime.IsZero() || first.quiet(dir) {
		t.Fatalf("the first stamp read the time of the directory: %+v", first)
	}
	// Every file of it is old, so the next one does, and from then on the
	// directory answers for itself.
	second := stampPacks(dir, first, now)
	if second.digest != first.digest || !second.dirTime.Equal(old) || !second.quiet(dir) {
		t.Fatalf("the stamp of an unchanged, old directory: %+v after %+v; quiet: %v", second, first, second.quiet(dir))
	}

	// A file that is no pack file does not count, but it moves the time of
	// the directory, which is then listed again.
	write("tmp_pack_123", "x", old)
	if second.quiet(dir) {
		t.Fatal("a directory with a new entry still passes for unchanged")
	}
	settle()
	if third := stampPacks(dir, second, now); third.digest != second.digest {
		t.Fatal("a file that is neither a pack nor an index changed the digest")
	}

	// Each change of a pack file changes the digest.
	digest := second.digest
	other := "pack-" + strings.Repeat("b", 40)
	for _, step := range []struct {
		name   string
		change func()
	}{
		{"a new index", func() { write(other+".idx", "index", old) }},
		{"its pack", func() { write(other+".pack", "pack", old) }},
		{"an index that grew", func() { write(pack+".idx", "longer index", old) }},
		{"an index rewritten", func() { write(pack+".idx", "LONGER INDEX", old.Add(time.Second)) }},
		{"a pack that is gone", func() { _ = os.Remove(filepath.Join(dir, other+".pack")) }},
		{"an index that is too", func() { _ = os.Remove(filepath.Join(dir, other+".idx")) }},
	} {
		step.change()
		settle()
		next := stampPacks(dir, second, now)
		if next.digest == digest {
			t.Fatalf("%s did not change the digest", step.name)
		}
		digest = next.digest
	}

	// A rewrite in place leaves the time of the directory alone: the quiet
	// check does not see it, the listing does.
	settle()
	before := stampPacks(dir, second, now)
	write(pack+".idx", "rewritten in place", old.Add(2*time.Second))
	settle()
	if !before.quiet(dir) || stampPacks(dir, before, now).digest == before.digest {
		t.Fatal("a rewrite in place: the directory must look unchanged and the listing must not")
	}

	// A young file: the directory is not asked, by this stamp or the next.
	write(pack+".idx", "written just now", now)
	settle()
	young := stampPacks(dir, before, now)
	if next := stampPacks(dir, young, now); !next.dirTime.IsZero() || next.quiet(dir) {
		t.Fatalf("a directory with a file written just now was asked for its time: %+v", next)
	}
	// A directory listed too soon after its own change proves nothing.
	if err := os.Chtimes(dir, now, now); err != nil {
		t.Fatal(err)
	}
	write(pack+".idx", "old again", old)
	if err := os.Chtimes(dir, now, now); err != nil {
		t.Fatal(err)
	}
	unsettled := stampPacks(dir, second, now.Add(time.Second))
	if unsettled.dirTime.IsZero() || unsettled.quiet(dir) {
		t.Fatalf("a directory listed %v after it changed passes for settled: %+v", time.Second, unsettled)
	}

	// A directory that cannot be read has the digest of an empty one.
	empty := stampPacks(t.TempDir(), packStamp{}, now)
	if missing := stampPacks(filepath.Join(dir, "missing"), packStamp{}, now); missing.digest != empty.digest {
		t.Fatal("a missing directory and an empty one have different digests")
	}
}

// TestHandleSeesPacksOfAnotherRuntimeThroughAQuietDirectory checks the check
// on a real repository, across two runtimes, which stand for two processes:
// a handle that read the repository goes on seeing what the other writes,
// right away and after the directory has been quiet for longer than
// packDirSettle, here by moving the times of its files and of the
// directory back.
func TestHandleSeesPacksOfAnotherRuntimeThroughAQuietDirectory(t *testing.T) {
	t.Parallel()
	reader, writer := newTestRuntime(t), newTestRuntime(t)
	written, repo := charRepoWithDocs(t, writer, "a", "b")
	read := reader.NewStore(repo, StoreOptions{})
	if got := charHead(t, read, "a"); got == "" {
		t.Fatal("the reader does not see the first writes")
	}
	age := func() {
		t.Helper()
		packDir := filepath.Join(repo, "objects", "pack")
		past := time.Now().Add(-time.Hour)
		entries, err := os.ReadDir(packDir)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range append(entries, nil) {
			path := packDir
			if entry != nil {
				path = filepath.Join(packDir, entry.Name())
			}
			if err := os.Chtimes(path, past, past); err != nil {
				t.Fatal(err)
			}
		}
	}
	for round := int64(0); round < 3; round++ {
		// Two reads of a quiet directory: the second one costs a stat.
		age()
		for i := 0; i < 2; i++ {
			if got, want := charHead(t, read, "a"), charHead(t, written, "a"); got != want {
				t.Fatalf("round %d: the reader sees head %q of a quiet repository, the writer %q", round, got, want)
			}
		}
		handle := reader.handles.byPath[repo]
		if handle == nil || handle.storage == nil || !handle.storage.stamp.quiet(handle.storage.packDir) {
			t.Fatalf("round %d: the handle does not take its quiet pack directory for unchanged", round)
		}
		// The other runtime writes: the reader sees it at once.
		want := charPut(t, written, "a", 10+round)
		if got := charHead(t, read, "a"); got != want {
			t.Fatalf("round %d: after a write of the other runtime the reader sees head %q, want %q", round, got, want)
		}
	}
}

// lyingObject is an object that answers another id than its content has.
type lyingObject struct {
	plumbing.MemoryObject
	claims plumbing.Hash
}

// Hash returns the id the object claims.
func (o *lyingObject) Hash() plumbing.Hash { return o.claims }

// TestBatchNamesItsObjectsItself checks how a batch names what it stages.
// An object the batch made (NewEncodedObject) is named by the batch, once,
// from the buffer it keeps: the id is git's, the bytes go to the pack
// without a copy, and writing more into the object afterwards cannot reach
// them. An object from elsewhere is still copied and checked: one that
// claims an id its content does not have is refused.
func TestBatchNamesItsObjectsItself(t *testing.T) {
	t.Parallel()
	batch, _, _ := newTestBatch(t, domain.DurabilityRelaxed)

	content := []byte(strings.Repeat("ledger ", 300))
	blobHash, err := writeBlob(batch, content)
	if err != nil || blobHash != plumbing.ComputeHash(plumbing.BlobObject, content) {
		t.Fatalf("writeBlob = %s, %v; want git's id %s", blobHash, err, plumbing.ComputeHash(plumbing.BlobObject, content))
	}
	tree := &object.Tree{Entries: []object.TreeEntry{{Name: "f", Mode: 0o100644, Hash: blobHash}}}
	treeHash, err := writeTree(batch, tree)
	if err != nil {
		t.Fatal(err)
	}
	reference := &plumbing.MemoryObject{}
	if err := tree.Encode(reference); err != nil {
		t.Fatal(err)
	}
	if treeHash != reference.Hash() {
		t.Fatalf("writeTree = %s, want git's id %s", treeHash, reference.Hash())
	}
	if len(batch.pending) != 2 || batch.pending[0].hash != blobHash || !bytes.Equal(batch.pending[0].data, content) {
		t.Fatalf("staged %d objects; the first is %s", len(batch.pending), batch.pending[0].hash)
	}

	// The batch owns the buffer of an object it staged.
	own := batch.NewEncodedObject()
	own.SetType(plumbing.BlobObject)
	w, err := own.Writer()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("first")); err != nil {
		t.Fatal(err)
	}
	ownHash, err := batch.SetEncodedObject(own)
	if err != nil || ownHash != plumbing.ComputeHash(plumbing.BlobObject, []byte("first")) || own.Hash() != ownHash {
		t.Fatalf("SetEncodedObject = %s, %v; the object answers %s", ownHash, err, own.Hash())
	}
	if _, err := w.Write([]byte(" and more")); err != nil {
		t.Fatal(err)
	}
	if staged := batch.pending[len(batch.pending)-1]; string(staged.data) != "first" {
		t.Fatalf("a write after staging reached the staged bytes: %q", staged.data)
	}

	// An object from elsewhere is checked.
	honest := &plumbing.MemoryObject{}
	honest.SetType(plumbing.BlobObject)
	_, _ = honest.Write([]byte("from elsewhere"))
	if got, err := batch.SetEncodedObject(honest); err != nil || got != plumbing.ComputeHash(plumbing.BlobObject, []byte("from elsewhere")) {
		t.Fatalf("an object of go-git's own: %s, %v", got, err)
	}
	lying := &lyingObject{claims: hashOf(9)}
	lying.SetType(plumbing.BlobObject)
	_, _ = lying.Write([]byte("something else"))
	staged := len(batch.pending)
	if _, err := batch.SetEncodedObject(lying); err == nil || err.Error() != "stage object "+hashOf(9).String()+": content does not match its hash" {
		t.Fatalf("an object that claims another id: %v", err)
	}
	if len(batch.pending) != staged {
		t.Fatal("the object that was refused was staged")
	}
	delta := batch.NewEncodedObject()
	delta.SetType(plumbing.REFDeltaObject)
	if _, err := batch.SetEncodedObject(delta); err != plumbing.ErrInvalidType {
		t.Fatalf("a delta object: %v, want plumbing.ErrInvalidType", err)
	}
}

// TestStoreReadsItsDurabilityOnce checks the durability of a store, read
// when the store is made: the level a root spells in another case, or
// leaves empty, is the level every write uses, and one that does not exist
// is the error of every write, the parser's, each time.
func TestStoreReadsItsDurabilityOnce(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	for given, want := range map[domain.Durability]domain.Durability{
		"": domain.DurabilityFull, " Full ": domain.DurabilityFull, "ORDERED": domain.DurabilityOrdered, "relaxed": domain.DurabilityRelaxed,
	} {
		if store := rt.NewStore(t.TempDir(), StoreOptions{Durability: given}); store.durabilityErr != nil || store.options.Durability != want {
			t.Fatalf("a store with durability %q keeps %q, %v; want %q", given, store.options.Durability, store.durabilityErr, want)
		}
	}
	bad := rt.NewStore(t.TempDir(), StoreOptions{Durability: "fsync-always"})
	_, parsed := domain.ParseDurability("fsync-always")
	if bad.durabilityErr == nil || bad.durabilityErr.Error() != parsed.Error() || bad.options.Durability != "fsync-always" {
		t.Fatalf("a store with a durability that does not exist keeps %q, %v", bad.options.Durability, bad.durabilityErr)
	}
}
