package gitrepo

// Characterization tests (files characterization_*_test.go) pin what this
// package writes to disk and returns today, exactly, so that a refactor (such
// as the one that moved its process-wide state into Runtime) or a rewrite of
// its structure and comments cannot change either without a test failing.
// Where the behaviour they pin looks like a bug, the test says so: it is
// pinned because callers and data on disk already depend on it, not because
// it is right.
//
// What is on disk is read with a go-git handle opened for the occasion
// (git.PlainOpen) or with plain file reads, not through the cached handle of
// the store under test: "on disk" means what any other reader finds. What the
// store itself returns is checked next to it.
//
// The helpers below are shared by those files, and charHead, charPut and
// charRepoWithDocs by other tests of the package too; their names start with
// char. They fail the test with t.Fatal, so they run on the test's goroutine
// only.

import (
	"context"
	"crypto/sha1" //nolint:gosec // git names a pack after the SHA-1 of its content
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// charClock is a clock that shows the time it was set to, however often it
// is read. Not safe for concurrent use: charWriter.at sets it between writes.
type charClock struct{ now time.Time }

// Now returns the time the test set last.
func (c *charClock) Now() time.Time { return c.now }

// charIDs is a transaction id generator that returns the id it was set to.
// Not safe for concurrent use, like charClock.
type charIDs struct{ next string }

// NewID returns the id the test set last, and never an error.
func (g *charIDs) NewID() (string, error) { return g.next, nil }

// charTxNanos is the timestamp of the n-th transaction of a charWriter:
// 2023-11-14T22:13:20Z plus n microseconds.
func charTxNanos(n int) int64 {
	return 1_700_000_000_000_000_000 + int64(n)*1000
}

// charTxID is the id of the n-th transaction of a charWriter.
func charTxID(n int) string {
	return fmt.Sprintf("01CHARTX%018d", n)
}

// charTickingClock advances by step every time it is read, starting one step
// after 2023-11-14T22:13:20Z; calls counts the readings, so a test can bound
// a time the service derived from them. Not safe for concurrent use: the
// maintenance run reads its clock from one goroutine.
type charTickingClock struct {
	step  time.Duration
	calls int
}

// Now counts one more reading and returns the time it stands for, in UTC.
func (c *charTickingClock) Now() time.Time {
	c.calls++
	return time.Unix(1_700_000_000, 0).Add(time.Duration(c.calls) * c.step).UTC()
}

// charWriter writes one repository through the real use cases (put, patch,
// delete, snapshot) with a clock and an id generator the test sets before
// each write (at), so every byte the store receives is the same on every run,
// however often a use case reads the clock. One goroutine at a time: at and
// the write after it share the clock and the ids.
type charWriter struct {
	ctx      context.Context
	store    *Store
	repo     string
	clock    *charClock
	ids      *charIDs
	put      *doc.PutService
	patch    *doc.PatchService
	delete   *doc.DeleteService
	snapshot *maintenanceapp.SnapshotService
}

// newCharWriter creates a repository in a temporary directory of t, with a
// store of rt bound to it, and a writer for it, whose use cases are bound to
// it too and write in mode, the history mode each of their writes carries to
// the store; it fails the test when Init fails. An empty durability is the
// default one; tests that only need a repository to work on pass
// domain.DurabilityRelaxed, which writes the same bytes without waiting for
// the disk.
//
// Time: O(1) | Space: O(1): Init writes a fixed set of files.
func newCharWriter(t *testing.T, rt *Runtime, layout domain.StreamLayout, mode domain.HistoryMode, durability domain.Durability) *charWriter {
	t.Helper()
	ctx := context.Background()
	repo := t.TempDir()
	store := rt.NewStore(repo, StoreOptions{Durability: durability})
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	clock, ids := &charClock{}, &charIDs{}
	codecs := chain.Codecs{
		Canonicalizer: canonicaljson.Canonicalizer{}, Encoder: txv3.Encoder{}, Decoder: txv3.Decoder{},
		Patcher: jsonpatch.Patcher{}, Hasher: hash.SHA256{}, Clock: clock, IDs: ids,
	}
	ports := doc.Ports{Read: store, Write: store}
	return &charWriter{
		ctx:      ctx,
		store:    store,
		repo:     repo,
		clock:    clock,
		ids:      ids,
		put:      doc.NewPutService(repo, ports, codecs, layout, mode, doc.Options{}),
		patch:    doc.NewPatchService(repo, ports, codecs, layout, mode, doc.Options{}),
		delete:   doc.NewDeleteService(repo, ports, codecs, layout, mode),
		snapshot: maintenanceapp.NewSnapshotService(repo, maintenanceapp.SnapshotPorts{Streams: store, Read: store, Write: store}, codecs, mode),
	}
}

// at makes the next use case write the n-th transaction of the repository:
// timestamp charTxNanos(n), id charTxID(n).
func (w *charWriter) at(n int) {
	w.clock.now = time.Unix(0, charTxNanos(n)).UTC()
	w.ids.next = charTxID(n)
}

// charEqualStrings fails the test when got and want differ, showing both one
// item per line under what. A nil list equals an empty one.
//
// Time: O(n) | Space: O(1) when they match, where n is len(want).
func charEqualStrings(t *testing.T, what string, got, want []string) {
	t.Helper()
	if len(got) == len(want) {
		same := true
		for i := range got {
			if got[i] != want[i] {
				same = false
				break
			}
		}
		if same {
			return
		}
	}
	t.Fatalf("%s:\n got:\n  %s\nwant:\n  %s", what, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
}

// charListing returns every directory and file below root, slash separated
// and sorted; directories end with "/". The files of objects/pack are left
// out: their names carry a checksum, and charPacks checks them. A directory
// that cannot be walked fails the test.
//
// Time: O(e·log e) | Space: O(e), where e is the number of entries below
// root.
func charListing(t *testing.T, root string) []string {
	t.Helper()
	var names []string
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		name := filepath.ToSlash(rel)
		switch {
		case name == ".":
		case entry.IsDir():
			names = append(names, name+"/")
		case !strings.HasPrefix(name, "objects/pack/"):
			names = append(names, name)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("list %s: %v", root, err)
	}
	sort.Strings(names)
	return names
}

// charReadFile returns the content of the file at the slash separated path
// rel below root, and fails the test when it cannot be read.
//
// Time: O(s) | Space: O(s), where s is the size of the file.
func charReadFile(t *testing.T, root, rel string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	return string(data)
}

// charPackFileName matches the two names a pack may have in objects/pack:
// pack-<sha1>.pack and its index pack-<sha1>.idx. It is compiled once and
// only read (a Regexp is safe for concurrent use).
var charPackFileName = regexp.MustCompile(`^pack-[0-9a-f]{40}\.(pack|idx)$`)

// charPacks checks objects/pack of gitDir and returns the number of objects
// of each pack, by pack name (pack-<sha1>, without extension).
//
// Every file there must be a pack-<sha1>.pack or its pack-<sha1>.idx: no
// temporary file, no pack without index, no index without pack. <sha1> must
// be the SHA-1 of the pack content, which is also the trailer of the pack
// file and the pack checksum its index records. Both files must be version 2,
// agree on the number of objects and, where the file system has permission
// bits, be read only. Any other finding fails the test.
//
// Time: O(B + f) | Space: O(b + f), where f is the number of files in
// objects/pack, B their total size and b the size of the largest pack with
// its index: each pack is read whole to hash it.
func charPacks(t *testing.T, gitDir string) map[string]int {
	t.Helper()
	packDir := filepath.Join(gitDir, "objects", "pack")
	entries, err := os.ReadDir(packDir)
	if err != nil {
		t.Fatalf("read objects/pack: %v", err)
	}
	present := make(map[string]bool, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !charPackFileName.MatchString(entry.Name()) {
			t.Fatalf("objects/pack holds %q: not a pack-<sha1>.pack or pack-<sha1>.idx file", entry.Name())
		}
		present[entry.Name()] = true
	}
	counts := make(map[string]int)
	for name := range present {
		base, isPack := strings.CutSuffix(name, ".pack")
		if !isPack {
			if base, _ := strings.CutSuffix(name, ".idx"); !present[base+".pack"] {
				t.Fatalf("%s has no pack file", name)
			}
			continue
		}
		if !present[base+".idx"] {
			t.Fatalf("%s has no index", name)
		}
		pack, err := os.ReadFile(filepath.Join(packDir, name))
		if err != nil {
			t.Fatal(err)
		}
		idx, err := os.ReadFile(filepath.Join(packDir, base+".idx"))
		if err != nil {
			t.Fatal(err)
		}
		if len(pack) < 32 || string(pack[:4]) != "PACK" || binary.BigEndian.Uint32(pack[4:8]) != 2 {
			t.Fatalf("%s is not a version 2 pack", name)
		}
		sum := sha1.Sum(pack[:len(pack)-20]) //nolint:gosec // pack checksum
		checksum := hex.EncodeToString(sum[:])
		if trailer := hex.EncodeToString(pack[len(pack)-20:]); trailer != checksum {
			t.Fatalf("%s ends with %s, the SHA-1 of its content is %s", name, trailer, checksum)
		}
		if base != "pack-"+checksum {
			t.Fatalf("%s is not named after the SHA-1 of its content, %s", name, checksum)
		}
		const fanoutEnd = 8 + 256*4
		if len(idx) < fanoutEnd+40 || string(idx[:4]) != "\xfftOc" || binary.BigEndian.Uint32(idx[4:8]) != 2 {
			t.Fatalf("%s.idx is not a version 2 pack index", base)
		}
		if recorded := hex.EncodeToString(idx[len(idx)-40 : len(idx)-20]); recorded != checksum {
			t.Fatalf("%s.idx records pack checksum %s, want %s", base, recorded, checksum)
		}
		inPack := binary.BigEndian.Uint32(pack[8:12])
		if inIdx := binary.BigEndian.Uint32(idx[fanoutEnd-4 : fanoutEnd]); inIdx != inPack {
			t.Fatalf("%s holds %d objects, its index lists %d", name, inPack, inIdx)
		}
		if runtime.GOOS != "windows" {
			for _, file := range []string{name, base + ".idx"} {
				info, err := os.Stat(filepath.Join(packDir, file))
				if err != nil {
					t.Fatal(err)
				}
				if perm := info.Mode().Perm(); perm != 0o444 {
					t.Fatalf("%s has mode %v, want read only (0444)", file, perm)
				}
			}
		}
		counts[base] = int(inPack)
	}
	return counts
}

// charPackedObjectIDs returns the ids of the objects every pack index of
// gitDir lists, without duplicates. An index too short for what it claims
// fails the test.
//
// Time: O(I) | Space: O(i + n), where I is the total size of the pack
// indexes, i the size of the largest one and n the number of distinct ids.
func charPackedObjectIDs(t *testing.T, gitDir string) map[string]bool {
	t.Helper()
	indexes, err := filepath.Glob(filepath.Join(gitDir, "objects", "pack", "pack-*.idx"))
	if err != nil {
		t.Fatal(err)
	}
	ids := make(map[string]bool)
	for _, path := range indexes {
		idx, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		// Version 2: magic and version, 256 fan-out counters (the last one
		// is the number of objects), then the sorted ids, 20 bytes each.
		const names = 8 + 256*4
		if len(idx) < names {
			t.Fatalf("%s is too short for a pack index", filepath.Base(path))
		}
		count := int(binary.BigEndian.Uint32(idx[names-4 : names]))
		if len(idx) < names+count*20 {
			t.Fatalf("%s lists %d objects but is too short to name them", filepath.Base(path), count)
		}
		for i := 0; i < count; i++ {
			ids[hex.EncodeToString(idx[names+i*20:names+(i+1)*20])] = true
		}
	}
	return ids
}

// charLooseObjects lists the loose objects of the git directory by id,
// sorted.
//
// Time: O(e·log e) | Space: O(e), where e is the number of entries below
// gitDir (see charListing).
func charLooseObjects(t *testing.T, gitDir string) []string {
	t.Helper()
	var ids []string
	for _, name := range charListing(t, gitDir) {
		rest, ok := strings.CutPrefix(name, "objects/")
		if !ok || rest == "" || strings.HasPrefix(rest, "pack/") || strings.HasPrefix(rest, "info/") || strings.HasSuffix(rest, "/") {
			continue
		}
		ids = append(ids, strings.ReplaceAll(rest, "/", ""))
	}
	sort.Strings(ids)
	return ids
}

// charNewPack returns the name and object count of the one pack of after
// that before does not have. before and after are charPacks results; any
// other difference than one added pack fails the test.
//
// Time: O(p) | Space: O(p), where p is len(after).
func charNewPack(t *testing.T, before, after map[string]int) (string, int) {
	t.Helper()
	var added []string
	for name := range after {
		if _, ok := before[name]; !ok {
			added = append(added, name)
		}
	}
	if len(added) != 1 || len(after) != len(before)+1 {
		t.Fatalf("expected exactly one new pack, objects/pack went from %d to %d packs (new: %v)", len(before), len(after), added)
	}
	return added[0], after[added[0]]
}

// charMain is refs/heads/main as a go-git handle opened for the occasion
// reads it from disk.
type charMain struct {
	hash   plumbing.Hash
	commit *object.Commit
	// roots are the entries of the root tree, as "<mode> <name>".
	roots []string
	// paths lists every file of the tree, sorted.
	paths []string
	// blobs and contents map each of those paths to its blob id and bytes.
	blobs    map[string]plumbing.Hash
	contents map[string]string
}

// charReadMain reads refs/heads/main of repoDir, its commit and its whole
// tree, through a go-git handle opened for the occasion. Every file of the
// tree must be a regular file (mode 0100644): another mode fails the test,
// as does a missing main or any read error.
//
// Time: O(T + f·log f) | Space: O(T), where f is the number of files in the
// tree of main and T the total size of the tree and its blobs, all read.
func charReadMain(t *testing.T, repoDir string) charMain {
	t.Helper()
	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		t.Fatalf("open %s: %v", repoDir, err)
	}
	ref, err := repo.Reference(plumbing.ReferenceName("refs/heads/main"), false)
	if err != nil {
		t.Fatalf("read refs/heads/main: %v", err)
	}
	commit, err := repo.CommitObject(ref.Hash())
	if err != nil {
		t.Fatalf("read commit %s: %v", ref.Hash(), err)
	}
	tree, err := commit.Tree()
	if err != nil {
		t.Fatalf("read tree of %s: %v", ref.Hash(), err)
	}
	main := charMain{
		hash:     ref.Hash(),
		commit:   commit,
		blobs:    make(map[string]plumbing.Hash),
		contents: make(map[string]string),
	}
	for _, entry := range tree.Entries {
		main.roots = append(main.roots, entry.Mode.String()+" "+entry.Name)
	}
	err = tree.Files().ForEach(func(file *object.File) error {
		if file.Mode != filemode.Regular {
			return fmt.Errorf("%s has mode %s, want a regular file (0100644)", file.Name, file.Mode)
		}
		content, err := file.Contents()
		if err != nil {
			return err
		}
		main.paths = append(main.paths, file.Name)
		main.blobs[file.Name] = file.Hash
		main.contents[file.Name] = content
		return nil
	})
	if err != nil {
		t.Fatalf("walk tree of %s: %v", ref.Hash(), err)
	}
	sort.Strings(main.paths)
	return main
}

// charRefs returns every reference of the repository as a go-git handle
// opened for the occasion lists them, "<name> <target>", sorted. A symbolic
// reference shows as "<name> -> <target>".
//
// Time: O(r·log r) | Space: O(r), where r is the number of references,
// loose and packed.
func charRefs(t *testing.T, repoDir string) []string {
	t.Helper()
	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		t.Fatalf("open %s: %v", repoDir, err)
	}
	iter, err := repo.References()
	if err != nil {
		t.Fatalf("list refs: %v", err)
	}
	var refs []string
	err = iter.ForEach(func(ref *plumbing.Reference) error {
		if ref.Type() == plumbing.SymbolicReference {
			refs = append(refs, ref.Name().String()+" -> "+ref.Target().String())
		} else {
			refs = append(refs, ref.Name().String()+" "+ref.Hash().String())
		}
		return nil
	})
	if err != nil {
		t.Fatalf("list refs: %v", err)
	}
	sort.Strings(refs)
	return refs
}

// charReflogLine matches one line of a reflog written by this package:
// "<old> <new> ledgerdb <ledgerdb@local> <unix seconds> +0000<TAB><message>".
// It is compiled once and only read (a Regexp is safe for concurrent use).
var charReflogLine = regexp.MustCompile(`^([0-9a-f]{40}) ([0-9a-f]{40}) ledgerdb <ledgerdb@local> ([0-9]+) \+0000\t(.*)$`)

// charRefMove is one line of a reflog.
type charRefMove struct {
	from, to string
	message  string
}

// charReflog parses logs/<ref> of gitDir. Every line must have the format of
// charReflogLine and end with a newline, and carry a time between started
// and now, give or take a second; anything else fails the test.
//
// Time: O(s) | Space: O(s), where s is the size of the reflog.
func charReflog(t *testing.T, gitDir, ref string, started time.Time) []charRefMove {
	t.Helper()
	content := charReadFile(t, gitDir, "logs/"+ref)
	if !strings.HasSuffix(content, "\n") {
		t.Fatalf("reflog of %s does not end with a newline: %q", ref, content)
	}
	var moves []charRefMove
	for _, line := range strings.Split(strings.TrimSuffix(content, "\n"), "\n") {
		fields := charReflogLine.FindStringSubmatch(line)
		if fields == nil {
			t.Fatalf("reflog line of %s has an unexpected format: %q", ref, line)
		}
		var seconds int64
		if _, err := fmt.Sscan(fields[3], &seconds); err != nil {
			t.Fatalf("reflog time %q: %v", fields[3], err)
		}
		if seconds < started.Unix()-1 || seconds > time.Now().Unix()+1 {
			t.Fatalf("reflog line of %s carries time %d, outside the test's run: %q", ref, seconds, line)
		}
		moves = append(moves, charRefMove{from: fields[1], to: fields[2], message: fields[4]})
	}
	return moves
}

// charZeroHash is how a reflog writes "the ref did not exist".
const charZeroHash = "0000000000000000000000000000000000000000"

// charRepoWithDocs creates a repository holding one put per document id, in
// the default format (sharded layout, append history), and returns the store
// of rt that wrote it (relaxed durability), bound to it, and the repository
// path. The puts go through the put use case into collection users, as the
// transactions 1, 2, ... of a charWriter, so their bytes are the same on
// every run. With no id the repository has no commit.
//
// Time: O(n·w) | Space: O(w), where n is len(docIDs) and w the cost of one
// put through the use case (one commit and one pack).
func charRepoWithDocs(t *testing.T, rt *Runtime, docIDs ...string) (*Store, string) {
	t.Helper()
	w := newCharWriter(t, rt, domain.StreamLayoutSharded, domain.HistoryModeAppend, domain.DurabilityRelaxed)
	for i, id := range docIDs {
		w.at(i + 1)
		if _, err := w.put.Put(w.ctx, "users", id, []byte(`{"id":"`+id+`"}`)); err != nil {
			t.Fatalf("Put %s: %v", id, err)
		}
	}
	return w.store, w.repo
}

// charPut writes a put of document users/<id> (sharded layout) through
// store, into the repository it is bound to, chained to the head the same
// store reads, and returns the transaction hash. The transaction is putTxDoc's with the id
// "01CHAR<id><timestamp>", written without a state entry; a failed read or
// write fails the test.
//
// Time: O(w) | Space: O(w), where w is the cost of one write through the
// store (PutTx) and of the stream head it reads first.
func charPut(t *testing.T, store *Store, id string, timestamp int64) string {
	t.Helper()
	ctx := context.Background()
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", id)
	head, err := store.LoadStreamHead(ctx, stream)
	if err != nil {
		t.Fatalf("LoadStreamHead(%s): %v", id, err)
	}
	tx := putTxDoc(id, timestamp)
	tx.TxID = fmt.Sprintf("01CHAR%s%d", id, timestamp)
	tx.ParentHash = head
	write := buildTxWrite(t, stream, tx)
	if _, err := store.PutTx(ctx, write); err != nil {
		t.Fatalf("PutTx(%s): %v", id, err)
	}
	return write.TxHash
}

// charHead is the head hash of document users/<id> (sharded layout) as store
// reads it in the repository it is bound to: "" when the document has no
// stream. A read error fails the test.
// The sync tests use it too: every document they check is in users.
//
// Time: O(r) | Space: O(r), where r is the cost of one LoadStreamHead.
func charHead(t *testing.T, store *Store, id string) string {
	t.Helper()
	head, err := store.LoadStreamHead(context.Background(), domain.StreamPath(domain.StreamLayoutSharded, "users", id))
	if err != nil {
		t.Fatalf("LoadStreamHead(%s): %v", id, err)
	}
	return head
}

// charAbs resolves path the way the drivers resolve a repository path before
// they bind a store to it (filepath.Abs: against the working directory,
// cleaned, links kept), and fails the test when it cannot. The tests that
// spell one repository several ways resolve each spelling with it: the
// handle cache keys on the path it is given, so spellings share a handle
// because they resolve to one path.
//
// Time: O(l) | Space: O(l), where l is len(path); a relative path costs one
// getcwd.
func charAbs(t *testing.T, path string) string {
	t.Helper()
	abs, err := filepath.Abs(path)
	if err != nil {
		t.Fatalf("resolve %q: %v", path, err)
	}
	return abs
}
