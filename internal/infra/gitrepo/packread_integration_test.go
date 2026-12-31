package gitrepo

import (
	"context"
	"crypto/sha256"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// packedTestRepo writes many revisions of a few documents (deep delta chains
// once packed, like hot documents in production) and packs everything.
//
// It writes 20 rounds of puts of the eight documents run-0 to run-7 of the
// runs collection, each body a little longer than the last, then runs `git
// repack -adf --depth=50 --window=10` and checks that no object stays
// loose; the handle of the runtime is dropped, so the next read opens the
// packs afresh. It returns the runtime the repository was written with, the
// test's own (it calls requireGit), the repository and the document ids;
// fails the test with t.Fatalf when a write or git fails.
//
// Time: O(k·w + R) | Space: O(1), where k is the 160 writes, w the cost of
// one and R the cost of git's repack.
func packedTestRepo(t *testing.T) (*Runtime, string, []string) {
	t.Helper()
	rt := requireGit(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	put := newTestPutService(repoDir, store, domain.HistoryModeAppend)
	var ids []string
	for d := 0; d < 8; d++ {
		ids = append(ids, fmt.Sprintf("run-%d", d))
	}
	for round := 0; round < 20; round++ {
		for d, id := range ids {
			var body strings.Builder
			fmt.Fprintf(&body, `{"run":%d,"round":%d,"steps":[`, d, round)
			for i := 0; i < 60+round; i++ {
				if i > 0 {
					body.WriteByte(',')
				}
				fmt.Fprintf(&body, `{"step":%d,"status":"done","output":"line %d of run %d"}`, i, i, d)
			}
			body.WriteString("]}")
			if _, err := put.Put(ctx, "runs", id, []byte(body.String())); err != nil {
				t.Fatalf("Put: %v", err)
			}
		}
	}
	out, err := gitCommand(rt, "-C", repoDir, "repack", "-adf", "--quiet", "--depth=50", "--window=10").CombinedOutput()
	if err != nil {
		t.Fatalf("git repack: %v\n%s", err, out)
	}
	count, err := gitCommand(rt, "-C", repoDir, "count-objects", "-v").Output()
	if err != nil || !strings.Contains(string(count), "count: 0\n") {
		t.Fatalf("objects left loose after repack: %v\n%s", err, count)
	}
	rt.invalidateRepo(repoDir)
	return rt, repoDir, ids
}

// streamSnapshot is what readAllStreams reads of one stream: its head, and
// for every transaction file "<path>:<SHA-256 of its bytes>", so that two
// read paths compare with reflect.DeepEqual.
type streamSnapshot struct {
	Head string
	Txs  []string
}

// readAllStreams reads the head and every transaction of the stream of each
// runs/<id> through a store of rt bound to repoDir, and returns a snapshot
// per id.
// Fails the test with t.Fatalf on a read error.
//
// Time: O(n·k·x) | Space: O(n·k), where n is len(ids), k the number of
// transactions of a stream and x the size of one.
func readAllStreams(t *testing.T, rt *Runtime, repoDir string, ids []string) map[string]streamSnapshot {
	t.Helper()
	ctx := context.Background()
	store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityFull})
	out := make(map[string]streamSnapshot)
	for _, id := range ids {
		stream := domain.StreamPath(domain.StreamLayoutSharded, "runs", id)
		head, _, err := store.LoadStreamHead(ctx, stream)
		if err != nil {
			t.Fatalf("LoadStreamHead(%s): %v", id, err)
		}
		txs, err := store.LoadStreamTxs(ctx, stream)
		if err != nil {
			t.Fatalf("LoadStreamTxs(%s): %v", id, err)
		}
		snap := streamSnapshot{Head: head}
		for _, tx := range txs {
			snap.Txs = append(snap.Txs, fmt.Sprintf("%s:%x", tx.Path, sha256.Sum256(tx.Bytes)))
		}
		out[id] = snap
	}
	return out
}

// handleCounters returns how many objects the handle rt caches for repoDir
// read through the direct pack reader, and how many lookups it handed to
// go-git, since the handle was opened. Fails the test when the handle has no
// direct reader.
//
// Time: O(p·log p) | Space: O(p), where p is the number of files in
// objects/pack (acquireRepo lists them).
func handleCounters(t *testing.T, rt *Runtime, repoDir string) (packReads, fallbacks int64) {
	t.Helper()
	repo, release, err := rt.acquireRepo(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	wrapped, ok := repo.Storer.(*reindexingStorage)
	if !ok || wrapped.packs == nil {
		t.Fatalf("handle storage is %T without direct pack reads", repo.Storer)
	}
	return wrapped.packReads.Load(), wrapped.fallbacks.Load()
}

// TestDirectPackReadsMatchGoGit checks the direct pack reader against go-git
// on objects in deep delta chains (git repack --depth=50): every head and
// transaction reads the same both ways, the direct reader serves the reads,
// and no lookup falls back to go-git. The direct reader is the read path of
// every packed repository: a divergence would return wrong document bytes.
func TestDirectPackReadsMatchGoGit(t *testing.T) {
	t.Parallel()
	rt, repoDir, ids := packedTestRepo(t)

	direct := readAllStreams(t, rt, repoDir, ids)
	packReads, fallbacks := handleCounters(t, rt, repoDir)
	if packReads == 0 {
		t.Fatal("no object was read through the direct pack reader")
	}
	if fallbacks != 0 {
		t.Fatalf("%d lookups fell back to go-git on a plain packed repository", fallbacks)
	}

	goGitOnly(t, rt)
	rt.invalidateRepo(repoDir)
	reference := readAllStreams(t, rt, repoDir, ids)
	rt.hooks.goGitOnly = false
	rt.invalidateRepo(repoDir)

	if !reflect.DeepEqual(direct, reference) {
		t.Fatalf("direct pack reads differ from go-git:\n%v\n%v", direct, reference)
	}
	for id, snap := range direct {
		if len(snap.Txs) != 20 {
			t.Fatalf("%s has %d txs, want 20", id, len(snap.Txs))
		}
	}
}

// TestWritesOnPackedRepositoryUseDirectReads checks that writes on a packed
// repository read what they need through the direct pack reader, with no
// lookup handed to go-git, and leave a consistent repository: fsck passes
// and every stream has one more transaction. A fallback on every write
// would bring back go-git's cost of loading every pack index.
func TestWritesOnPackedRepositoryUseDirectReads(t *testing.T) {
	t.Parallel()
	rt, repoDir, ids := packedTestRepo(t)
	ctx := context.Background()
	store := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityFull})
	put := newTestPutService(repoDir, store, domain.HistoryModeAppend)
	for i, id := range ids {
		if _, err := put.Put(ctx, "runs", id, []byte(fmt.Sprintf(`{"after_repack":%d}`, i))); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	if _, fallbacks := handleCounters(t, rt, repoDir); fallbacks != 0 {
		t.Fatalf("%d lookups fell back to go-git while writing", fallbacks)
	}
	gitFsck(t, rt, repoDir, "--full")
	for id, snap := range readAllStreams(t, rt, repoDir, ids) {
		if len(snap.Txs) != 21 {
			t.Fatalf("%s has %d txs after the write, want 21", id, len(snap.Txs))
		}
	}
}

// TestIsOSFilesystemRecognizesRepositoryStorage checks that a repository
// opened from disk gets the direct pack reader: installReindexingStorage
// recognises the operating system's filesystem under go-git's storage. If
// it did not, every read would quietly fall back to go-git, correct but
// slower, and only this test would notice.
func TestIsOSFilesystemRecognizesRepositoryStorage(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	repoDir := t.TempDir()
	if err := rt.NewStore(repoDir, StoreOptions{Durability: domain.DurabilityRelaxed}).Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	repo, err := objstore.OpenStableRepo(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := rt.installReindexingStorage(repo)
	if wrapped == nil || wrapped.packs == nil {
		t.Fatalf("direct pack reads disabled for an on-disk repository (%T)", repo.Storer)
	}
}
