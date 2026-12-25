package gitrepo

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os/exec"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// packedTestRepo writes many revisions of a few documents (deep delta chains
// once packed, like hot documents in production) and packs everything.
func packedTestRepo(t *testing.T) (string, []string) {
	t.Helper()
	requireGit(t)
	ctx := context.Background()
	repoDir := t.TempDir()
	store := newDurabilityStore(domain.DurabilityRelaxed)
	if err := store.Init(ctx, repoDir); err != nil {
		t.Fatal(err)
	}
	put := newTestPutService(store, domain.HistoryModeAppend)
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
			if _, err := put.Put(ctx, repoDir, "runs", id, []byte(body.String())); err != nil {
				t.Fatalf("Put: %v", err)
			}
		}
	}
	out, err := exec.Command("git", "-C", repoDir, "repack", "-adf", "--quiet", "--depth=50", "--window=10").CombinedOutput()
	if err != nil {
		t.Fatalf("git repack: %v\n%s", err, out)
	}
	count, err := exec.Command("git", "-C", repoDir, "count-objects", "-v").Output()
	if err != nil || !strings.Contains(string(count), "count: 0\n") {
		t.Fatalf("objects left loose after repack: %v\n%s", err, count)
	}
	testRuntime.invalidateRepo(repoDir)
	return repoDir, ids
}

type streamSnapshot struct {
	Head string
	Txs  []string
}

func readAllStreams(t *testing.T, repoDir string, ids []string) map[string]streamSnapshot {
	t.Helper()
	ctx := context.Background()
	store := newDurabilityStore(domain.DurabilityFull)
	out := make(map[string]streamSnapshot)
	for _, id := range ids {
		stream := domain.StreamPath(domain.StreamLayoutSharded, "runs", id)
		head, err := store.LoadStreamHead(ctx, repoDir, stream)
		if err != nil {
			t.Fatalf("LoadStreamHead(%s): %v", id, err)
		}
		txs, err := store.LoadStreamTxs(ctx, repoDir, stream)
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

func handleCounters(t *testing.T, repoDir string) (packReads, fallbacks int64) {
	t.Helper()
	repo, release, err := testRuntime.acquireRepo(repoDir)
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

func TestDirectPackReadsMatchGoGit(t *testing.T) {
	repoDir, ids := packedTestRepo(t)

	direct := readAllStreams(t, repoDir, ids)
	packReads, fallbacks := handleCounters(t, repoDir)
	if packReads == 0 {
		t.Fatal("no object was read through the direct pack reader")
	}
	if fallbacks != 0 {
		t.Fatalf("%d lookups fell back to go-git on a plain packed repository", fallbacks)
	}

	testRuntime.hooks.goGitOnly = true
	t.Cleanup(func() { testRuntime.hooks.goGitOnly = false })
	testRuntime.invalidateRepo(repoDir)
	reference := readAllStreams(t, repoDir, ids)
	testRuntime.hooks.goGitOnly = false
	testRuntime.invalidateRepo(repoDir)

	if !reflect.DeepEqual(direct, reference) {
		t.Fatalf("direct pack reads differ from go-git:\n%v\n%v", direct, reference)
	}
	for id, snap := range direct {
		if len(snap.Txs) != 20 {
			t.Fatalf("%s has %d txs, want 20", id, len(snap.Txs))
		}
	}
}

func TestWritesOnPackedRepositoryUseDirectReads(t *testing.T) {
	repoDir, ids := packedTestRepo(t)
	ctx := context.Background()
	store := newDurabilityStore(domain.DurabilityFull)
	put := newTestPutService(store, domain.HistoryModeAppend)
	for i, id := range ids {
		if _, err := put.Put(ctx, repoDir, "runs", id, []byte(fmt.Sprintf(`{"after_repack":%d}`, i))); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	if _, fallbacks := handleCounters(t, repoDir); fallbacks != 0 {
		t.Fatalf("%d lookups fell back to go-git while writing", fallbacks)
	}
	gitFsck(t, repoDir, "--full")
	for id, snap := range readAllStreams(t, repoDir, ids) {
		if len(snap.Txs) != 21 {
			t.Fatalf("%s has %d txs after the write, want 21", id, len(snap.Txs))
		}
	}
}

func TestIsOSFilesystemRecognizesRepositoryStorage(t *testing.T) {
	requireGit(t)
	repoDir := t.TempDir()
	if err := newDurabilityStore(domain.DurabilityRelaxed).Init(context.Background(), repoDir); err != nil {
		t.Fatal(err)
	}
	repo, err := openStableRepo(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := testRuntime.installReindexingStorage(repo)
	if wrapped == nil || wrapped.packs == nil {
		t.Fatalf("direct pack reads disabled for an on-disk repository (%T)", repo.Storer)
	}
}
