package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// TestCharacterizationStoresShareOneRepository pins what callers rely on when
// several Store values work on one repository in one process (a command of
// the CLI builds more than one, the doctor has one of its own, and a program
// may open several SDK clients on one path):
//
//   - each sees at once what another wrote, whatever its own options and
//     whichever way the user spelled the path (trailing separator, "." and
//     ".." segments, relative to the working directory);
//   - all those spellings are one entry of the handle cache;
//   - writers running at the same time, through different stores, are put in
//     line by that one handle: every write succeeds, and none of them even
//     has to retry its compare-and-swap of refs/heads/main.
//
// The driver resolves the path the user wrote once (filepath.Abs) and binds
// the stores to what it resolved; the cache keys on the path it is given.
// The test does what a driver does: it resolves each spelling with charAbs
// before it binds a store to it, and checks that every spelling, so
// resolved, finds the one handle. Before the drivers resolved, the cache
// resolved each spelling itself.
//
// The cache belongs to the runtime the stores are made from, one per process.
// A refactor that gives each store, or each use case, a cache of its own
// keeps the first point (the files are shared) but loses the last:
// concurrent writers of one process would start to race on main and fail
// with "stream head changed" under load.
func TestCharacterizationStoresShareOneRepository(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	repo := filepath.Join(parent, "ledger")
	first := NewStore(repo)
	second := testRuntime.NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed})
	third := testRuntime.NewStore(repo, StoreOptions{Durability: domain.DurabilityOrdered})
	if err := first.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}

	// Each store builds on what the previous one wrote.
	v1 := charPut(t, first, "shared", 1)
	if got := charHead(t, second, "shared"); got != v1 {
		t.Fatalf("the second store reads head %q after the first wrote %q", got, v1)
	}
	v2 := charPut(t, second, "shared", 2)
	if got := charHead(t, third, "shared"); got != v2 {
		t.Fatalf("the third store reads head %q after the second wrote %q", got, v2)
	}
	v3 := charPut(t, third, "shared", 3)
	if got := charHead(t, first, "shared"); got != v3 {
		t.Fatalf("the first store reads head %q after the third wrote %q", got, v3)
	}

	// Other spellings of the path. The relative ones count only where the
	// working directory reads back as the path that was entered (it may come
	// back resolved through a link, and is then another name for the cache).
	separator := string(filepath.Separator)
	spellings := []string{
		repo + separator,
		repo + separator + "." + separator + ".",
		repo + separator + "objects" + separator + "..",
	}
	t.Chdir(parent)
	if abs, err := filepath.Abs("ledger"); err == nil && abs == repo {
		spellings = append(spellings, "ledger", "."+separator+"ledger")
	}
	testRuntime.ForgetRepo(repo)
	for i, spelling := range spellings {
		resolved := charAbs(t, spelling)
		if open := bundleTestHandleOpen(t, resolved); open != (i > 0) {
			t.Fatalf("handle of %q open = %v before spelling %d was used", spelling, open, i)
		}
		if got := charHead(t, testRuntime.NewStore(resolved, second.options), "shared"); got != v3 {
			t.Fatalf("head read through %q = %q, want %q", spelling, got, v3)
		}
		id := fmt.Sprintf("spelled-%d", i)
		written := charPut(t, testRuntime.NewStore(resolved, third.options), id, int64(10+i))
		if got := charHead(t, first, id); got != written {
			t.Fatalf("head of %s written through %q reads %q through the plain path, want %q", id, spelling, got, written)
		}
		for _, other := range append([]string{repo}, spellings...) {
			if !bundleTestHandleOpen(t, charAbs(t, other)) {
				t.Fatalf("no open handle for %q after %q was used: they must be one cache entry", other, spelling)
			}
		}
	}

	// Concurrent writers through the three stores.
	counter := &cascadeRetryCounter{}
	installRetryHook(t, counter)
	before := countMainCommits(t, testRuntime, repo)
	stores := []*Store{first, second, third}
	const writers = 12
	writes := make([]chain.TxWrite, writers)
	for i := range writes {
		tx := putTxDoc(fmt.Sprintf("concurrent-%d", i), int64(100+i))
		writes[i] = buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx)
		writes[i].ExpectedStreamHead = chain.ExpectNoStream
	}
	var wg sync.WaitGroup
	errs := make([]error, writers)
	for i := range writes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = stores[i%len(stores)].PutTx(ctx, writes[i])
		}(i)
	}
	testutil.WaitGroup(t, "the writers through the three stores", &wg)
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent writer %d: %v", i, err)
		}
	}
	if retries := counter.total(); retries != 0 {
		t.Fatalf("%d compare-and-swap retries: writers of one process must be serialized by the shared handle", retries)
	}
	if got := countMainCommits(t, testRuntime, repo); got != before+writers {
		t.Fatalf("main has %d commits, want %d: one per write, in one chain", got, before+writers)
	}
	streams, err := first.ListDocStreams(ctx)
	if err != nil || len(streams) != 1+len(spellings)+writers {
		t.Fatalf("ListDocStreams = %d streams, %v; want %d", len(streams), err, 1+len(spellings)+writers)
	}
}

// TestCharacterizationSymlinkedPathIsAnotherHandle pins how the cache names
// a repository: by the path the stores are bound to, which the driver
// resolved without resolving links (filepath.Abs). A repository reached
// through a symbolic link is therefore another cache entry, with another
// handle, on the same files; and still each side reads what the other
// wrote, because refs are read from disk and the pack list is refreshed when
// the files change.
//
// A refactor that resolves links for the key merges the two entries, which is
// harmless; one that caches refs or the pack list per handle makes the two
// views drift apart. The second is what this test catches.
func TestCharacterizationSymlinkedPathIsAnotherHandle(t *testing.T) {
	t.Parallel()
	store, repo := charRepoWithDocs(t, testRuntime)
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(repo, link); err != nil {
		t.Skipf("cannot create a symbolic link here: %v", err)
	}
	linked := testRuntime.NewStore(link, store.options)
	testRuntime.ForgetRepo(repo)
	testRuntime.ForgetRepo(link)

	viaRepo := charPut(t, store, "one", 1)
	if bundleTestHandleOpen(t, link) {
		t.Fatal("using the repository opened a handle for the link too")
	}
	if got := charHead(t, linked, "one"); got != viaRepo {
		t.Fatalf("head read through the link = %q, want %q", got, viaRepo)
	}
	if !bundleTestHandleOpen(t, link) || !bundleTestHandleOpen(t, repo) {
		t.Fatal("expected one open handle for the repository and one for the link")
	}
	// Both handles are warm now: each must notice the other's next write.
	viaLink := charPut(t, linked, "two", 2)
	if got := charHead(t, store, "two"); got != viaLink {
		t.Fatalf("head written through the link reads %q through the repository, want %q", got, viaLink)
	}
	updated := charPut(t, store, "two", 3)
	if got := charHead(t, linked, "two"); got != updated {
		t.Fatalf("head written through the repository reads %q through the link, want %q", got, updated)
	}
	testRuntime.ForgetRepo(link)
	if bundleTestHandleOpen(t, link) || !bundleTestHandleOpen(t, repo) {
		t.Fatal("ForgetRepo of the link must drop the handle of the link only")
	}
}

// TestCharacterizationHandleFollowsRepackByAnotherProcess pins that a store
// whose handle is warm keeps working after another process (here git itself)
// replaced every pack file and moved the refs into packed-refs: it reads
// every document, writes on top of the history it finds in packed-refs, and
// the reflog of main carries on.
//
// Existing tests cover reads after a repack; this one adds the write, the
// packed ref and a second store. The cached handle holds pack indexes and
// open files: a refactor of the cache must keep refreshing them when the
// pack directory changes under it.
func TestCharacterizationHandleFollowsRepackByAnotherProcess(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	started := time.Now()
	store, repo := charRepoWithDocs(t, rt, "a", "b", "c")
	other := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed})
	heads := map[string]string{}
	for _, id := range []string{"a", "b", "c"} {
		heads[id] = charHead(t, store, id)
	}
	mainBefore := charReadMain(t, repo).hash
	packsBefore := charPacks(t, repo)

	for _, args := range [][]string{{"repack", "-a", "-d", "-q"}, {"pack-refs", "--all", "--prune"}} {
		if out, err := gitCommand(rt, append([]string{"-C", repo}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	if _, err := os.Stat(filepath.Join(repo, "refs", "heads", "main")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("git pack-refs left the loose ref of main: %v", err)
	}
	// The premise of the test: the packs the handle had indexed are gone.
	// (On Windows git cannot delete a pack some program still has open, and
	// leaves it: the rest of the test holds either way.)
	for name := range packsBefore {
		_, err := os.Stat(filepath.Join(repo, "objects", "pack", name+".pack"))
		if !errors.Is(err, os.ErrNotExist) && runtime.GOOS != "windows" {
			t.Fatalf("git repack left %s.pack, which the handle had indexed: %v", name, err)
		}
	}

	for id, want := range heads {
		if got := charHead(t, store, id); got != want {
			t.Fatalf("head of %s after the repack = %q, want %q", id, got, want)
		}
	}
	if head, err := ReadMainHead(repo); err != nil || head != mainBefore.String() {
		t.Fatalf("ReadMainHead with main in packed-refs = %q, %v; want %s", head, err, mainBefore)
	}
	written := charPut(t, store, "a", 9)
	if got := charHead(t, other, "a"); got != written {
		t.Fatalf("head of a after a write on the repacked history = %q, want %q", got, written)
	}
	main := charReadMain(t, repo)
	if len(main.commit.ParentHashes) != 1 || main.commit.ParentHashes[0] != mainBefore {
		t.Fatalf("the write after the repack has parents %v, want the commit main had in packed-refs, %s", main.commit.ParentHashes, mainBefore)
	}
	// The write made main loose again (packed-refs keeps the older value),
	// and its reflog carries on from the commit that was packed.
	if got := charReadFile(t, repo, "refs/heads/main"); got != main.hash.String()+"\n" {
		t.Fatalf("refs/heads/main holds %q", got)
	}
	moves := charReflog(t, repo, "refs/heads/main", started)
	if last := moves[len(moves)-1]; len(moves) != 4 || last.from != mainBefore.String() || last.to != main.hash.String() {
		t.Fatalf("reflog of main after the write = %+v; want a fourth line from %s to %s", moves, mainBefore, main.hash)
	}
	for id, want := range heads {
		if id == "a" {
			continue
		}
		if got := charHead(t, other, id); got != want {
			t.Fatalf("head of %s after the write = %q, want %q", id, got, want)
		}
	}
}

// TestCharacterizationForgetRepo pins what ForgetRepo is for. After the
// directory of a repository is deleted, a store that had used it still
// answers reads from its cached handle, and answers that the repository is
// empty: no head, no stream, "document not found". That looks like a bug and
// is pinned as found; only writes say that the repository does not exist.
// ForgetRepo drops the handle, after which reads say so too, and a new
// repository created at the same path is read for what it is.
//
// It also pins that ForgetRepo is safe to call for a path that was never
// opened, or for no path at all.
//
// Restore calls it after replacing a repository (Clone drops the handle the
// same way); with the cache moved into an explicit value, ForgetRepo must
// reach the cache the stores of the process actually use. It forgets the
// path it is given: a caller with another spelling resolves it first, as the
// restore use case does, and the test resolves its trailing separator so.
func TestCharacterizationForgetRepo(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime, "old")
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "old")
	if head := charHead(t, store, "old"); head == "" || !bundleTestHandleOpen(t, repo) {
		t.Fatalf("expected a document and an open handle before the directory is removed (head %q)", head)
	}
	if err := os.RemoveAll(repo); err != nil {
		t.Fatalf("remove the repository: %v", err)
	}

	// The stale handle: reads see an empty repository.
	if head, _, err := store.LoadStreamHead(ctx, stream); err != nil || head != "" {
		t.Errorf("LoadStreamHead through the stale handle = %q, %v; want \"\" and no error", head, err)
	}
	if _, err := store.LoadHeadTx(ctx, stream); err != domain.ErrDocNotFound {
		t.Errorf("LoadHeadTx through the stale handle: %v; want domain.ErrDocNotFound", err)
	}
	if streams, err := store.ListDocStreams(ctx); err != nil || streams != nil {
		t.Errorf("ListDocStreams through the stale handle = %v, %v; want nil", streams, err)
	}
	if status, err := store.LoadStatus(ctx); err != nil || !reflect.DeepEqual(status, domain.RepoStatus{IsBare: true}) {
		t.Errorf("LoadStatus through the stale handle = %+v, %v; want a bare repository without head", status, err)
	}
	// Writes check the directory first.
	tx := putTxDoc("new", 1)
	_, err := store.PutTx(ctx, buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx))
	if !errors.Is(err, git.ErrRepositoryNotExists) {
		t.Errorf("PutTx into a removed repository: %v; want git.ErrRepositoryNotExists", err)
	}
	if _, err := os.Stat(repo); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("an operation on the removed repository recreated its directory: %v", err)
	}

	testRuntime.ForgetRepo(charAbs(t, repo+string(filepath.Separator)))
	if bundleTestHandleOpen(t, repo) {
		t.Fatal("ForgetRepo left the handle open")
	}
	if _, _, err := store.LoadStreamHead(ctx, stream); err == nil || err.Error() != "open git repo: repository does not exist" {
		t.Fatalf("LoadStreamHead after ForgetRepo: %v; want \"open git repo: repository does not exist\"", err)
	}

	// Another repository at the same path.
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init at the same path: %v", err)
	}
	written := charPut(t, store, "new", 1)
	if got := charHead(t, NewStore(repo), "new"); got != written {
		t.Fatalf("head of the new repository = %q, want %q", got, written)
	}
	if got := charHead(t, store, "old"); got != "" {
		t.Fatalf("the new repository still shows the old document (head %q)", got)
	}

	// Paths the cache does not know.
	testRuntime.ForgetRepo("")
	testRuntime.ForgetRepo(filepath.Join(repo, "never", "opened"))
	if bundleTestHandleOpen(t, filepath.Join(repo, "never", "opened")) || !bundleTestHandleOpen(t, repo) {
		t.Fatal("ForgetRepo of an unknown path changed the cache")
	}
}

// TestCharacterizationClosePackFilesWhenIdle pins that the switch the test
// processes on Windows turn on (idle_close_windows_test.go, so that t.TempDir
// can remove repositories) changes no result: with pack files closed every
// time an operation ends, reads and writes of one store, and of another,
// return what they return with the files kept open.
//
// What the switch does to file descriptors cannot be observed from a test
// without a hook in the production code; this only keeps a refactor of the
// release path from breaking the operations that run with it on.
func TestCharacterizationClosePackFilesWhenIdle(t *testing.T) {
	previous := testRuntime.closeIdle.Load()
	t.Cleanup(func() { testRuntime.SetClosePackFilesWhenIdle(previous) })
	store, repo := charRepoWithDocs(t, testRuntime, "a", "b")
	heads := map[string]string{"a": charHead(t, store, "a"), "b": charHead(t, store, "b")}

	testRuntime.SetClosePackFilesWhenIdle(true)
	if !testRuntime.closeIdle.Load() {
		t.Fatal("SetClosePackFilesWhenIdle(true) did not turn the switch on")
	}
	for round := 0; round < 3; round++ {
		for id, want := range heads {
			if got := charHead(t, store, id); got != want {
				t.Fatalf("round %d: head of %s = %q, want %q", round, id, got, want)
			}
		}
		heads["a"] = charPut(t, store, "a", int64(10+round))
		if got := charHead(t, NewStore(repo), "a"); got != heads["a"] {
			t.Fatalf("round %d: head of a through another store = %q, want %q", round, got, heads["a"])
		}
	}
	if streams, err := store.ListDocStreams(context.Background()); err != nil || len(streams) != 2 {
		t.Fatalf("ListDocStreams = %v, %v", streams, err)
	}
}
