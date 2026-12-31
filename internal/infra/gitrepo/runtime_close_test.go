package gitrepo

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestCloseBesideWritesLosesNoWrite closes a runtime again and again while
// two writers write through it in background-compaction mode, which is what
// a program does that closes an SDK client while its other goroutines still
// write: every Close cancels the merges in flight, waits for their
// goroutines and closes the pack files of the handle the writers hold in
// turn. The other tests of Close and of the registry run them one after the
// other, or schedule compactions without writing.
//
// A Close is asked for by each write, from the hook that runs right before
// main moves, while the write holds the handle: the Close that answers it
// starts beside that write and waits for the handle the write holds, so the
// two overlap on every run, and the test spins no goroutine to get there.
//
// Nothing may be lost for it: every write succeeds, and once the writers
// ended every document reads back with its last body, through the runtime
// that was closed and through a new one (another process); no temporary
// file of a cancelled merge is left; and the runtime still compacts. Run
// under -race, it is also the check that Close, the writes and the
// compaction goroutines share their state under its locks.
func TestCloseBesideWritesLosesNoWrite(t *testing.T) {
	t.Parallel()
	rt := newTestRuntime(t)
	rt.SetBackgroundCompaction(true)
	ctx := context.Background()
	repo := t.TempDir()
	store := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}

	// Enough writes to make a compaction due at each of the last ones,
	// whatever the merges that Close cancels leave undone.
	const writers, perWriter = 2, objstore.CompactTriggerPacks * 2 / 3
	// due asks for one Close; a write whose request finds one pending adds
	// none (the hook must not wait: it runs under the handle Close takes).
	due, closed := make(chan struct{}, 1), make(chan int, 1)
	rt.hooks.beforeRefUpdate = func() {
		select {
		case due <- struct{}{}:
		default:
		}
	}
	go func() {
		n := 0
		for range due {
			rt.Close()
			n++
		}
		closed <- n
	}()
	// Canonical JSON, as a read returns it: keys in order, no blanks.
	body := func(w, i int) string { return fmt.Sprintf(`{"i":%d,"w":%d}`, i, w) }
	errs := make(chan error, writers)
	var writing sync.WaitGroup
	for w := 0; w < writers; w++ {
		writing.Add(1)
		go func() {
			defer writing.Done()
			put := newTestPutService(repo, store, domain.HistoryModeAppend)
			for i := 0; i < perWriter; i++ {
				if _, err := put.Put(ctx, "users", fmt.Sprintf("w%d", w), []byte(body(w, i))); err != nil {
					errs <- fmt.Errorf("writer %d, write %d: %w", w, i, err)
					return
				}
			}
		}()
	}
	testutil.WaitGroup(t, "the writers beside the closes", &writing)
	rt.hooks.beforeRefUpdate = nil
	close(due)
	if n := testutil.Receive(t, "the goroutine that closes the runtime", closed); n == 0 {
		t.Fatal("no write asked for a Close: the hook before the ref update did not run")
	}
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	rt.Close()
	if left := gittest.StagedTempFiles(t, repo); len(left) != 0 {
		t.Fatalf("temporary files left by the merges Close cancelled: %v", left)
	}
	other := newTestRuntime(t)
	for _, reader := range []*Store{store, other.NewStore(repo, StoreOptions{})} {
		get := newTestGetService(repo, reader)
		for w := 0; w < writers; w++ {
			doc, err := get.Get(ctx, "users", fmt.Sprintf("w%d", w))
			if err != nil || string(doc.Payload) != body(w, perWriter-1) {
				t.Fatalf("document w%d = %s (%v), want its last write %s", w, doc.Payload, err, body(w, perWriter-1))
			}
			txs, err := reader.LoadStreamTxs(ctx, domain.StreamPath(domain.StreamLayoutSharded, "users", fmt.Sprintf("w%d", w)))
			if err != nil || len(txs) != perWriter {
				t.Fatalf("document w%d has %d revisions (%v), want the %d that were acknowledged", w, len(txs), err, perWriter)
			}
		}
	}

	// A runtime that was closed compacts again: one more write finds the
	// packs due, whatever the merges Close cancelled left undone.
	writeDocs(t, ctx, store, 1, "after")
	rt.WaitBackgroundCompaction()
	if n := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); n >= objstore.CompactTriggerPacks {
		t.Fatalf("%d packs after the closes and one more write: the runtime no longer compacts", n)
	}
	gitFsckIfAvailable(t, rt, repo)
}
